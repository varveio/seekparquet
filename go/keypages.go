// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"unicode/utf8"
)

// keyPages walks the key column of one row group forward, over the rows
// its part selects of it (group), holding the page it decoded last. A page
// is decoded and checked whole; the walker returns only its selected rows.
// Unless its chunk has scratch, decoded pages are never reused, so a key it
// returns stays valid after it moves on. Only the batch walker gives it
// scratch (scan.keyScratch): there a key it returns is valid until the next
// page is decoded, and reuse, called before each decode, lets the scan save
// what it keeps of the old page.
type keyPages struct {
	// deferFirst leaves cross-group certification and first-key cache warming
	// to the list-index coordinator, after independent group decoding.
	deferFirst bool
	r          *reader
	part       *part
	g          groupRef // the row group's position in the dataset
	grp        *group
	index      *groupIndex
	chunk      *chunk
	// first and end bound the pages holding the group's selected rows:
	// pages first to end-1 of index.
	first, end int
	// page holds the keys of page at, -1 before any is decoded; next is the
	// position in them, and limit the position after the last selected row
	// of the page: its length unless the group ends inside it.
	page            pageKeys
	at, next, limit int
	// log holds the pages the request decoded, shared by its walkers.
	log *pageLog
	// unlogged is set when the part's rows lie in this one key page of its
	// file: a sliced part's, which has no other page to be ordered with.
	// Its keys are held between its bounds (checkPartBounds), and the
	// manifest orders the bounds of parts (PART-4), so the log, which
	// would hold a record for every such part of a page, keeps none.
	unlogged bool
	// Pages checkedFrom to checkedTo-1 are the run of pages this walker
	// decoded and checked one after another, each ordered with the one
	// before it; empty when checkedTo is not above checkedFrom. A run of
	// every selected page checks the group's keys (groupKeysChecked).
	checkedFrom, checkedTo int
	// reuse, when set, is called before a page is decoded into the
	// chunk's scratch, overwriting the page before it.
	reuse func()
	// scan and plan, when set, are the scan the walker belongs to and the
	// plan of its windows (readPlan.page), told of each page it decodes.
	scan *scan
	plan *readPlan
}

// keyPages opens a walker on row group g, loading the group's key page
// index (RG-2 to RG-4) first.
func (r *reader) keyPages(ctx context.Context, g groupRef, log *pageLog, st *ReadStats) (*keyPages, error) {
	return r.loadKeyPages(ctx, g, log, st, nil)
}

// loadKeyPages is keyPages for a build of the list index when build is
// set: the key page index is then loaded without being kept by the
// Dataset, and shared by the build's parts of one row group (listBuild).
func (r *reader) loadKeyPages(ctx context.Context, g groupRef, log *pageLog, st *ReadStats, build *listBuild) (*keyPages, error) {
	p, err := r.part(ctx, g.part, st)
	if err != nil {
		return nil, err
	}
	grp := p.groups[g.index]
	var index *groupIndex
	if build == nil {
		index, err = p.loadKeyIndex(ctx, grp.physical, st, true)
	} else {
		index, err = build.keyIndex(ctx, p, grp.physical, st)
	}
	if err != nil {
		return nil, err
	}
	st.RowGroupsOpened++
	c, err := p.openChunk(ctx, grp.physical, p.key, st, &st.KeyPagesDecoded)
	if err != nil {
		return nil, err
	}
	if log != nil && !r.local {
		c.memo = log.pageMemo()
	}
	first, end := index.selected(grp)
	unlogged := p.sliced && len(p.groups) == 1 && end-first == 1 && p.minKey != nil && p.maxKey != nil
	return &keyPages{r: r, part: p, g: g, grp: grp, index: index, chunk: c, first: first, end: end, at: -1, log: log, unlogged: unlogged}, nil
}

// seek returns the first key at or after from (after it when !inclusive)
// from the walker's position on, and its row, or ok=false when the row
// group holds none.
func (k *keyPages) seek(from []byte, inclusive bool) (key []byte, row int64, ok bool, err error) {
	for {
		for ; k.next < k.limit; k.next++ {
			key := k.page.key(k.next)
			if order := bytes.Compare(key, from); from == nil || order > 0 || order == 0 && inclusive {
				return key, k.index.pages[k.at].first + int64(k.next), true, nil
			}
		}
		target := max(k.at+1, k.first)
		if from != nil {
			if page := k.index.pageFor(target, from, inclusive); page > target {
				if k.at >= 0 {
					k.chunk.stats.PageIndexSeeks++
				}
				target = page
			}
		}
		if target >= k.end {
			return nil, 0, false, nil
		}
		if err := k.decode(target); err != nil {
			return nil, 0, false, err
		}
	}
}

// advance moves past the current key and returns the next one, as seek.
func (k *keyPages) advance() (key []byte, row int64, ok bool, err error) {
	k.next++
	return k.seek(nil, true)
}

// seekRow moves to row of the row group, a selected row, decoding only the
// page holding it, and returns its key.
func (k *keyPages) seekRow(row int64) ([]byte, error) {
	if i := k.index.pageAt(row); i != k.at {
		if i > k.at+1 {
			k.chunk.stats.PageIndexSeeks++
		}
		if err := k.decode(i); err != nil {
			return nil, err
		}
	}
	k.next = int(row - k.index.pages[k.at].first)
	return k.page.key(k.next), nil
}

// rewind moves back to the row group's start without decoding anything.
func (k *keyPages) rewind() { k.before(0) }

// before moves to before page i without decoding anything: the next seek
// decodes page i, or the first page of the selected rows when that is later.
func (k *keyPages) before(i int) {
	k.page, k.at, k.next, k.limit = pageKeys{}, i-1, 0, 0
	k.checkedFrom, k.checkedTo = 0, 0
}

// selected returns the first and last keys of the rows the part selects of
// the page the walker holds.
func (k *keyPages) selected() (first, last []byte) {
	return k.page.key(k.next), k.page.key(k.limit - 1)
}

// decode reads key page i and checks it (CHECK-2): its header locates
// exactly one data page of the rows its OffsetIndex entry gives it (RG-3);
// it holds one non-empty key per row (KEY-2), valid UTF-8 for a STRING key
// (KEY-6), in the declared order (KEY-3), inside the page's ColumnIndex
// bounds (RG-5); the rows its part selects of it are inside the part's
// bounds (checkPartBounds) and equal to them at the part's ends, the rows
// around a sliced part's ends outside them (checkPageEnds, PART-8,
// bounds_mismatch), and in dataset order with every other page the request
// decoded (KEY-3). It leaves the walker on the page's first selected row.
//
// A page of a file that several parts name is decoded and checked once for
// the parts that select rows of it: while a later part of the file begins
// on the page, the request holds it (heldPages), and that part's walker
// takes it from there, clips it to its own rows and checks its own bounds.
// The page's own checks, and those of every part's ends on it, were made
// when it was decoded.
func (k *keyPages) decode(i int) error {
	// The run of checked pages goes on only from the page before i, and
	// only once i passes every check.
	run := i
	if k.checkedTo > k.checkedFrom && k.checkedTo == i {
		run = k.checkedFrom
	}
	k.checkedFrom, k.checkedTo = 0, 0
	c := k.chunk
	if err := c.ctx.Err(); err != nil {
		return err
	}
	p := k.part
	meta := k.index.pages[i]
	var page pageKeys
	held := false
	// later: a part after this one in the file begins on the page.
	later := false
	if len(p.entries) > 1 {
		page, held = k.log.heldKeys(p.dataFile, c.physical, i)
		later = p.usedAfter(c.physical, meta.first+meta.rows)
	}
	switch {
	case !held:
		var err error
		if page, err = k.decodePage(i, &meta, later); err != nil {
			return err
		}
	case !later:
		k.log.release(p.dataFile) // the walker of the last part on the page has it
	}
	n := page.len()
	// The rows of the page the part selects: all of it, unless the group
	// begins or ends inside it.
	from, to := int(max(k.grp.lo-meta.first, 0)), int(min(k.grp.hi-meta.first, int64(n)))
	k.page, k.at, k.next, k.limit = page, i, from, to
	if err := k.checkPartBounds(i); err != nil {
		return err
	}
	first, last := k.selected()
	if !k.unlogged {
		if err := k.log.add(pageSpan{g: k.g, page: i, part: p.name, physical: c.physical, firstRow: meta.first + int64(from), first: first, last: last}); err != nil {
			return err
		}
	}
	if i == k.first && !k.deferFirst {
		if err := k.r.noteFirst(k.g, first); err != nil {
			return err
		}
	}
	k.checkedFrom, k.checkedTo = run, i+1
	// A list-index build's walker leaves the group's first key unchecked
	// against its neighbors' (deferFirst), so it records nothing.
	if run == k.first && i == k.end-1 && !k.deferFirst {
		k.grp.checked.Or(groupKeysChecked)
	}
	return nil
}

// decodePage reads and decodes key page i, which no walker of the request
// left at hand, and checks it as a page of its file: its own keys
// (chunk.checkKeyPage) and, for a sliced part, the ends of every part of
// the file on it (checkPageEnds). With hold, a later part of the file
// begins on the page: it is decoded into storage of its own, whatever
// scratch the walker has, and held for that part's walker.
func (k *keyPages) decodePage(i int, meta *keyPage, hold bool) (pageKeys, error) {
	c, p := k.chunk, k.part
	if k.plan != nil {
		k.plan.page(k.scan, k, i)
	}
	if k.scan != nil && k.scan.ahead != nil {
		k.scan.ahead.landing(k.scan, k, i)
	}
	scratch := c.scratch
	if hold {
		c.scratch = nil // a dictionary is the chunk's own in either case
	}
	if c.scratch != nil && k.reuse != nil {
		k.reuse()
	}
	page, err := c.indexedKeys(i, meta.pageLoc)
	overwritten := c.scratch != nil
	c.scratch = scratch
	if err != nil {
		if overwritten {
			k.rewind() // the page held before may be overwritten
		}
		return pageKeys{}, err
	}
	n := page.len()
	// The walker holds the page whole while it is checked: a failed check
	// leaves it there, as a failed check of the part's bounds does.
	k.page, k.at, k.next, k.limit = page, i, 0, n
	c.stats.KeysDecoded += int64(n)
	if err := c.checkKeyPage(i, meta, page); err != nil {
		return pageKeys{}, err
	}
	if p.sliced {
		if err := p.checkPageEnds(c.physical, i, meta.first, n, page.key); err != nil {
			return pageKeys{}, err
		}
	}
	if hold {
		k.log.hold(p.dataFile, c.physical, i, page)
	}
	return page, nil
}

// checkKeyPage checks the keys of key page i of the chunk's row group as
// decoded, whatever part reads them (CHECK-2): one non-empty key per row
// (KEY-2), valid UTF-8 for a STRING key (KEY-6), in the declared order
// (KEY-3), inside the page's ColumnIndex bounds (RG-5).
func (c *chunk) checkKeyPage(i int, meta *keyPage, page pageKeys) error {
	p := c.p
	n := page.len()
	checkUTF8 := p.utf8Key && !c.asciiKeys(&page)
	var previous []byte
	for j := range n {
		key := page.key(j)
		row := meta.first + int64(j)
		if len(key) == 0 || checkUTF8 && !utf8.Valid(key) {
			e := refusePart(CodeInvalidKey, p.name, c.physical, "an empty key, or a STRING key that is not valid UTF-8")
			e.Row = row
			return e
		}
		if j > 0 && p.r.outOfOrder(previous, key) {
			return keyOrder(p.name, c.physical, row, key)
		}
		previous = key
	}
	if bytes.Compare(page.key(0), meta.lo) < 0 || bytes.Compare(page.key(n-1), meta.hi) > 0 {
		return refusePart(CodeInvalidPageIndex, p.name, c.physical, "key page %d holds a key outside its ColumnIndex bounds", i)
	}
	return nil
}

// asciiKeys is page.ascii, answered once for the chunk's dictionary,
// which every page of dictionary indexes shares.
func (c *chunk) asciiKeys(page *pageKeys) bool {
	if page.indexes == nil {
		return page.ascii()
	}
	if c.dictASCII == 0 {
		c.dictASCII = 2
		if page.ascii() {
			c.dictASCII = 1
		}
	}
	return c.dictASCII == 1
}

// checkPartBounds requires the selected keys of the page the walker holds
// to lie within its part's manifest bounds and, for a part that is its
// whole file, the file's first and last keys to equal them. The ends of a
// sliced part, and the rows around them (PART-8), are checked for every
// part of its file when a page is decoded (dataFile.checkPageEnds).
func (k *keyPages) checkPartBounds(i int) error {
	p := k.part
	bad := func(what string) error {
		return refusePart(CodeBoundsMismatch, p.name, k.chunk.physical, "key page %d: %s", i, what)
	}
	first, last := k.selected()
	if p.minKey != nil {
		starts := !p.sliced && i == 0 && k.g.index == 0 // the file's first key
		if cmp := bytes.Compare(first, p.minKey); cmp < 0 || cmp != 0 && starts {
			return bad("the part's first key differs from its minimum key")
		}
	}
	if p.maxKey != nil {
		ends := !p.sliced && i == len(k.index.pages)-1 && k.g.index == len(p.groups)-1 // the file's last key
		if cmp := bytes.Compare(last, p.maxKey); cmp > 0 || cmp != 0 && ends {
			return bad("the part's last key differs from its maximum key")
		}
	}
	return nil
}

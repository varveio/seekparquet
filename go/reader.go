// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// reader serves bounded, ordered reads over a fixed set of parts in key
// order. It is safe for concurrent use: footers and page indexes are
// shared, and immutable once loaded; each request holds its own walkers.
//
// A part is checked the first time a read touches it (part), when every
// part has its key bounds and row count; otherwise every part is checked
// when the reader opens.
type reader struct {
	// id identifies the Dataset handle the reader serves, for the row
	// positions it makes (RowPosition): never zero, never reused.
	id          uint64
	key         Key
	limits      Limits
	policy      ReadPolicy
	concurrency int // internal limit for independent logical reads
	// parts are the manifest's entries in dataset order, and files the
	// files they name, each once, in the order the entries first name them.
	parts []*part
	files []*dataFile
	// rows is the dataset's row count.
	rows int64
	// bounded reports that every part has its key bounds, so reads are
	// routed to a part by its bounds. Otherwise flat lists every non-empty
	// row group in dataset order, and reads are routed by probing their
	// first keys.
	bounded bool
	// local reads as suits a local file (OpenDir with a zero ReadPolicy):
	// a part's ranges one at a time, no part metadata kept beyond the
	// footer, no request memo.
	local bool
	flat  []groupRef
	// fetch opens part i, checks it against its manifest entry and reads
	// its footer, the first time a read touches it; nil when the parts were
	// given open.
	fetch func(ctx context.Context, i int, st *ReadStats, deferHead bool) (fetchedInput, error)
	// root, when set, is the directory OpenDir opened, closed with the
	// reader.
	root *os.Root
	// columnsMu guards columns: the signature of every top-level column of
	// the checked parts, and the first checked part holding it (COL-5).
	columnsMu sync.Mutex
	columns   map[string]column
	// nested is set once a checked part holds a column that cannot be
	// projected (COL-3): until then no projection need be looked up in the
	// parts.
	nested atomic.Bool

	// fetchMu guards the parts' fetches in progress (dataFile.fetch) and
	// who holds them. No I/O runs under it.
	fetchMu sync.Mutex

	listIndex atomic.Pointer[listIndex]
	// listBuild is held, by a send, while BuildListIndex builds or reuses
	// the list index.
	listBuild chan struct{}

	// meta accounts for the parts' retained metadata, once a part's check
	// first kept some (retainTail).
	meta atomic.Pointer[metaCache]

	indexMemory atomic.Int64
	// indexMu serializes retained-index admission and publication, including
	// first keys. No file I/O or page decoding runs under this lock.
	indexMu sync.Mutex
	// indexLoads holds, for each key page index a request is loading, a
	// channel closed when it has ended (dataFile.keyIndex), guarded by
	// indexMu.
	indexLoads map[*atomic.Pointer[groupIndex]]chan struct{}
	// locsMemory is the memory charged to Limits.OffsetIndexMemory by the
	// parts' published page locations (part.locs), plus the reservations
	// of first loads still publishing, which a load that loses the race to
	// publish gives back.
	locsMemory atomic.Int64

	// mu guards the request leases: active counts the requests in
	// progress, and idle is signaled when it drops to zero; closed is set
	// as close begins, so that no request starts after it, and close then
	// waits for active. A request never waits on mu for another's lease,
	// so a request started inside another (a Rows in a Scan callback)
	// while close waits fails with ErrClosed instead of waiting for ever.
	mu        sync.Mutex
	idle      sync.Cond
	active    int
	closing   context.Context
	closeNow  context.CancelCauseFunc
	closeOnce sync.Once
	closed    bool // guarded by mu, beside closeOnce to fill its padding
	closeErr  error
}

// readerIDs numbers the readers opened, for reader.id.
var readerIDs atomic.Uint64

// column is a top-level column's signature (COL-5) and the part it was
// first seen in.
type column struct{ signature, part string }

// part is one manifest entry: the rows it selects of its file, in dataset
// order, and the file's state, which it shares with every other entry that
// names the file (dataFile). An entry that is not sliced selects its whole
// file and is the only entry of it.
type part struct {
	*dataFile
	// minKey and maxKey are the entry's exact bounds, the keys of its first
	// and last selected rows, nil when not given.
	minKey, maxKey []byte
	// rows is the entry's row count and start the dataset ordinal of its
	// first row: the rows of every entry before it.
	rows, start int64
	// firstRow is the index in the file of the entry's first row; sliced
	// reports an entry that selects a range of its file's rows, which may
	// be all of them, and whose file other entries may name.
	firstRow int64
	sliced   bool
	// flags holds partLastChecked.
	flags atomic.Uint32
	// groups are the entry's rows by row group: the non-empty row groups of
	// its file that hold a selected row, each clipped to the rows selected.
	// The file's check sets them, before ready.
	groups []*group
}

// dataFile is one part file, and what its check established of it: the
// state the entries naming the file share. It is opened, its footer read
// and its page indexes kept once, however many entries select rows of it.
type dataFile struct {
	r    *reader
	name string
	// entries are the parts that name the file, in dataset order.
	entries []*part
	// fileRows is the file's row count as its entries give it (file_rows
	// of sliced entries, the row count of an entry that is not), which the
	// footer's must equal; 0 when the part was given without it.
	fileRows int64
	// check is held while the file is checked, and err keeps its refusal
	// for the reader's lifetime. ready is set once the check has passed,
	// refused once err is kept, for readers not holding check.
	check   chan struct{}
	err     error
	ready   atomic.Bool
	refused atomic.Bool
	// fetch is the fetch of the file the requests that check it share, nil
	// for none, guarded by reader.fetchMu (reader.holdFetch).
	fetch *fetchedPart

	// The fields below are set by the check, before ready; file and size
	// are set from the start when the part was given open, and footer when
	// it was given with its footer already read and checked (readFooter),
	// which the check then uses instead of reading it again.
	file   io.ReaderAt
	size   int64
	footer *parquet.File
	key    leaf
	// starts are the file row indexes of the first rows of the file's
	// non-empty row groups, and physicals those groups, in file order,
	// kept for a file of sliced parts only: a part finds its rows, and the
	// rows around them, by them.
	starts    []int64
	physicals []int
	// utf8Key reports a key column annotated STRING or UTF8 (KEY-6).
	utf8Key bool
	// leaves are the top-level non-repeated leaf columns by name, key
	// included; unsupported are the top-level names that are groups or
	// repeated (COL-3).
	leaves      map[string]leaf
	unsupported map[string]bool
	index       []atomic.Pointer[groupIndex]
	// locs are the checked OffsetIndex page locations of projected column
	// chunks, by physical row group and column, published on first use
	// within Limits.OffsetIndexMemory (openColumn, reader.keepLocations).
	locs [][]atomic.Pointer[[]pageLoc]
	// meta holds the page-index bytes of the file's end that its check
	// read, nil when none are kept (reader.retainTail).
	meta atomic.Pointer[retained]
}

// The flags of a part.
const (
	// partLastChecked is set once Verify decoded and checked the part's
	// last key page against its bounds.
	partLastChecked uint32 = 1 << iota
	// partCutsChecked is set once Verify checked the rows around a sliced
	// part's ends (checkCuts).
	partCutsChecked
)

// group is the rows a part selects of one non-empty row group: rows lo to
// hi of the row group, the whole of it unless the part is sliced and begins
// or ends inside it. A row of the group is named by its index in the row
// group, as the page indexes name it, whatever the part selects.
type group struct {
	physical int
	// lo and hi bound the selected rows, [lo, hi) of the row group.
	lo, hi int64
	// start is the dataset ordinal of the group's first selected row.
	start int64
	// first is the decoded key of the group's first selected row, once a
	// read decoded it.
	first atomic.Pointer[[]byte]
	// checked holds groupKeysChecked and groupOrderedNext.
	checked atomic.Uint32
}

// What reads have checked of a group's keys, kept for later reads: a page
// already checked needs no new check (CHECK-2). Nothing is kept of a check
// that failed.
const (
	// groupKeysChecked is set once one walker decoded and checked every key
	// page of the group's selected rows in turn (keyPages.decode): each
	// selected key is checked and they are in order.
	groupKeysChecked uint32 = 1 << iota
	// groupOrderedNext is set once a scan stepped from the group's last
	// selected row to the first of the group after it in dataset order
	// (reader.adjacent) without error (scan.next), or a parallel scan's
	// shards ended and began on those two rows and shardOrder compared
	// their keys (noteShardOrder): the two are in key order.
	groupOrderedNext
)

// rows returns the number of rows the part selects of the group.
func (g *group) rows() int64 { return g.hi - g.lo }

// end returns the dataset ordinal after the group's last selected row.
func (g *group) end() int64 { return g.start + g.hi - g.lo }

// ordinal returns the dataset ordinal of the row group's row, a selected
// row or the one after the last.
func (g *group) ordinal(row int64) int64 { return g.start + row - g.lo }

// row returns the row group's row at a dataset ordinal of the group.
func (g *group) row(ordinal int64) int64 { return ordinal - g.start + g.lo }

// bound returns the dataset ordinal of the row group's row when the part
// selects it, and otherwise of the nearest end of the group's selected
// rows: where a page that begins at row begins among the selected rows, or
// where one that ends before row ends among them.
func (g *group) bound(row int64) int64 { return g.ordinal(min(max(row, g.lo), g.hi)) }

// groupRef locates a row group in dataset order: its part, and its
// position among the part's non-empty row groups. A position past the
// part's last group stands for the next part's first.
type groupRef struct{ part, index int }

// less reports whether a precedes b in dataset order.
func (a groupRef) less(b groupRef) bool {
	return a.part < b.part || a.part == b.part && a.index < b.index
}

// next returns the position after g.
func (g groupRef) next() groupRef { return groupRef{g.part, g.index + 1} }

// group returns the row group at g, whose part is checked.
func (r *reader) group(g groupRef) *group { return r.parts[g.part].groups[g.index] }

// partInput is a part to open: its file, and its footer when the caller
// already read it. File must be safe for concurrent ReadAt calls, may
// implement ContextBinder and io.Closer, and must read the same immutable
// bytes for as long as the reader is open.
type partInput struct {
	name   string
	file   io.ReaderAt
	size   int64
	footer *parquet.File
	// minKey and maxKey, when set, are the part's exact first and last
	// keys. They route reads to the part without decoding its keys, and a
	// decoded key outside them, or a first or last key that differs from
	// them, is refused with bounds_mismatch. Parts without them are routed
	// by probing their row groups' first keys.
	minKey, maxKey []byte
	// rows, when positive, is the part's exact row count.
	rows int64
	// fileRows, when positive, makes the part a sliced entry: rows firstRow
	// to firstRow+rows of a file of fileRows rows, which other sliced
	// inputs of the same name share. Such a part is given without its file.
	firstRow, fileRows int64
}

// fetchedInput is a part's input as a check opened it, with the end of its
// file that readFooter read, when it did.
type fetchedInput struct {
	partInput
	tail footerTail
}

// openParts opens parts in key order: OpenDataset after it has read the
// manifest, and tests over parts without one. It checks that parts'
// bounds, when given, ascend strictly, so that a group never crosses parts
// (PART-4), and that the dataset's row count fits a signed 64-bit ordinal.
// When every part has its bounds and row count, each part is checked the
// first time a read touches it; otherwise openParts checks every part
// (reader.part).
//
// openParts takes ownership of every file that implements io.Closer: when
// it fails it closes them all, and on success reader.close closes them.
func openParts(ctx context.Context, inputs []partInput, key Key, opt OpenOptions) (_ *reader, err error) {
	r := &reader{concurrency: readConcurrency, id: readerIDs.Add(1), key: key, limits: opt.Limits.withDefaults(), policy: opt.Read.withDefaults(), bounded: true, columns: map[string]column{}, listBuild: make(chan struct{}, 1)}
	r.closing, r.closeNow = context.WithCancelCause(context.Background())
	defer func() {
		if err != nil {
			for _, in := range inputs {
				closeFile(in.file)
			}
			r.closeNow(ErrClosed)
		}
	}()
	if key.Column == "" {
		return nil, invalidRequest("empty key column")
	}
	lazy := true
	var shared map[string]*dataFile // the files of sliced inputs, by name
	for i, in := range inputs {
		if in.file == nil && in.rows <= 0 {
			return nil, fmt.Errorf("seekparquet: part %s has no file", in.name)
		}
		f := shared[in.name]
		if f == nil || in.fileRows <= 0 {
			f = &dataFile{r: r, name: in.name, file: in.file, size: in.size, footer: in.footer, fileRows: in.rows, check: make(chan struct{}, 1)}
			r.files = append(r.files, f)
			if in.fileRows > 0 {
				if f.fileRows = in.fileRows; shared == nil {
					shared = map[string]*dataFile{}
				}
				shared[in.name] = f
			}
		}
		p := &part{dataFile: f, rows: in.rows, firstRow: in.firstRow, sliced: in.fileRows > 0,
			minKey: bytes.Clone(in.minKey), maxKey: bytes.Clone(in.maxKey)}
		f.entries = append(f.entries, p)
		r.parts = append(r.parts, p)
		if p.minKey == nil || p.maxKey == nil {
			r.bounded = false
		}
		lazy = lazy && in.rows > 0
		if err := r.checkBounds(i); err != nil {
			return nil, err
		}
	}
	if lazy && r.bounded {
		for _, p := range r.parts {
			// Row-group positions and cursor arithmetic use signed dataset
			// ordinals. Per-part counts do not bound this cross-part sum.
			if p.rows > math.MaxInt64-r.rows {
				return nil, exceeded(LimitDatasetRows, -1, math.MaxInt64, "the dataset row count overflows at part %s", p.name)
			}
			p.start = r.rows
			r.rows += p.rows
		}
		return r, nil
	}
	var st ReadStats
	for i, p := range r.parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if p.start = r.rows; !p.sliced {
			p.rows, p.fileRows = 0, 0
		}
		if _, err := r.part(ctx, i, &st); err != nil {
			return nil, err
		}
		r.rows += p.rows
		for j := range p.groups {
			r.flat = append(r.flat, groupRef{i, j})
		}
	}
	return r, nil
}

// checkBounds requires part i's bounds, when given, to be ordered and to
// begin after the bounds of the bounded part before it: equal keys in two
// parts would be a group across parts (PART-4).
func (r *reader) checkBounds(i int) error {
	p := r.parts[i]
	if p.minKey == nil || p.maxKey == nil {
		return nil
	}
	if bytes.Compare(p.minKey, p.maxKey) > 0 {
		return refusePart(CodeBoundsMismatch, p.name, -1, "the part's minimum key is above its maximum key")
	}
	for j := i - 1; j >= 0; j-- {
		if q := r.parts[j]; q.maxKey != nil {
			if bytes.Compare(q.maxKey, p.minKey) >= 0 {
				return refusePart(CodeBoundsMismatch, p.name, -1, "the part does not begin after part %s ends", q.name)
			}
			break
		}
	}
	return nil
}

// part returns part i once it is checked, checking it if no read has yet
// (CHECK-1): its file opens with the manifest's size, its footer is
// readable, self-contained (FILE-1) and not encrypted (FILE-2), with
// row-group row counts that sum to its own and the manifest's row count,
// its stamps agree with the manifest (STAMP-2), its key column meets KEY-1
// and KEY-5, every non-empty row group meets RG-1, and its columns agree
// with those of every part checked before it (COL-5). Concurrent reads
// share one fetch of the file (holdFetch) and wait for one check. A refusal reached with a live context is kept: the
// part stays refused for the reader's lifetime. Other failures (the source,
// a limit), and any failure once ctx is done, are not kept, so a later read
// checks the part again.
func (r *reader) part(ctx context.Context, i int, st *ReadStats) (*part, error) {
	p := r.parts[i]
	if p.ready.Load() {
		return p, nil
	}
	if r.local {
		return r.partWith(ctx, i, st, nil)
	}
	pre := r.holdFetch(ctx, i, probeNone)
	defer r.releaseFetch(p.dataFile, pre, st)
	if err := r.awaitFetch(ctx, pre, st); err != nil {
		return nil, err
	}
	return r.partWith(ctx, i, st, pre)
}

// partWith is part completing the check from what was fetched of the part,
// when pre is not nil, which the caller holds and which has ended: the
// outcome is the one fetching the part then would have reached.
func (r *reader) partWith(ctx context.Context, i int, st *ReadStats, pre *fetchedPart) (*part, error) {
	p := r.parts[i]
	if p.ready.Load() {
		return p, nil
	}
	select {
	case p.check <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-p.check }()
	switch {
	case p.ready.Load():
		return p, nil
	case p.err != nil:
		return nil, detach(p.err)
	}
	if err := r.checkPart(ctx, i, st, pre); err != nil {
		if ctx.Err() != nil { // a check cut short is not an outcome: the part stays unchecked
			return nil, ctx.Err()
		}
		var refusal *RefusalError
		var unsupported *UnsupportedError
		switch {
		case errors.As(err, &refusal):
			p.err = detach(refusal)
			p.refused.Store(true)
		case errors.As(err, &unsupported):
			p.err = detach(unsupported)
			p.refused.Store(true)
		}
		return nil, err
	}
	p.ready.Store(true)
	return p, nil
}

// checkPart opens the file of part i when the reader fetches its parts,
// checks it and fills it in, with every part that names it. The caller
// holds the file's check.
func (r *reader) checkPart(ctx context.Context, i int, st *ReadStats, pre *fetchedPart) error {
	p := r.parts[i]
	in := fetchedInput{partInput: partInput{name: p.name, file: p.file, size: p.size, footer: p.footer}}
	switch {
	case pre != nil: // its holders count it, and close its file unless adopted
		if pre.err != nil {
			return detach(pre.err)
		}
		in = pre.in
	case r.fetch != nil: // counts the part opened once the Source opens it
		var err error
		if in, err = r.fetch(ctx, i, st, false); err != nil {
			return err
		}
	default:
		st.PartsOpened++
	}
	err := r.fill(ctx, p.dataFile, in, st)
	if err != nil && r.fetch != nil && pre == nil {
		closeFile(in.file)
	}
	if err == nil && pre != nil {
		pre.adopted = true
	}
	return err
}

// fill checks the footer of a part file and fills in the file, and the row
// groups of every part that names it (selectGroups).
func (r *reader) fill(ctx context.Context, p *dataFile, in fetchedInput, st *ReadStats) error {
	footer := in.footer
	if footer == nil {
		var err error
		if footer, in.tail, err = readFooter(ctx, in.name, in.file, in.size, &r.limits, st, r.policy.tailWindow(), r.width(), false); err != nil {
			return err
		}
	}
	// A row count given with the part (the manifest's) is never rewritten:
	// reads route by it while other parts are checked.
	whole := p.entries[0]
	switch {
	case p.fileRows == 0: // a part given without its row count, checked when the reader opens
		if footer.NumRows() > math.MaxInt64-whole.start {
			return exceeded(LimitDatasetRows, -1, math.MaxInt64, "the dataset row count overflows at part %s", p.name)
		}
	case footer.NumRows() != p.fileRows && whole.sliced:
		return refusePart(CodePartMismatch, in.name, -1, "the part holds %d rows, its manifest entries' file_rows %d", footer.NumRows(), p.fileRows)
	case footer.NumRows() != p.fileRows:
		return refusePart(CodePartMismatch, in.name, -1, "the part holds %d rows, its manifest entry %d", footer.NumRows(), p.fileRows)
	}
	meta := footer.Metadata()
	top, dup := topLevel(meta.Schema)
	utf8Key, err := checkKeyColumn(in.name, meta, top, dup, leafCount(meta.Schema), r.key.Column)
	if err != nil {
		return err
	}
	p.footer, p.utf8Key = footer, utf8Key
	p.leaves, p.unsupported = map[string]leaf{}, map[string]bool{}
	signatures := make([]column, 0, len(footer.Schema().Fields()))
	names := make([]string, 0, cap(signatures))
	for _, f := range footer.Schema().Fields() {
		name := f.Name()
		e := top[name]
		names, signatures = append(names, name), append(signatures, column{e.signature, p.name})
		rep, _ := e.se.RepetitionType.Get()
		if e.leaf < 0 || rep == format.Repeated || dup[name] {
			p.unsupported[name] = true
			r.nested.Store(true)
			continue
		}
		p.leaves[name] = leaf{index: e.leaf, typ: f.Type(), optional: rep == format.Optional}
	}
	p.key = p.leaves[r.key.Column]
	p.index = make([]atomic.Pointer[groupIndex], len(meta.RowGroups))
	p.locs = make([][]atomic.Pointer[[]pageLoc], len(meta.RowGroups))
	for physical := range meta.RowGroups {
		p.locs[physical] = make([]atomic.Pointer[[]pageLoc], len(meta.RowGroups[physical].Columns))
	}
	// A part that is not sliced takes every non-empty row group whole, in
	// this one pass. A sliced file keeps where its row groups begin, by
	// which each of its parts then finds its own (selectGroups).
	var groups []*group
	var starts []int64
	var physicals []int
	rows := int64(0)
	for physical := range meta.RowGroups {
		rg := &meta.RowGroups[physical]
		if rg.NumRows == 0 {
			continue
		}
		if err := checkSorted(p, physical, rg); err != nil {
			return err
		}
		if whole.sliced {
			starts, physicals = append(starts, rows), append(physicals, physical)
		} else {
			groups = append(groups, &group{physical: physical, hi: rg.NumRows, start: whole.start + rows})
		}
		rows += rg.NumRows
	}
	var selected [][]*group
	if whole.sliced {
		selected = make([][]*group, len(p.entries))
		for i, e := range p.entries {
			if selected[i], err = e.selectGroups(meta.RowGroups, starts, physicals, footer.NumRows()); err != nil {
				return err
			}
		}
	} else if len(groups) == 0 && (whole.minKey != nil || whole.maxKey != nil) {
		return refusePart(CodeBoundsMismatch, in.name, -1, "the part holds no rows but has key bounds")
	}
	// COL-5 last, so that only parts that passed every other check set the
	// signatures later parts are held to.
	r.columnsMu.Lock()
	defer r.columnsMu.Unlock()
	for i, name := range names {
		if want, ok := r.columns[name]; ok && want.signature != signatures[i].signature {
			return refusePart(CodeInconsistentColumn, in.name, -1,
				"column %s differs in physical type, repetition or nesting from part %s", name, want.part)
		}
	}
	for i, name := range names {
		if _, ok := r.columns[name]; !ok {
			r.columns[name] = signatures[i]
		}
	}
	if whole.rows == 0 {
		whole.rows = footer.NumRows()
	}
	whole.groups = groups
	for i := range selected {
		p.entries[i].groups = selected[i]
	}
	p.file, p.size, p.starts, p.physicals = in.file, in.size, starts, physicals
	r.retainTail(p, in.tail)
	return nil
}

// selectGroups returns a sliced part's rows by row group, of a file of
// fileRows rows whose non-empty row groups are physicals and begin at the
// file rows starts: those holding one of its rows, the first and the last
// clipped to them. The part's rows must lie in the file (PART-6).
func (p *part) selectGroups(rowGroups []format.RowGroup, starts []int64, physicals []int, fileRows int64) ([]*group, error) {
	if p.firstRow < 0 || p.rows < 1 || p.firstRow > fileRows-p.rows {
		return nil, refusePart(CodePartMismatch, p.name, -1, "a manifest entry selects %d rows from row %d of a part of %d rows", p.rows, p.firstRow, fileRows)
	}
	first, end := p.firstRow, p.firstRow+p.rows
	// The first row group that ends after the part's first row.
	i := sort.Search(len(starts), func(i int) bool { return starts[i]+rowGroups[physicals[i]].NumRows > first })
	var groups []*group
	for ; i < len(starts) && starts[i] < end; i++ {
		lo, hi := max(first, starts[i]), min(end, starts[i]+rowGroups[physicals[i]].NumRows)
		groups = append(groups, &group{physical: physicals[i], lo: lo - starts[i], hi: hi - starts[i], start: p.start + lo - first})
	}
	if len(groups) == 0 && (p.minKey != nil || p.maxKey != nil) {
		return nil, refusePart(CodeBoundsMismatch, p.name, -1, "the part holds no rows but has key bounds")
	}
	return groups, nil
}

// usedAfter reports whether a later part of p's file begins before row end
// of a physical row group of the file: the part after p in the order of
// the file's rows, which is the order of the dataset (PART-7), selects
// rows of the row group below end, so of the key page or of the row group
// that ends there. A read that goes through the dataset in order reaches
// that part after p. A file of one part has none.
func (p *part) usedAfter(physical int, end int64) bool {
	entries := p.entries
	if len(entries) < 2 {
		return false
	}
	next := sort.Search(len(entries), func(i int) bool { return entries[i].firstRow > p.firstRow })
	return next < len(entries) && entries[next].firstRow < p.groupStart(physical)+end
}

// groupStart returns the file row of the first row of a physical row
// group of a file of sliced parts.
func (p *dataFile) groupStart(physical int) int64 {
	return p.starts[sort.SearchInts(p.physicals, physical)]
}

// eachSelected calls fn with each non-empty row group of rowGroups, a
// file's, that holds rows of the part, and the rows [lo, hi) of it that
// the part selects, in file order: what selectGroups and fill make of the
// file the part is checked with, made here from any footer of its path
// without keeping anything.
func (p *part) eachSelected(rowGroups []format.RowGroup, fn func(physical int, lo, hi int64)) {
	start := int64(0)
	for physical := range rowGroups {
		n := rowGroups[physical].NumRows
		if n <= 0 {
			continue
		}
		lo, hi := int64(0), n
		if p.sliced {
			lo, hi = max(p.firstRow-start, 0), min(p.firstRow+p.rows-start, n)
		}
		if lo < hi {
			fn(physical, lo, hi)
		}
		start += n
	}
}

// checkParts checks every part that no read has checked, in manifest order.
func (r *reader) checkParts(ctx context.Context, st *ReadStats) error {
	for i := range r.parts {
		if _, err := r.part(ctx, i, st); err != nil {
			return err
		}
	}
	return nil
}

// verify checks every part, then decodes the key page holding the first
// row each part selects of every row group and the one holding each bounded
// part's last row, in dataset order, as one request (CHECK-3), counting
// into st; where a sliced part begins or ends between two key pages, it
// also checks the row on the other side (checkCuts, PART-8). Parts are fetched, and the pages it needs
// read, within the internal part limit (verifyParts); the
// checks that depend on other parts, the verdicts kept, and the decodes run
// in manifest order, the pages taken from the request's memo, so that
// Verify reports the first failure in the same part and check order as
// serial verification, independently of I/O completion order. A part whose
// last page it checked once is not checked again.
func (r *reader) verify(ctx context.Context, st *ReadStats) error {
	log := pageLog{unique: r.key.Unique}
	if err := r.verifyParts(ctx, log.pageMemo(), st, probeVerify); err != nil {
		return err
	}
	for i, p := range r.parts {
		for j := range p.groups {
			g := groupRef{i, j}
			if _, err := r.first(ctx, g, &log, st); err != nil {
				return err
			}
			if j == len(p.groups)-1 && p.maxKey != nil && p.flags.Load()&partLastChecked == 0 {
				k, err := r.keyPages(ctx, g, &log, st)
				if err != nil {
					return err
				}
				if err := k.decode(k.end - 1); err != nil {
					return err
				}
				p.flags.Or(partLastChecked)
			}
		}
		if p.sliced && p.flags.Load()&partCutsChecked == 0 {
			if err := r.checkCuts(ctx, p, st); err != nil {
				return err
			}
			p.flags.Or(partCutsChecked)
		}
	}
	return nil
}

// fetchedPart is what was fetched of a part ahead of its check: the part
// opened, its footer read and checked against its manifest entry and its
// head established, or the error doing so, with the key pages read with it
// in memo, and the counts of that work in st. A Dataset has at most one of
// a file at a time (dataFile.fetch): every request that comes to need it
// before the file is checked holds the same one, waits for it (awaitFetch),
// and releases it (releaseFetch). The first to check the part keeps its
// file (adopted). Its pages join a request's memo only then: a Source's
// immutability holds per handle.
type fetchedPart struct {
	want   probeSet
	cancel context.CancelFunc // ends the fetch
	done   chan struct{}      // closed when it has ended

	// Set by the fetch, before done is closed.
	in   fetchedInput
	err  error
	memo pageMemo
	st   ReadStats

	// adopted is set by the check that keeps the file, before the part is
	// ready.
	adopted bool
	// holders counts the requests' holds, and counted is set once a request
	// took st, both guarded by reader.fetchMu.
	holders int
	counted bool
}

// holdFetch returns the fetch of part i's file, held for the caller, who
// must release it, starting it with the pages of want when there is none:
// nil when the file is checked or refused, or was given open. The fetch
// belongs to all who hold it. It ends early only when no one does, so one
// request's end does not fail another; its reads count against the limit of
// the operation that started it, also after that has ended. One that fails
// reports to its holders and is not kept for a later request, which tries
// again.
func (r *reader) holdFetch(ctx context.Context, i int, want probeSet) *fetchedPart {
	p := r.parts[i].dataFile
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	if r.fetch == nil || p.ready.Load() || p.refused.Load() {
		return nil
	}
	if pre := p.fetch; pre != nil {
		pre.holders++
		return pre
	}
	pre := &fetchedPart{want: want, done: make(chan struct{}), holders: 1}
	limit := limitOf(ctx)
	ctx, pre.cancel = context.WithCancel(context.WithoutCancel(ctx))
	op := &operation{Context: ctx, limit: limit}
	p.fetch = pre
	go func() {
		defer close(pre.done)
		defer pre.cancel()
		if r.prefetchPart(op, i, pre, want); pre.err != nil {
			r.fetchMu.Lock()
			defer r.fetchMu.Unlock()
			if p.fetch == pre {
				p.fetch = nil
			}
		}
	}()
	return pre
}

// awaitFetch waits for pre, which may be nil, to end, and counts its reads
// into st unless another request has: a fetch is counted once, by the first
// request to come to it once it has ended.
func (r *reader) awaitFetch(ctx context.Context, pre *fetchedPart, st *ReadStats) error {
	if pre == nil {
		return ctx.Err()
	}
	select {
	case <-pre.done:
		r.countFetch(pre, st)
	case <-ctx.Done():
	}
	return ctx.Err()
}

func (r *reader) countFetch(pre *fetchedPart, st *ReadStats) {
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	if !pre.counted {
		pre.counted = true
		st.Add(pre.st)
	}
}

// releaseFetch gives up holds of fetches of p, each of which may be nil.
// The last holder of one ends it, waits for it, counts it when no one has,
// and closes its file unless a check kept it.
func (r *reader) releaseFetch(p *dataFile, pre *fetchedPart, st *ReadStats) {
	if r.dropFetch(p, pre) {
		r.endFetch(pre, st)
	}
}

// dropFetch gives up a hold of pre, and reports whether it was the last,
// whose holder must then call endFetch: the fetch is told to stop, and no
// later request finds it.
func (r *reader) dropFetch(p *dataFile, pre *fetchedPart) (last bool) {
	if pre == nil {
		return false
	}
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	if pre.holders--; pre.holders > 0 {
		return false
	}
	if p.fetch == pre {
		p.fetch = nil
	}
	pre.cancel()
	return true
}

func (r *reader) endFetch(pre *fetchedPart, st *ReadStats) {
	<-pre.done
	r.countFetch(pre, st)
	if pre.err == nil && !pre.adopted {
		closeFile(pre.in.file)
	}
}

// verifyParts checks every part no read has checked, in manifest order,
// fetching ahead what each check reads, and fetches into memo the key
// pages Verify will decode of the parts already checked. The fetches run
// in a bounded window from the part being checked on: opening a part, reading its end, head and key pages (prefetchPart,
// fetchProbes), work that depends on no other part. Every range they read
// is charged to the operation's limit as it is read. The rest of a check
// (key column, row groups, the consistency of columns with the parts
// before it), and keeping its verdict, runs in manifest order as its fetch
// completes, and the fetch is released then: the window bounds the tails
// and pages held. The first failure stops it.
func (r *reader) verifyParts(ctx context.Context, memo *pageMemo, st *ReadStats, want probeSet) error {
	return r.verifyPartRange(ctx, memo, st, want, 0, len(r.parts))
}

// verifyPartRange checks only [first, last), retaining verifyParts' bounded
// concurrency and manifest order. Builds use it for budgeted lookahead.
func (r *reader) verifyPartRange(ctx context.Context, memo *pageMemo, st *ReadStats, want probeSet, first, last int) error {
	parts := make([]int, last-first)
	for i := range parts {
		parts[i] = first + i
	}
	f := r.fetchParts(ctx, memo, st, want, parts)
	defer f.close()
	for range parts {
		if err := f.check(); err != nil {
			return err
		}
	}
	return nil
}

// partFetches checks parts one at a time, in the order given, fetching
// ahead what the checks read in a bounded window from the part being
// checked on (verifyParts). A part's fetch is released, and what the
// Dataset keeps of it kept, when the part is checked. One goroutine calls
// its methods, and close when it is done with them, whether or not every
// part was checked.
type partFetches struct {
	r    *reader
	ctx  context.Context
	memo *pageMemo
	st   *ReadStats
	want probeSet
	// parts are the parts to check, next the position of the next to check
	// and launched that of the next to fetch.
	parts          []int
	next, launched int
	// The parts fetched, at most window of them, are held in rings: of
	// parts[i] at i%window, from its launch to its check, the fetch of its
	// file (holdFetch), nil when it needs none, and the pages the request
	// reads of it for itself.
	window  int
	fetched []*fetchedPart
	pages   []*aheadPages
	// The page reads run under wctx, which stop ends.
	wctx context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup
}

// aheadPages are key pages a request reads ahead of a file checked, or
// fetched by a request that did not want them, in memo.
type aheadPages struct {
	done chan struct{}
	memo pageMemo
	st   ReadStats
}

// fetchParts returns the fetches of parts, none yet started, for checks
// under ctx that count into st.
func (r *reader) fetchParts(ctx context.Context, memo *pageMemo, st *ReadStats, want probeSet, parts []int) *partFetches {
	f := &partFetches{r: r, ctx: ctx, memo: memo, st: st, want: want, parts: parts, window: max(1, r.concurrency)}
	f.fetched = make([]*fetchedPart, min(len(parts), f.window))
	f.pages = make([]*aheadPages, len(f.fetched))
	f.wctx, f.stop = context.WithCancel(ctx)
	return f
}

// fetchUnchecked is fetchParts for a request that checks parts, those no
// read has checked, in that order as it reaches them (reach), and decodes
// no page Verify would. It is nil, and the parts are checked one at a time
// on demand, when there is nothing to fetch together: fewer than two parts,
// or a reader that reads as suits a local file.
func (r *reader) fetchUnchecked(ctx context.Context, st *ReadStats, parts []int) *partFetches {
	if r.width() == 1 || len(parts) < 2 {
		return nil
	}
	return r.fetchParts(ctx, new(pageMemo), st, probeNone, parts)
}

// reach checks part i, which the request is about to touch, from its fetch
// when it is among the parts left. The parts before it that the request
// passed over are dropped unchecked: the order given is a prediction, and a
// part it was wrong about must not fail the request. It does nothing for a
// part already checked, or not among those left, which the read that
// touches it checks (reader.part), as it does every part when f is nil.
func (f *partFetches) reach(i int) error {
	if f == nil || f.r.parts[i].ready.Load() {
		return nil
	}
	n := slices.Index(f.parts[f.next:], i)
	if n < 0 {
		return nil
	}
	for range n {
		p := f.r.parts[f.parts[f.next]].dataFile
		pre, _ := f.take()
		f.r.releaseFetch(p, pre, f.st)
	}
	return f.check()
}

// close releases the fetches left when a check failed, ctx ended or the
// caller is done: those no other request holds stop, are waited for and
// counted, and their files closed.
func (f *partFetches) close() {
	if f == nil {
		return
	}
	f.stop()
	f.wg.Wait()
	for _, own := range f.pages {
		if own != nil {
			f.st.Add(own.st)
		}
	}
	// All are told to stop before any is waited for.
	var last []*fetchedPart
	for i := f.next; i < f.launched; i++ {
		if pre := f.fetched[i%f.window]; f.r.dropFetch(f.r.parts[f.parts[i]].dataFile, pre) {
			last = append(last, pre)
		}
	}
	for _, pre := range last {
		f.r.endFetch(pre, f.st)
	}
}

// launch starts, or joins, the fetch of parts[i], when its check reads
// anything, and the reads of the pages wanted that it does not make.
func (f *partFetches) launch(i int) {
	r, p := f.r, f.r.parts[f.parts[i]]
	pre := r.holdFetch(f.ctx, f.parts[i], f.want)
	f.fetched[i%f.window] = pre
	if f.want == probeNone || r.local || pre != nil && pre.want == f.want || pre == nil && !(p.ready.Load() && r.wantsProbes(p)) {
		return
	}
	own := &aheadPages{done: make(chan struct{})}
	f.pages[i%f.window] = own
	f.wg.Go(func() {
		defer close(own.done)
		if pre == nil { // a checked part's pages
			_, _ = r.fetchProbes(f.wctx, p, p.file, p.size, p.footer, p.groups, p.retainedBytes, false, f.want, &own.memo, &own.st)
			return
		}
		select {
		case <-pre.done:
		case <-f.wctx.Done():
			return
		}
		if in := pre.in; pre.err == nil {
			_, _ = r.fetchProbes(f.wctx, p, in.file, in.size, in.footer, nil, in.tail.bytes, false, f.want, &own.memo, &own.st)
		}
	})
}

// take returns what was fetched for the next part, each nil for nothing,
// ended, or cut short by ctx, and counted, once the fetches of it and of
// the parts after it in the window are started, and passes to the part
// after it. The caller releases pre.
func (f *partFetches) take() (pre *fetchedPart, own *aheadPages) {
	i := f.next
	for ; f.launched < len(f.parts) && f.launched < i+f.window && f.ctx.Err() == nil; f.launched++ {
		f.launch(f.launched)
	}
	f.next++
	at := i % f.window
	pre, own = f.fetched[at], f.pages[at]
	f.fetched[at], f.pages[at] = nil, nil
	if own != nil {
		<-own.done
		f.st.Add(own.st)
	}
	_ = f.r.awaitFetch(f.ctx, pre, f.st) // the caller looks at ctx
	return pre, own
}

// check checks the next part.
func (f *partFetches) check() error {
	i := f.parts[f.next]
	pre, own := f.take()
	defer f.r.releaseFetch(f.r.parts[i].dataFile, pre, f.st)
	if err := f.ctx.Err(); err != nil {
		return err
	}
	if _, err := f.r.partWith(f.ctx, i, f.st, pre); err != nil {
		return err
	}
	if f.want == probeNone || pre != nil && !pre.adopted {
		return nil // the pages of a handle that is not the part's
	}
	if pre != nil {
		f.memo.adopt(&pre.memo)
	}
	if own != nil {
		f.memo.adopt(&own.memo)
	}
	return nil
}

// prefetchPart opens part i, reads its end and checks its footer against
// its manifest entry, then reads its head with the key pages Verify will
// decode (fetchProbes) and judges the head as readFooter would have,
// filling pre. With no pages to read with the head, it reads the head with
// the end, as a check that fetches nothing ahead does. A local read keeps
// nothing of the part's end.
func (r *reader) prefetchPart(ctx context.Context, i int, pre *fetchedPart, want probeSet) {
	p := r.parts[i]
	in, err := r.fetch(ctx, i, &pre.st, !r.local && want != probeNone)
	if err != nil {
		pre.err = err
		return
	}
	if r.local {
		in.tail = footerTail{}
		pre.in = in
		return
	}
	tail := in.tail
	head, headErr := r.fetchProbes(ctx, p, in.file, in.size, in.footer, nil, tail.bytes, tail.headDeferred, want, &pre.memo, &pre.st)
	if tail.headDeferred && headErr == nil {
		at := storageReader{r: bind(ctx, in.file), op: operationOf(ctx), st: &pre.st, name: in.name}
		headErr = headVerdict(ctx, in.name, at, in.size, head, tail, nil)
	}
	if headErr != nil {
		closeFile(in.file)
		pre.err = footerError(ctx, in.name, headErr)
		return
	}
	pre.in = in
}

// wantsProbes reports whether Verify would read a page of checked part p:
// the key page of a row group's first selected row, its key not yet known,
// or the page of the part's last row.
func (r *reader) wantsProbes(p *part) bool {
	if p.maxKey != nil && p.flags.Load()&partLastChecked == 0 && len(p.groups) > 0 {
		return true
	}
	for _, g := range p.groups {
		if g.first.Load() == nil {
			return true
		}
	}
	return false
}

// probeSet is the key pages fetchProbes reads with a part's head.
type probeSet uint8

const (
	// probeNone reads the head alone.
	probeNone probeSet = iota
	// probeVerify reads the pages Verify decodes: every row group's first
	// key page not yet known and, when the part has bounds not yet checked,
	// its last.
	probeVerify
)

// headMergeGap is how far into a part its first key page may begin for
// Verify to read the head with it in one range.
const headMergeGap = 64 << 10

// fetchProbes reads together, into memo, the key pages Verify will decode
// in part p whose footer is footer: the page holding the first row p
// selects of each row group whose first key is not known and, when p has
// bounds and they were not checked, the page holding its last row; and,
// with wantHead, the part's 4-byte head, merged into the first group's
// page when it begins within headMergeGap. The file is either the handle
// the part was checked with, given with the part's row groups as checked
// (published), or the handle fetched, before any check: the rows to probe
// are then taken from its own footer alone, since another handle of the
// path can lay the same rows out in other row groups. Page
// locations come from the key OffsetIndexes that lookup finds in retained
// bytes, decoded but not checked, or, for a published file that several
// entries name, only from the checked key page indexes the Dataset keeps
// (indexedProbe): a page whose location cannot be found this way, or lies
// outside the file or the page limits, is not fetched, and Verify reads it
// itself, checking its index first. Only the pages
// within the part's share of requestMemoBytes are fetched; each is kept in
// an allocation of its own. A page that fails is not kept, and fails when
// Verify reads it; a failed merged range is followed by an exact 4-byte
// head read, so that only a failure of the head itself is returned.
func (r *reader) fetchProbes(ctx context.Context, p *part, file io.ReaderAt, size int64, footer *parquet.File, published []*group, lookup func(off, length int64) []byte, wantHead bool, want probeSet, memo *pageMemo, st *ReadStats) (head []byte, err error) {
	type probe struct{ off, size int64 }
	var probes []probe
	leaf, ok := footer.Schema().Lookup(r.key.Column)
	groups := footer.Metadata().RowGroups
	// located returns the key page of row group g holding row, or its last
	// page.
	located := func(g int, row int64, last bool) (probe, bool) {
		if published != nil && len(p.entries) > 1 {
			off, size, found := r.indexedProbe(p.dataFile, g, row, last)
			return probe{off, size}, found
		}
		if !ok || leaf.ColumnIndex >= len(groups[g].Columns) {
			return probe{}, false
		}
		c := &groups[g].Columns[leaf.ColumnIndex]
		if c.OffsetIndexOffset <= 0 || c.OffsetIndexLength <= 0 || int64(c.OffsetIndexLength) > r.limits.PageIndexBytes ||
			c.OffsetIndexOffset > size-int64(c.OffsetIndexLength) {
			return probe{}, false
		}
		raw := lookup(c.OffsetIndexOffset, int64(c.OffsetIndexLength))
		if raw == nil {
			return probe{}, false
		}
		var index format.OffsetIndex
		if _, err := decodeBounded(raw, &index, r.limits.MetadataMemory); err != nil || len(index.PageLocations) == 0 {
			return probe{}, false
		}
		locs := index.PageLocations
		loc := locs[0]
		switch {
		case last:
			loc = locs[len(locs)-1]
		case row > 0:
			i := sort.Search(len(locs), func(i int) bool { return locs[i].FirstRowIndex > row }) - 1
			if i < 0 {
				return probe{}, false
			}
			loc = locs[i]
		}
		n := int64(loc.CompressedPageSize)
		if n <= 0 || loc.Offset < 0 || loc.Offset > size-n || n > r.limits.PageBytes+r.limits.headerBytes() {
			return probe{}, false
		}
		return probe{loc.Offset, n}, true
	}
	// The page of the first selected row of each row group whose first key
	// is not known, and last the part's last row group and row.
	lastGroup, lastRow := -1, int64(0)
	first := func(physical int, lo, hi int64) {
		if pr, ok := located(physical, lo, false); ok {
			probes = append(probes, pr)
		}
		lastGroup, lastRow = physical, hi-1
	}
	switch {
	case want == probeNone:
	case published != nil:
		for _, grp := range published {
			if lastGroup, lastRow = grp.physical, grp.hi-1; grp.first.Load() == nil {
				first(grp.physical, grp.lo, grp.hi)
			}
		}
	default:
		p.eachSelected(groups, first)
	}
	if want == probeVerify && p.maxKey != nil && p.flags.Load()&partLastChecked == 0 && lastGroup >= 0 {
		if pr, ok := located(lastGroup, lastRow, lastRow == groups[lastGroup].NumRows-1); ok {
			probes = append(probes, pr)
		}
	}
	budget := requestMemoBytes / max(1, int64(len(r.parts)))
	var ranges []ReadRange
	// kept are the probes fetched, and keptRange the range read for each.
	var kept []probe
	var keptRange []int
	if wantHead {
		head = make([]byte, 4)
		ranges = append(ranges, ReadRange{Off: 0, Buf: head})
	}
	merged := false
	total := int64(0)
	for i, pr := range probes {
		if total+pr.size > budget || memo.get(p.dataFile, pr.off, pr.size) != nil {
			continue
		}
		total += pr.size
		if i == 0 && wantHead && pr.off >= 4 && pr.off+pr.size <= headMergeGap {
			ranges[0].Buf, merged = make([]byte, pr.off+pr.size), true
			keptRange = append(keptRange, 0)
		} else {
			ranges = append(ranges, ReadRange{Off: pr.off, Buf: make([]byte, pr.size)})
			keptRange = append(keptRange, len(ranges)-1)
		}
		kept = append(kept, pr)
	}
	if len(ranges) == 0 {
		return head, nil
	}
	errs := readRanges(ctx, rangeFile{file: file, name: p.name, concurrency: r.width()}, ranges, st)
	for k, pr := range kept {
		// The range read for the probe. One that failed, with the source
		// or the context, is not looked for elsewhere: the probe is
		// speculation, and Verify reads its page on demand.
		j := keptRange[k]
		if errs != nil && errs[j] != nil {
			continue
		}
		rg := ranges[j]
		page := rg.Buf[pr.off-rg.Off : pr.off-rg.Off+pr.size]
		if int64(len(rg.Buf)) != pr.size {
			page = ownCopy(page) // keep the page, not the head before it
		}
		memo.put(p.dataFile, pr.off, page, false)
	}
	if !wantHead {
		return nil, nil
	}
	if errs == nil || errs[0] == nil {
		copy(head, ranges[0].Buf[:4])
		return head, nil
	}
	if !merged {
		return nil, errs[0]
	}
	// The page merged with the head failed: the head alone decides.
	at := storageReader{r: bind(ctx, file), op: operationOf(ctx), st: st, name: p.name}
	head = make([]byte, 4)
	if err := at.readFull(head, 0); err != nil {
		return nil, err
	}
	return head, nil
}

// indexedProbe locates, for fetchProbes, the key page of physical row
// group g of a checked file that several entries name, holding row or,
// with last, its last page: from the row group's checked key page index
// when the Dataset keeps it, and otherwise not at all, so that the entries
// of one row group do not each decode its OffsetIndex for a speculative
// read. Verify reads a page not fetched itself.
func (r *reader) indexedProbe(f *dataFile, g int, row int64, last bool) (off, size int64, ok bool) {
	index := f.index[g].Load()
	if index == nil {
		return 0, 0, false
	}
	i := len(index.pages) - 1
	if !last {
		i = index.pageAt(row)
	}
	loc := index.pages[i].pageLoc
	return loc.offset, loc.size, loc.size <= r.limits.PageBytes+r.limits.headerBytes()
}

// closeFile closes file when it implements io.Closer.
func closeFile(file io.ReaderAt) error {
	if c, ok := file.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// first returns the first key of row group g, the key of the first row its
// part selects of it, decoding the key page holding that row (with the
// group's key page index, CHECK-2) when no read has yet. The
// page joins the request's log.
func (r *reader) first(ctx context.Context, g groupRef, log *pageLog, st *ReadStats) ([]byte, error) {
	if _, err := r.part(ctx, g.part, st); err != nil {
		return nil, err
	}
	if x := r.listIndex.Load(); x != nil {
		if group := x.group(g); group != nil {
			return group.base, nil
		}
	}
	if k := r.group(g).first.Load(); k != nil {
		return *k, nil
	}
	k, err := r.keyPages(ctx, g, log, st)
	if err != nil {
		return nil, err
	}
	if err := k.decode(k.first); err != nil {
		return nil, err
	}
	key, _ := k.selected()
	return key, nil
}

// noteFirst records the decoded first key of row group g, after checking
// it against the first keys already known of the groups around it in
// checked parts: in the declared order, and equal only within one part
// (PART-4).
func (r *reader) noteFirst(g groupRef, key []byte) error {
	r.indexMu.Lock()
	defer r.indexMu.Unlock()
	if r.group(g).first.Load() != nil {
		return nil
	}
	check := func(a, b groupRef, previous, next []byte) error {
		if r.outOfOrder(previous, next) || bytes.Equal(previous, next) && a.part != b.part {
			e := keyOrder(r.parts[b.part].name, r.group(b).physical, r.group(b).lo, next)
			e.Detail = "a row group's first key breaks the declared key order with the row group before it"
			return e
		}
		return nil
	}
	if prev, ok := r.adjacent(g, -1); ok {
		if k := r.group(prev).first.Load(); k != nil {
			if err := check(prev, g, *k, key); err != nil {
				return err
			}
		}
	}
	if next, ok := r.adjacent(g, 1); ok {
		if k := r.group(next).first.Load(); k != nil {
			if err := check(g, next, key, *k); err != nil {
				return err
			}
		}
	}
	if err := r.reserveIndex(int64(len(key))); err != nil {
		return err
	}
	k := bytes.Clone(key)
	r.group(g).first.Store(&k)
	return nil
}

// groupOf returns the row group holding the dataset row ordinal, without
// I/O: false when its part is not checked.
func (r *reader) groupOf(ordinal int64) (groupRef, bool) {
	i := r.partAt(ordinal)
	if i == len(r.parts) || !r.parts[i].ready.Load() {
		return groupRef{}, false
	}
	p := r.parts[i]
	return groupRef{i, sort.Search(len(p.groups), func(j int) bool { return p.groups[j].end() > ordinal })}, true
}

// keysChecked reports whether reads have checked every key of the rows
// first to last, row ordinals, and their order: every row group from the
// one holding first to the one holding last has its keys checked
// (groupKeysChecked), and each but the last is in order with the next
// (groupOrderedNext). It reads nothing.
func (r *reader) keysChecked(first, last int64) bool {
	g, ok := r.groupOf(first)
	end, endOK := r.groupOf(last)
	for ok && endOK {
		checked := r.group(g).checked.Load()
		if checked&groupKeysChecked == 0 {
			return false
		}
		if g == end {
			return true
		}
		if checked&groupOrderedNext == 0 {
			return false
		}
		g, ok = r.adjacent(g, 1)
	}
	return false
}

// adjacent returns the row group before g (step -1) or after it (step 1)
// in dataset order, when it is in a checked part; parts with no non-empty
// row group are passed over.
func (r *reader) adjacent(g groupRef, step int) (groupRef, bool) {
	i, j := g.part, g.index+step
	for {
		if p := r.parts[i]; j >= 0 && j < len(p.groups) {
			return groupRef{i, j}, true
		}
		if i += step; i < 0 || i >= len(r.parts) || !r.parts[i].ready.Load() {
			return groupRef{}, false
		}
		if j = 0; step < 0 {
			j = len(r.parts[i].groups) - 1
		}
	}
}

// reserveIndex charges retained index data before publication. The caller
// holds indexMu, so a duplicate load must check for publication first.
func (r *reader) reserveIndex(size int64) error {
	used := r.indexMemory.Load()
	if size > r.limits.IndexMemory-used {
		return exceeded(LimitIndexMemory, used+size, r.limits.IndexMemory, "key page indexes and first keys")
	}
	r.indexMemory.Store(used + size)
	return nil
}

// end is the position after the dataset's last row group.
func (r *reader) end() groupRef { return groupRef{len(r.parts), 0} }

// groupFor returns the row group in which a read of the keys at or after
// from (after it unless inclusive) begins: the predecessor of the first
// group whose first key is above from, or at it when the read includes
// from and keys repeat, clamped to the first group of the part that can
// hold such a key; r.end() when no group can. Parts are chosen by their
// bounds when every part has them, and only the chosen part is checked;
// row groups by binary search over their first keys, decoding a group's
// first key page the first time a search needs it.
func (r *reader) groupFor(ctx context.Context, from []byte, inclusive bool, log *pageLog, st *ReadStats) (groupRef, error) {
	if len(r.parts) == 0 {
		return r.end(), nil
	}
	if from == nil {
		return groupRef{}, nil
	}
	var at func(int) groupRef
	var hi int
	if r.bounded {
		i := r.partFor(from, inclusive)
		if i == len(r.parts) {
			return r.end(), nil
		}
		if cmp := bytes.Compare(from, r.parts[i].minKey); cmp < 0 || cmp == 0 && inclusive {
			return groupRef{i, 0}, nil
		}
		p, err := r.part(ctx, i, st)
		if err != nil {
			return groupRef{}, err
		}
		at, hi = func(j int) groupRef { return groupRef{i, j} }, len(p.groups)
	} else {
		if len(r.flat) == 0 {
			return r.end(), nil
		}
		at, hi = func(j int) groupRef { return r.flat[j] }, len(r.flat)
	}
	// When keys repeat and the read includes from, search for the first
	// first key at or above from: its predecessor can hold earlier rows of
	// the same key (ROUTE-1). Otherwise a group whose first key is from
	// holds the first row the read can return, or precedes it.
	a, b := 1, hi
	for a < b {
		r.routeWindows(ctx, at, a, b)
		mid := int(uint(a+b) >> 1)
		key, err := r.first(ctx, at(mid), log, st)
		if err != nil {
			return groupRef{}, err
		}
		if r.above(key, from, inclusive) {
			b = mid
		} else {
			a = mid + 1
		}
	}
	return at(a - 1), nil
}

// partFor returns the first part whose maximum key is at or after key
// (after it unless inclusive), so the one part that can hold the first such
// row, or the number of parts when none can. A nil key precedes every row.
// Every part has its bounds.
func (r *reader) partFor(key []byte, inclusive bool) int {
	if key == nil {
		return 0
	}
	return sort.Search(len(r.parts), func(i int) bool { return reaches(r.parts[i].maxKey, key, inclusive) })
}

// above reports whether the routing search (groupFor) places a row group
// whose first key is key after the one a read of the keys at or after from
// (after it unless inclusive) begins in: key is above from, or equal to it
// when the read includes from and keys repeat (ROUTE-1).
func (r *reader) above(key, from []byte, inclusive bool) bool {
	cmp := bytes.Compare(key, from)
	return cmp > 0 || cmp == 0 && inclusive && !r.key.Unique
}

// routeWindows fetches at most three levels (seven candidates) of the
// routing search together. Only adopted handles and resident location hints
// are used; probes are decoded and checked later, in routing order.
func (r *reader) routeWindows(ctx context.Context, at func(int) groupRef, a, b int) {
	if r.local || r.policy.DisableSpeculation {
		return
	}
	o := operationOf(ctx)
	if o == nil {
		return
	}
	root := at(int(uint(a+b) >> 1))
	if !r.parts[root.part].ready.Load() || r.group(root).first.Load() != nil {
		return
	}
	if _, ok := r.parts[root.part].file.(RangeReader); !ok {
		return
	}
	if index := r.listIndex.Load(); index != nil && index.group(root) != nil {
		return
	}
	w := o.windows()
	var exts []extent
	var visit func(int, int, int)
	visit = func(a, b, depth int) {
		if a >= b || depth == 0 {
			return
		}
		mid := int(uint(a+b) >> 1)
		g := at(mid)
		p := r.parts[g.part]
		if p.ready.Load() && r.group(g).first.Load() == nil {
			grp := p.groups[g.index]
			meta := &p.footer.Metadata().RowGroups[grp.physical].Columns[p.key.index].MetaData
			if start, end, ok := chunkRange(meta); ok && end <= p.size {
				if locs := p.planLocs(grp.physical, p.key, start, end); len(locs) > 0 {
					// Key dictionaries precede the first data page.
					size := locs[0].offset + locs[0].size - start
					if first, _ := selectedPages(locs, grp); first > 0 {
						// The probe decodes the page of the group's first
						// selected row, not the chunk's first page.
						start, size = locs[first].offset, locs[first].size
					}
					if size <= r.limits.PageBytes {
						exts = append(exts, extent{p.dataFile, start, size, grp.end()})
					}
				}
			}
		}
		visit(a, mid, depth-1)
		visit(mid+1, b, depth-1)
	}
	visit(a, b, 3)
	// Group candidates by handle so one call exposes every run to storage.
	slices.SortStableFunc(exts, func(a, b extent) int { return strings.Compare(a.p.name, b.p.name) })
	sortExtents(exts)
	w.fetch(exts, true)
}

// partAt returns the part holding the dataset row ordinal, or the number
// of parts when the dataset has fewer rows.
func (r *reader) partAt(ordinal int64) int {
	return sort.Search(len(r.parts), func(i int) bool { return r.parts[i].start+r.parts[i].rows > ordinal })
}

// groupAt returns the row group holding the dataset row ordinal, checking
// its part, or r.end() when the dataset has fewer rows.
func (r *reader) groupAt(ctx context.Context, ordinal int64, st *ReadStats) (groupRef, error) {
	i := r.partAt(ordinal)
	if i == len(r.parts) {
		return r.end(), nil
	}
	p, err := r.part(ctx, i, st)
	if err != nil {
		return groupRef{}, err
	}
	return groupRef{i, sort.Search(len(p.groups), func(j int) bool { return p.groups[j].end() > ordinal })}, nil
}

// startOf returns the dataset ordinal of row group g's first row: that of
// its part's first row for the part's first group, whether or not the part
// is checked, and the dataset's row count past the last part.
func (r *reader) startOf(g groupRef) int64 {
	if g.part >= len(r.parts) {
		return r.rows
	}
	p := r.parts[g.part]
	if g.index > 0 {
		return p.groups[g.index].start
	}
	return p.start
}

// startsAtOrAfter reports whether row group g is known, without reading
// it, to begin at or after key: its first key, or its part's minimum key
// when it is the part's first group, is at or after key.
func (r *reader) startsAtOrAfter(g groupRef, key []byte) bool {
	p := r.parts[g.part]
	if p.ready.Load() && g.index < len(p.groups) {
		if first := p.groups[g.index].first.Load(); first != nil {
			return bytes.Compare(*first, key) >= 0
		}
	}
	return g.index == 0 && p.minKey != nil && bytes.Compare(p.minKey, key) >= 0
}

// outOfOrder reports whether next may not follow previous in the declared
// key order (KEY-3): it is below previous, or equal when keys are unique.
func (r *reader) outOfOrder(previous, next []byte) bool {
	cmp := bytes.Compare(previous, next)
	return cmp > 0 || cmp == 0 && r.key.Unique
}

// bind returns file bound to ctx when it is a ContextBinder.
func bind(ctx context.Context, file io.ReaderAt) io.ReaderAt {
	if b, ok := file.(ContextBinder); ok {
		return b.WithContext(ctx)
	}
	return file
}

// at returns the part's file for reads under ctx, its errors marked as
// the source's own, its calls counted in st.
func (p *dataFile) at(ctx context.Context, st *ReadStats) storageReader {
	op := operationOf(ctx)
	return storageReader{r: bind(ctx, p.file), op: op, st: st, name: p.name}
}

// begin takes a read lease that close waits for, and returns the
// request's operation, which is its context: it ends with ctx, or with
// close (cause ErrClosed), and bounds independent reads internally.
// Once close has begun (it cancels r.closing first), begin fails
// with ErrClosed at once. The caller ends the operation with end.
func (r *reader) begin(ctx context.Context) (*operation, error) {
	r.mu.Lock()
	if r.closed || r.closing.Err() != nil {
		r.mu.Unlock()
		return nil, ErrClosed
	}
	r.active++
	r.mu.Unlock()
	rctx, cancel := context.WithCancelCause(ctx)
	op := newOperation(rctx, r.concurrency)
	op.r, op.cancel = r, cancel
	op.stop = context.AfterFunc(r.closing, func() { cancel(ErrClosed) })
	return op, nil
}

// end ends an operation begun by reader.begin and releases its lease.
func (o *operation) end(st *ReadStats) {
	o.win.Load().close(st)
	o.stop()
	o.cancel(nil)
	r := o.r
	r.mu.Lock()
	if r.active--; r.active == 0 {
		r.idle.Broadcast()
	}
	r.mu.Unlock()
}

// done ends a request's operation as end does, first mapping *err, of a
// request ended by close, to ErrClosed (finish); ctx is the request's.
func (o *operation) done(ctx context.Context, err *error, st *ReadStats) {
	*err = finish(ctx, o, *err)
	o.end(st)
}

// finish maps an error of a request ended by close to ErrClosed.
func finish(ctx, rctx context.Context, err error) error {
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(rctx), ErrClosed) && !errors.Is(err, ErrClosed) {
		return fmt.Errorf("%w (%w)", ErrClosed, err)
	}
	return err
}

// close ends the reads in progress as soon as they reach a cancellation
// point, waits for them to return, closes every part file that implements
// io.Closer and the release, and fails reads after it with ErrClosed. Later calls return
// the first call's result.
func (r *reader) close() error {
	r.closeOnce.Do(func() {
		r.closeNow(ErrClosed)
		r.mu.Lock()
		r.closed = true
		if r.idle.L == nil {
			r.idle.L = &r.mu
		}
		for r.active > 0 {
			r.idle.Wait()
		}
		r.mu.Unlock()
		var errs []error
		for _, f := range r.files {
			if err := closeFile(f.file); err != nil {
				errs = append(errs, fmt.Errorf("close %s: %w", f.name, err))
			}
		}
		if r.root != nil {
			if err := r.root.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

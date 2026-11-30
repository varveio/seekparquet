// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync"
	"unicode/utf8"
	"unsafe"

	"github.com/parquet-go/parquet-go/format"
)

// keyPage is one key page as its row group's page indexes describe it.
type keyPage struct {
	pageLoc
	// lo and hi are the ColumnIndex bounds. Parquet's rules make them
	// bounds whatever their length (RG-5): lo is at or below the page's
	// first key, hi at or above its last. A writer may shorten them, so
	// adjacent pages' bounds may overlap and need not be monotone (RG-6).
	lo, hi []byte
}

// groupIndex is a row group's checked key page index.
type groupIndex struct {
	pages []keyPage
	// size is the memory the index retains, counted against
	// Limits.IndexMemory.
	size int64
}

// pageFor returns a page at or after start, and no later than the first
// page holding a key at or after from (after it unless inclusive):
// decoding forward from it finds the first such key. Every page that holds
// one has a maximum at or after from (after it unless inclusive), and
// those pages are a suffix of the group, so the binary search never passes
// the first of them. Pages before them whose maxima were written above
// their keys may stop the search early. Broad bounds can require decoding
// many extra pages, up to the whole row group.
func (index *groupIndex) pageFor(start int, from []byte, inclusive bool) int {
	return start + sort.Search(len(index.pages)-start, func(i int) bool {
		cmp := bytes.Compare(index.pages[start+i].hi, from)
		return from == nil || cmp > 0 || cmp == 0 && inclusive
	})
}

// pageAt returns the page holding row, which must be below the row
// group's row count.
func (index *groupIndex) pageAt(row int64) int {
	return sort.Search(len(index.pages), func(i int) bool { return index.pages[i].first > row }) - 1
}

// selected returns the pages of the index that hold the rows g selects of
// its row group: pages first to end-1.
func (index *groupIndex) selected(g *group) (first, end int) {
	first, end = 0, len(index.pages)
	if g.lo > 0 {
		first = index.pageAt(g.lo)
	}
	if g.hi <= index.pages[end-1].first {
		end = index.pageAt(g.hi-1) + 1
	}
	return first, end
}

// keyIndex returns the checked key page index of a non-empty physical row
// group, loading it on first use (RG-2 to RG-4), within the limits on page
// indexes and on the memory the Dataset retains for them. Concurrent first
// uses may both load it; one result is kept.
func (p *dataFile) keyIndex(ctx context.Context, physical int, st *ReadStats) (*groupIndex, error) {
	return p.loadKeyIndex(ctx, physical, st, true)
}

// Build-only loads reuse existing entries but never charge or publish new ones.
func (p *dataFile) loadKeyIndex(ctx context.Context, physical int, st *ReadStats, retain bool) (*groupIndex, error) {
	if index := p.index[physical].Load(); index != nil {
		return index, nil
	}
	meta := &p.footer.Metadata().RowGroups[physical].Columns[p.key.index]
	if meta.ColumnIndexOffset == 0 || meta.ColumnIndexLength == 0 || meta.OffsetIndexOffset == 0 || meta.OffsetIndexLength == 0 {
		return nil, refusePart(CodeMissingPageIndex, p.name, physical, "the key column lacks a ColumnIndex or an OffsetIndex")
	}
	start, end, ok := chunkRange(&meta.MetaData)
	if !ok || end > p.size {
		return nil, refusePart(CodeInvalidFooter, p.name, physical, "column chunk %d lies outside the file", p.key.index)
	}
	raw, rawOffsets, offsetsErr, err := p.readIndexPair(ctx, physical, meta, st)
	if err != nil {
		return nil, p.indexError(ctx, physical, "ColumnIndex", err)
	}
	var columns format.ColumnIndex
	if _, err := decodeBounded(raw, &columns, p.r.limits.MetadataMemory); err != nil {
		return nil, p.indexError(ctx, physical, "ColumnIndex", err)
	}
	var offsets *format.OffsetIndex
	if offsetsErr == nil {
		offsets, offsetsErr = p.decodeOffsetIndex(rawOffsets)
	}
	if offsetsErr != nil {
		return nil, p.indexError(ctx, physical, "OffsetIndex", offsetsErr)
	}
	index, err := checkKeyIndex(&columns, offsets, p.footer.Metadata().RowGroups[physical].NumRows, start, end, p.utf8Key)
	if err != nil {
		return nil, refusePart(CodeInvalidPageIndex, p.name, physical, "the key page index: %v", err)
	}
	if !retain {
		st.IndexLoads++
		return index, nil
	}
	// Recheck, charge and publish as one operation. Competing cold loads
	// must not charge the same retained entry, even temporarily.
	p.r.indexMu.Lock()
	defer p.r.indexMu.Unlock()
	if cached := p.index[physical].Load(); cached != nil {
		return cached, nil
	}
	if err := p.r.reserveIndex(index.size); err != nil {
		return nil, err
	}
	st.IndexLoads++
	p.index[physical].Store(index)
	return index, nil
}

// indexError classifies an error loading a key page index.
func (p *dataFile) indexError(ctx context.Context, physical int, which string, err error) error {
	var refusal *RefusalError
	if isEnvironment(ctx, err) || errors.As(err, &refusal) {
		return err
	}
	return refusePart(CodeInvalidPageIndex, p.name, physical, "read the key %s: %v", which, err)
}

// checkKeyIndex builds a row group's key pages from its ColumnIndex and
// OffsetIndex after checking RG-3 as far as the indexes alone allow
// (checkLocations) and RG-4: the same number of entries in every parallel
// list and no null page. Bounds must not be inverted (an inverted pair
// bounds no key, so it contradicts RG-5 for any page) and, for a STRING
// key, must be valid UTF-8 (KEY-6). The order of bounds from page to page
// is not checked (RG-6), and boundary_order is never read. The page
// headers are checked as each page is decoded.
func checkKeyIndex(columns *format.ColumnIndex, offsets *format.OffsetIndex, rows, start, end int64, utf8Key bool) (*groupIndex, error) {
	locs, err := checkLocations(offsets, rows, start, end)
	if err != nil {
		return nil, err
	}
	n := len(locs)
	if len(columns.NullPages) != n || len(columns.MinValues) != n || len(columns.MaxValues) != n {
		return nil, errors.New("the ColumnIndex lists and the OffsetIndex disagree on the page count")
	}
	index := &groupIndex{pages: make([]keyPage, n), size: int64(n) * int64(unsafe.Sizeof(keyPage{}))}
	for i, loc := range locs {
		if columns.NullPages[i] {
			return nil, errors.New("a key page is marked null")
		}
		lo, hi := bytes.Clone(columns.MinValues[i]), bytes.Clone(columns.MaxValues[i])
		if bytes.Compare(lo, hi) > 0 {
			return nil, errors.New("a key page's minimum is above its maximum")
		}
		if utf8Key && (!utf8.Valid(lo) || !utf8.Valid(hi)) {
			return nil, errors.New("a key page bound is not valid UTF-8")
		}
		index.pages[i] = keyPage{pageLoc: loc, lo: lo, hi: hi}
		index.size += int64(len(lo) + len(hi))
	}
	return index, nil
}

// pageSpan is the rows its part selects of one key page a request decoded,
// at its dataset position: first and last are the keys of the first and
// last of those rows, at firstRow of the row group.
type pageSpan struct {
	g           groupRef
	page        int
	part        string
	physical    int
	firstRow    int64
	first, last []byte
}

// pageLog records the key pages a request decoded, in dataset order, so
// that each page is checked against the pages before and after it in the
// dataset whatever order they were decoded in (CHECK-2), and a page decoded
// again is not checked twice.
type pageLog struct {
	unique bool
	spans  []pageSpan
	// memo holds the raw key pages the request read, so that it reads
	// none twice.
	memo pageMemo
	// held are the key pages of shared files the request decoded last, nil
	// until it decodes one (heldPages).
	held *heldPages
}

// heldPages are the key pages a request decoded last of files that several
// parts name, at most one a file and two in all, decoded and checked
// (chunk.checkKeyPage, dataFile.checkPageEnds). The parts of such a file
// that select rows of one key page follow each other in a scan, or
// alternate with the parts of another file: the walker of the next part
// takes the page from here instead of decoding and checking it again, and
// clips it to its own rows, so a page is decoded once however many parts
// select rows of it. More than two files whose parts alternate on the same
// pages decode them again. Nothing is kept beyond the request. Only the
// request's goroutine uses it.
type heldPages struct {
	slots [2]heldPage
	clock uint64
}

// heldPage is one held key page: page of a physical row group of file,
// none when page is negative. scratch is the scratch its keys lie in, which
// the next page decoded into that scratch overwrites, nil when they have
// storage of their own.
type heldPage struct {
	file     *dataFile
	physical int
	page     int
	keys     pageKeys
	scratch  *pageScratch
	used     uint64
}

func newHeldPages() *heldPages {
	return &heldPages{slots: [2]heldPage{{page: -1}, {page: -1}}}
}

// heldSlot returns the slot for a page of file f: f's, else one never used,
// else the one used least recently, which becomes f's and holds no page. It
// marks the slot used.
func (l *pageLog) heldSlot(f *dataFile) int {
	if l.held == nil {
		l.held = newHeldPages()
	}
	h := l.held
	slot := 0
	for i := range h.slots {
		if h.slots[i].file == f {
			slot = i
			break
		}
		if h.slots[i].used < h.slots[slot].used {
			slot = i
		}
	}
	if h.slots[slot].file != f {
		// The slot is f's from here on, so that a file has one slot,
		// whichever of the request's walkers holds a page of it first.
		h.slots[slot] = heldPage{file: f, page: -1}
	}
	h.clock++
	h.slots[slot].used = h.clock
	return slot
}

// heldKeys returns key page i of a physical row group of f when the log
// holds it, for a walker that decodes into a scratch of the request's scan
// (scratch) or keeps the pages it decodes: the latter takes only a page
// with storage of its own.
func (l *pageLog) heldKeys(f *dataFile, physical, i int, scratch bool) (pageKeys, bool) {
	if l == nil || l.held == nil {
		return pageKeys{}, false
	}
	for j := range l.held.slots {
		h := &l.held.slots[j]
		if h.file == f && h.physical == physical && h.page == i && (h.scratch == nil || scratch) {
			l.held.clock++
			h.used = l.held.clock
			return h.keys, true
		}
	}
	return pageKeys{}, false
}

// hold keeps keys, the decoded and checked key page i of a physical row
// group of f, in slot; scratch is the scratch they lie in, nil for none.
func (l *pageLog) hold(slot int, f *dataFile, physical, i int, keys pageKeys, scratch *pageScratch) {
	h := &l.held.slots[slot]
	h.file, h.physical, h.page, h.keys, h.scratch = f, physical, i, keys, scratch
}

// unhold forgets the pages held in scratch, which is about to be
// overwritten.
func (l *pageLog) unhold(scratch *pageScratch) {
	if l == nil || l.held == nil || scratch == nil {
		return
	}
	for j := range l.held.slots {
		if h := &l.held.slots[j]; h.scratch == scratch {
			h.page, h.keys, h.scratch = -1, pageKeys{}, nil
		}
	}
}

// requestMemoBytes bounds the raw key pages one request keeps (pageMemo).
const requestMemoBytes = 4 << 20

// pageMemo holds the raw extents of key pages one request read, by part
// and extent: a page read again by the same request is taken from it, then
// decoded and checked as any page read. It keeps every page a routing probe
// or Verify read, up to requestMemoBytes (a probe's first page that the
// walk reaches, a page Verify fetched ahead), and the last page a scan's
// walker read (recent), which a listing reads again when it resumes in the
// group after a common prefix. It is safe for concurrent use.
type pageMemo struct {
	mu   sync.Mutex
	used int64
	// The first page kept is held inline and the rest in pages, made for
	// a second: most requests probe one or two pages.
	first memoPage
	pages map[memoKey][]byte
	// recent is the page a walker read last, replaced by the next.
	recent memoPage
}

type memoKey struct {
	p         *dataFile
	off, size int64
}

// memoPage is a page held inline: raw is the len(raw) bytes at off of p.
type memoPage struct {
	p   *dataFile
	off int64
	raw []byte
}

func (e *memoPage) is(key memoKey) bool {
	return e.raw != nil && e.p == key.p && e.off == key.off && int64(len(e.raw)) == key.size
}

// pageMemo returns the log's page memo.
func (l *pageLog) pageMemo() *pageMemo { return &l.memo }

// get returns the size bytes at off of p the request read, or nil.
func (m *pageMemo) get(p *dataFile, off, size int64) []byte {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := memoKey{p, off, size}
	switch {
	case m.first.is(key):
		return m.first.raw
	case m.recent.is(key):
		return m.recent.raw
	}
	return m.pages[key]
}

// put keeps raw, the size bytes at off of p, when there is room, or as the
// recent page when walk is set. raw must not change afterwards.
func (m *pageMemo) put(p *dataFile, off int64, raw []byte, walk bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if walk {
		m.recent = memoPage{p, off, raw}
		return
	}
	key := memoKey{p, off, int64(len(raw))}
	if m.first.is(key) || m.pages[key] != nil || m.used+int64(len(raw)) > requestMemoBytes {
		return
	}
	switch {
	case m.first.raw == nil:
		m.first = memoPage{p, off, raw}
	case m.pages == nil:
		m.pages = map[memoKey][]byte{key: raw}
	default:
		m.pages[key] = raw
	}
	m.used += int64(len(raw))
}

// adopt puts into m, within its room, the pages that from holds.
func (m *pageMemo) adopt(from *pageMemo) {
	if from.first.raw != nil {
		m.put(from.first.p, from.first.off, from.first.raw, false)
	}
	for k, raw := range from.pages {
		m.put(k.p, k.off, raw, false)
	}
}

// ordered reports whether page before may precede page after: after begins
// above before's last key, or at it when keys may repeat and both pages
// are in one part, since a group never crosses parts (PART-4, KEY-7). The
// keys are those of the rows each part selects, so a page that two parts
// of one file share, with rows of another file between them, is ordered
// with each by the rows it gives that part.
func (l *pageLog) ordered(before, after *pageSpan) bool {
	cmp := bytes.Compare(before.last, after.first)
	return cmp < 0 || cmp == 0 && !l.unique && before.g.part == after.g.part
}

// add checks a decoded page, whose own keys are in the declared order,
// against its neighbours in dataset order and records it. It returns the
// key_order refusal of the later of two pages out of order.
func (l *pageLog) add(s pageSpan) error {
	i := sort.Search(len(l.spans), func(i int) bool {
		t := l.spans[i]
		return s.g.less(t.g) || t.g == s.g && t.page >= s.page
	})
	if i < len(l.spans) && l.spans[i].g == s.g && l.spans[i].page == s.page {
		return nil // read again
	}
	if i > 0 && !l.ordered(&l.spans[i-1], &s) {
		return keyOrder(s.part, s.physical, s.firstRow, s.first)
	}
	if i < len(l.spans) && !l.ordered(&s, &l.spans[i]) {
		t := l.spans[i]
		return keyOrder(t.part, t.physical, t.firstRow, t.first)
	}
	s.first, s.last = bytes.Clone(s.first), bytes.Clone(s.last)
	l.spans = append(l.spans, pageSpan{})
	copy(l.spans[i+1:], l.spans[i:])
	l.spans[i] = s
	return nil
}

// readIndexPair reads a key column chunk's ColumnIndex and OffsetIndex,
// both together (readRanges) when neither is retained and both lie in the
// file within Limits.PageIndexBytes, and otherwise one after the other.
// Errors keep the order of reading them in turn: the ColumnIndex's (err)
// first; the OffsetIndex's (offsetsErr) is the caller's to report after
// decoding the ColumnIndex.
func (p *dataFile) readIndexPair(ctx context.Context, physical int, meta *format.ColumnChunk, st *ReadStats) (columns, offsets []byte, offsetsErr, err error) {
	ci, oi := [2]int64{meta.ColumnIndexOffset, int64(meta.ColumnIndexLength)}, [2]int64{meta.OffsetIndexOffset, int64(meta.OffsetIndexLength)}
	together := !p.r.local && p.checkIndexExtent(physical, ci[0], int32(ci[1])) == nil && p.checkIndexExtent(physical, oi[0], int32(oi[1])) == nil &&
		!p.retained(ci[0], ci[1]) && !p.retained(oi[0], oi[1]) &&
		!windowsOf(ctx).holds(p, ci[0], ci[1]) && !windowsOf(ctx).holds(p, oi[0], oi[1])
	if !together {
		if columns, err = p.readIndexBytes(ctx, physical, meta.ColumnIndexOffset, meta.ColumnIndexLength, st); err != nil {
			return nil, nil, nil, err
		}
		offsets, offsetsErr = p.readIndexBytes(ctx, physical, meta.OffsetIndexOffset, meta.OffsetIndexLength, st)
		return columns, offsets, offsetsErr, nil
	}
	ranges := []ReadRange{{Off: ci[0], Buf: make([]byte, ci[1])}, {Off: oi[0], Buf: make([]byte, oi[1])}}
	errs := readRanges(ctx, rangeFile{file: p.file, name: p.name, concurrency: p.r.concurrency}, ranges, st)
	if errs != nil && errs[0] != nil {
		return nil, nil, nil, errs[0]
	}
	if errs != nil && errs[1] != nil {
		return ranges[0].Buf, nil, errs[1], nil
	}
	return ranges[0].Buf, ranges[1].Buf, nil, nil
}

// retained reports whether some of the length bytes at off are in the
// part's retained metadata.
func (p *dataFile) retained(off, length int64) bool {
	if p.retainedBytes(off, length) != nil {
		return true
	}
	n, _ := p.retainedSuffix(off, length)
	return n > 0
}

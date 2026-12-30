// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"sort"
)

// Plan is a set of selections planned before they are read: every row of
// the selections, its row count, and the compressed bytes that reading the
// projected columns of those rows will request. A plan is bound to the
// Dataset that made it, and its scans fail with ErrClosed once the Dataset
// is closed. It is immutable and safe for concurrent use.
//
// A plan certifies what it decoded: the key pages at the ends of each
// selection that metadata did not place, checked as Dataset.Rows checks
// them (CHECK-2). Its count is derived from structure, not from decoding
// the rows between the ends (CHECK-4): the positions the ends decode or
// metadata proves (or the row positions PlanRows is given), the row
// counts of the row groups, from footers a part check verified (CHECK-1),
// and the OffsetIndex row positions. Scan decodes every row and checks
// every key page it reads.
//
// A plan with columns shares the checked page locations the Dataset keeps
// within Limits.OffsetIndexMemory, read-only. Other locations are used
// transiently to price the plan, then dropped.
type Plan struct {
	r       *reader
	columns []string
	// spans are the selected rows: disjoint, ascending and not adjacent.
	spans []span
	// inputs are the rows of each input selection or row span, in input
	// order, before the union (InputRowSpans).
	inputs []rowRange
	rows   int64
	exact  bool
	// bytes are the projected bytes Scan requests; partial is set when a
	// projected column chunk has no OffsetIndex, whose pages bytes omits.
	bytes   int64
	partial bool
	// groups are the projected bytes counted in each row group holding a
	// row of the plan, in dataset order, with the page locations that
	// priced them (selectRows).
	groups []groupBytes
}

// rowRange is the dataset rows [start, end).
type rowRange struct{ start, end int64 }

// groupBytes is the projected bytes a plan counts in one row group: its
// pages holding the plan's rows and its dictionaries. partial is set when
// a projected chunk of the group has no OffsetIndex, or its locations are
// not kept.
type groupBytes struct {
	start   int64 // the dataset ordinal of the group's first selected row
	rows    int64 // the group's selected rows
	first   int64 // the row group's row of the group's first selected row
	bytes   int64
	partial bool
	// chunks are the group's distinct projected chunks. Repeated projection
	// slots share physical extents and must only be priced once.
	chunks []plannedChunk
}

// plannedChunk is what a plan keeps of one projected column chunk to price
// rows of it without I/O: its checked page locations and its dictionary's
// extent.
type plannedChunk struct {
	present bool      // the part has the column (COL-2)
	locs    []pageLoc // nil when the chunk has no OffsetIndex, or they are not kept
	dict    int64
}

// price sets the group's bytes and partial from the plan's rows in it,
// spans being ascending and disjoint: per chunk, its dictionary's extent
// and the extents of the pages holding those rows, each page once.
func (gb *groupBytes) price(spans []span) {
	gb.bytes, gb.partial = 0, false
	lo, hi := gb.start, gb.start+gb.rows
	k := sort.Search(len(spans), func(k int) bool { return spans[k].end > lo })
	for c := range gb.chunks {
		pc := &gb.chunks[c]
		switch {
		case !pc.present:
			continue
		case pc.locs == nil:
			gb.partial = true
			continue
		}
		last := -1
		for _, sp := range spans[k:] {
			if sp.start >= hi {
				break
			}
			from, to := max(sp.start, lo)-lo+gb.first, min(sp.end, hi)-lo+gb.first
			if last < 0 {
				gb.bytes += pc.dict
			}
			first, end := pageAt(pc.locs, from), pageAt(pc.locs, to-1)
			for i := max(first, last+1); i <= end; i++ {
				gb.bytes += pc.locs[i].size
			}
			last = max(last, end)
		}
	}
}

// span is the dataset rows [start, end), and where a scan finds start: the
// first row at or after from (after it when exclusive), or after cursor;
// or, when ordinal is set, start itself, the first row of its key group (a
// shard boundary) unless inside is set, when it may follow rows of its key.
type span struct {
	from       []byte
	exclusive  bool
	cursor     *Cursor
	ordinal    bool
	inside     bool
	start, end int64
}

// Plan plans reading the rows of selections, with the values of columns
// (as Query.Columns). Each selection's Cursor, a row cursor, starts it
// after that row, inside a group of equal keys too. Rows that several
// selections select are one row of the plan.
//
// Planning first resolves each end from metadata already available: an
// unbounded start is the first row; the manifest bounds place an end that
// falls between parts, or past the last; when keys are unique, a row
// group's first key a read already decoded places an end equal to it, when
// reads also decoded the first keys the routing to that row group compares
// (as Verify, or an earlier read of that end, does). It decodes no key
// page for such an end, though it checks the part holding
// the selection's first row. Otherwise it decodes what Rows starting at
// that end would: the key pages that locate the first row of the selection
// or the first row after it, through the routing and the key page index,
// and no part known from the manifest bounds to begin after the selection.
// A selection with a Cursor always decodes its start. With columns, it also
// checks every part holding a selected row and reads the OffsetIndex of
// each projected column chunk the rows span, unless an earlier request
// kept its page locations (Limits.OffsetIndexMemory), but no data page.
//
// Over a Source, the parts planning checks are opened, and their ends read,
// several at once within an internal limit; OpenDir's are one at a time.
// Each is checked where planning reaches it, so of faults that every read
// meets the error is the first in that order, whichever read ends first;
// under cancellation, or read failures that come and go, it can be
// another's. A plan may open parts it does not come to check, more so when
// it fails; it closes them.
//
// Errors are those of Rows. st, when not nil, is reset and receives the
// reads of planning, whether it succeeds or fails.
func (d *Dataset) Plan(ctx context.Context, selections []Selection, columns []string, st *ReadStats) (*Plan, error) {
	return d.r.plan(ctx, selections, columns, st)
}

// Count returns the cardinality of the plan's union, without I/O.
//
// exact is true when the selection boundaries are established and every
// part contributing rows has passed its part check, including agreement
// between manifest, footer and row-group row counts. Empty plans are exact.
//
// When exact is false, n is provisional and must not be presented as an
// exact count. Exactness does not certify keys or values not decoded
// while planning. It is a snapshot of the evidence at plan construction.
//
// A plan with columns checks the parts holding its rows, so its count is
// exact; without, a part no read has checked contributes the manifest's
// row count, and exact is false.
func (plan *Plan) Count() (n int64, exact bool) { return plan.rows, plan.exact }

// ProjectedBytes returns the unique compressed extents Scan requires of
// the projected columns: for each column chunk the rows span, the extents
// its OffsetIndex gives the pages holding them and, when the chunk has a
// dictionary page, the dictionary's, each counted once however many
// ranges share it. An extent is counted once for each manifest entry that
// selects rows of it: when several sliced entries of one file select rows
// of one page, n counts the page for each, though a scan may read it
// once, so n is then an upper bound on the bytes a scan reads. Footers,
// page indexes and implicit key reads are excluded; an explicitly
// projected key column is counted. It does not
// say how many storage requests read them: windowing or coalescing may
// join or split extents. exact is false when a projected
// chunk has no OffsetIndex (COL-4), whose pages are found by walking their
// headers, and n omits it.
func (plan *Plan) ProjectedBytes() (n int64, exact bool) { return plan.bytes, !plan.partial }

// Columns returns the plan's projected column names, in order, as a copy
// the caller owns.
func (plan *Plan) Columns() []string { return slices.Clone(plan.columns) }

// plan plans selections; see Dataset.Plan. One scan positions at every
// end it decodes, so that the key pages planning decodes are checked
// against each other (CHECK-2). An end that metadata proves (cut) is not
// decoded; the part holding a selection's first row is checked all the
// same.
func (r *reader) plan(ctx context.Context, selections []Selection, columns []string, st *ReadStats) (_ *Plan, err error) {
	st, spare := takeStats(st)
	defer dropStats(spare)
	for i := range selections {
		if err := selections[i].Cursor.check(false); err != nil {
			return nil, err
		}
	}
	if err := r.checkProjection(columns); err != nil {
		return nil, err
	}
	rctx, err := r.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rctx.done(ctx, &err, st)
	plan := &Plan{r: r, columns: slices.Clone(columns), inputs: make([]rowRange, 0, len(selections))}
	s := r.newScan(rctx, nil, st)
	// The parts the ends lie in are fetched together, and each is checked
	// when its end is reached, so that errors keep the order of the ends.
	ahead := r.fetchUnchecked(rctx, st, r.endParts(selections))
	defer ahead.close()
	var spans []span
	for _, sel := range selections {
		from, exclusive, upper := sel.bounds()
		if r.rows == 0 || upper != nil && from != nil && bytes.Compare(from, upper) >= 0 {
			plan.inputs = append(plan.inputs, rowRange{})
			continue
		}
		start, ok := int64(0), false
		if sel.Cursor == nil {
			start, ok = r.cut(from, !exclusive)
		}
		cutStart := ok
		s.end = upper
		if !ok {
			if i, ok := r.firstPart(&sel); ok {
				if err := ahead.reach(i); err != nil {
					return nil, err
				}
			}
			if err := s.start(from, exclusive, sel.Cursor); err != nil {
				return nil, err
			}
			if s.key == nil {
				plan.inputs = append(plan.inputs, rowRange{s.bound, s.bound})
				continue
			}
			start = s.ordinal()
		}
		end := r.rows
		if upper != nil {
			if end, ok = r.cut(upper, true); !ok {
				if r.bounded {
					if err := ahead.reach(r.partFor(upper, true)); err != nil {
						return nil, err
					}
				}
				// The scan continues to the first row at or after upper,
				// which exhausts it there.
				if err := s.seek(upper, true); err != nil {
					return nil, err
				}
				end = s.bound
			}
		}
		if end <= start {
			plan.inputs = append(plan.inputs, rowRange{start, start})
			continue
		}
		plan.inputs = append(plan.inputs, rowRange{start, end})
		// The part holding the selection's first row is checked, as
		// decoding the start would check it, so that a plan over it counts
		// its footer's rows and can split at its row groups.
		if cutStart {
			i := r.partAt(start)
			if err := ahead.reach(i); err != nil {
				return nil, err
			}
			if _, err := r.part(rctx, i, st); err != nil {
				return nil, err
			}
		}
		sp := span{from: bytes.Clone(from), exclusive: exclusive, start: start, end: end}
		if c := sel.Cursor; c != nil {
			sp.cursor = &Cursor{Key: bytes.Clone(c.Key), Offset: c.Offset}
		}
		spans = append(spans, sp)
	}
	plan.union(spans)
	if len(columns) > 0 {
		if err := plan.planColumns(rctx, st); err != nil {
			return nil, err
		}
	}
	plan.exact = plan.checked()
	return plan, nil
}

// first returns the key planning looks for the selection's first row at:
// the first at or after key (after it unless inclusive), key being the
// cursor's when the cursor is later than the span's start (scan.start).
func (sel *Selection) first() (key []byte, inclusive bool) {
	from, exclusive, _ := sel.bounds()
	if c := sel.Cursor; c != nil && c.Key != nil {
		if cmp := bytes.Compare(c.Key, from); from == nil || cmp > 0 || cmp == 0 && !exclusive {
			return c.Key, true
		}
	}
	return from, !exclusive
}

// firstPart returns the part planning touches first when it looks for the
// first row of a selection that metadata does not place, by the manifest
// bounds: the one groupFor routes first's key to, unless the key falls
// before the part and the part begins at or after the selection's upper
// bound (scan.open). ok is false when it touches none, or some part has no
// bounds.
func (r *reader) firstPart(sel *Selection) (i int, ok bool) {
	if !r.bounded {
		return 0, false
	}
	key, inclusive := sel.first()
	if i = r.partFor(key, inclusive); i == len(r.parts) {
		return 0, false
	}
	p := r.parts[i]
	_, _, upper := sel.bounds()
	return i, before(p.minKey, key, inclusive) || upper == nil || bytes.Compare(p.minKey, upper) < 0
}

// endParts returns the parts no read has checked that planning selections
// checks to place their ends, in the order it reaches them, each once: the
// part holding each end metadata does not place (cut), and the part of a
// placed start whose selection has rows. The manifest bounds tell them, so
// it reads nothing. It is a prediction of what to fetch (partFetches.reach):
// a part it leaves out, as the one after a cursor whose equal-key group
// ends its part, is opened when planning touches it.
func (r *reader) endParts(selections []Selection) []int {
	if r.width() == 1 || !r.bounded || r.rows == 0 {
		return nil
	}
	var parts []int
	seen := map[int]bool{}
	add := func(i int) {
		if !r.parts[i].ready.Load() && !seen[i] {
			seen[i] = true
			parts = append(parts, i)
		}
	}
	for i := range selections {
		sel := &selections[i]
		from, exclusive, upper := sel.bounds()
		if upper != nil && from != nil && bytes.Compare(from, upper) >= 0 {
			continue
		}
		start, placed := int64(0), false
		if sel.Cursor == nil {
			start, placed = r.cut(from, !exclusive)
		}
		if !placed {
			first, ok := r.firstPart(sel)
			if ok {
				add(first)
			}
			if key, _ := sel.first(); !ok || upper != nil && bytes.Compare(key, upper) >= 0 {
				continue // the selection has no rows, and its end is not looked for
			}
		}
		end, endPlaced := r.rows, true
		if upper != nil {
			if end, endPlaced = r.cut(upper, true); !endPlaced {
				add(r.partFor(upper, true))
			}
		}
		if placed && (!endPlaced || end > start) {
			add(r.partAt(start))
		}
	}
	return parts
}

// union sets the plan's spans and row count to the union of spans, which
// it sorts: overlapping or adjacent spans join, keeping the earlier one's
// start.
func (plan *Plan) union(spans []span) {
	slices.SortStableFunc(spans, func(a, b span) int { return cmp.Compare(a.start, b.start) })
	for _, sp := range spans {
		if sp.end <= sp.start {
			continue
		}
		if n := len(plan.spans); n > 0 && sp.start <= plan.spans[n-1].end {
			plan.spans[n-1].end = max(plan.spans[n-1].end, sp.end)
			continue
		}
		plan.spans = append(plan.spans, sp)
	}
	plan.rows = 0
	for _, sp := range plan.spans {
		plan.rows += sp.end - sp.start
	}
}

// cut returns the dataset ordinal of the first row at or after key (after
// it unless inclusive) when metadata already proves it, without I/O: a nil
// key's is the first row; the manifest bounds prove a part's first row, or
// the dataset's end; when keys are unique, a checked part's row-group first
// key decoded equal to key proves its group's first row, or the row after
// it, when the first keys the routing search compares on its way to that
// group are decoded too. Otherwise ok is false, and the caller decodes the
// key pages.
func (r *reader) cut(key []byte, inclusive bool) (ordinal int64, ok bool) {
	switch {
	case key == nil && inclusive:
		return 0, true
	case key == nil, !r.bounded:
		return 0, false
	}
	i := r.partFor(key, inclusive)
	if i == len(r.parts) {
		return r.rows, true
	}
	p := r.parts[i]
	if c := bytes.Compare(key, p.minKey); c < 0 || c == 0 && inclusive {
		return p.start, true
	}
	if !r.key.Unique || !p.ready.Load() {
		return 0, false
	}
	// Unique first keys ascend strictly: the group whose first key is key
	// begins with key's row, and every row before it is below key. It is
	// looked for as the routing search (groupFor) looks for key's group,
	// among the first keys reads decoded: a first key the search needs and
	// no read decoded leaves the end to the caller, whose routing decodes
	// it. A part of many row groups is then searched, not passed over, for
	// every end.
	a, b := 1, len(p.groups)
	for a < b {
		mid := int(uint(a+b) >> 1)
		first := p.groups[mid].first.Load()
		if first == nil {
			return 0, false
		}
		if bytes.Compare(*first, key) > 0 {
			b = mid
		} else {
			a = mid + 1
		}
	}
	if b == 0 {
		return 0, false
	}
	g := p.groups[a-1]
	if first := g.first.Load(); first == nil || !bytes.Equal(*first, key) {
		return 0, false
	}
	if inclusive {
		return g.start, true
	}
	return g.start + 1, true
}

// testPriced, when set by a test, is called for each row group a plan
// prices (planColumns).
var testPriced func()

// planColumns checks every part holding a row of the plan, in dataset
// order, fetching ahead those no read has checked, and prices the
// projected bytes (groupBytes.price), keeping each group's page locations
// for selectRows: those the Dataset keeps (Limits.OffsetIndexMemory) are
// shared read-only; those it does not are dropped, their chunk then priced
// as partial by selectRows.
func (plan *Plan) planColumns(ctx context.Context, st *ReadStats) error {
	r := plan.r
	plan.bytes, plan.partial = 0, false
	current, indexed := groupRef{-1, 0}, -1
	ahead := r.fetchUnchecked(ctx, st, plan.uncheckedParts())
	defer ahead.close()
	for _, sp := range plan.spans {
		for i := r.partAt(sp.start); i < len(r.parts) && r.parts[i].start < sp.end; i++ {
			if err := ahead.reach(i); err != nil {
				return err
			}
			p, err := r.part(ctx, i, st)
			if err != nil {
				return err
			}
			if err := p.checkProjection(plan.columns); err != nil {
				return err
			}
			if i != indexed {
				indexed = i
				plan.fetchOffsetIndexes(ctx, p)
			}
			for j := sort.Search(len(p.groups), func(j int) bool { return p.groups[j].end() > sp.start }); j < len(p.groups) && p.groups[j].start < sp.end; j++ {
				if g := (groupRef{i, j}); g != current {
					current = g
					grp := p.groups[j]
					var keptLocs [][]pageLoc
					gb := groupBytes{start: grp.start, rows: grp.rows(), first: grp.lo, chunks: make([]plannedChunk, 0, len(plan.columns))}
					for c, name := range plan.columns {
						if slices.Contains(plan.columns[:c], name) {
							continue
						}
						cp, err := p.openColumn(ctx, grp.physical, name, st, nil)
						if err != nil {
							return err
						}
						if cp != nil {
							pc := plannedChunk{present: true, locs: cp.locs}
							if cp.locs != nil {
								pc.dict = cp.dictionaryBytes()
							}
							gb.chunks = append(gb.chunks, pc)
							var locs []pageLoc
							if kept := p.locs[grp.physical][p.leaves[name].index].Load(); kept != nil {
								locs = *kept
							}
							keptLocs = append(keptLocs, locs)
						}
					}
					// Price while this group's locations are transient, then
					// discard unkept locations before retaining it and loading more.
					if testPriced != nil {
						testPriced()
					}
					gb.price(plan.spans)
					plan.bytes += gb.bytes
					plan.partial = plan.partial || gb.partial
					for c := range gb.chunks {
						gb.chunks[c].locs = keptLocs[c]
					}
					plan.groups = append(plan.groups, gb)
				}
			}
		}
	}
	return nil
}

// testNoIndexFetch, set by tests that compare the two, leaves every
// OffsetIndex to the load that needs it.
var testNoIndexFetch bool

// fetchOffsetIndexes reads together, into the operation's windows, the
// OffsetIndexes that planColumns loads of part p and neither the Dataset
// nor the part's retained metadata holds, dropping those of earlier parts.
// It judges nothing: openColumn loads each index from the windows, and
// checks it there, or from storage when they had no room for it or its read
// failed, so that a failure is reported where that load meets it.
func (plan *Plan) fetchOffsetIndexes(ctx context.Context, p *part) {
	o := operationOf(ctx)
	if p.r.local || testNoIndexFetch || o == nil {
		return
	}
	var exts []extent
	last := -1
	k := sort.Search(len(plan.spans), func(k int) bool { return plan.spans[k].end > p.start })
	for ; k < len(plan.spans) && plan.spans[k].start < p.start+p.rows; k++ {
		sp := plan.spans[k]
		j := sort.Search(len(p.groups), func(j int) bool { return p.groups[j].end() > sp.start })
		for j = max(j, last+1); j < len(p.groups) && p.groups[j].start < sp.end; j++ {
			last = j
			grp := p.groups[j]
			for _, name := range plan.columns {
				col, ok := p.leaves[name]
				if !ok || p.locs[grp.physical][col.index].Load() != nil {
					continue
				}
				meta := &p.footer.Metadata().RowGroups[grp.physical].Columns[col.index]
				off, size := meta.OffsetIndexOffset, int64(meta.OffsetIndexLength)
				if off == 0 || p.checkIndexExtent(grp.physical, off, meta.OffsetIndexLength) != nil || p.retainedBytes(off, size) != nil {
					continue
				}
				n, _ := p.retainedSuffix(off, size)
				exts = append(exts, extent{p.dataFile, off, size - n, grp.end()})
			}
		}
	}
	if len(exts) < 2 {
		return // openColumn reads the one itself
	}
	sortExtents(exts)
	w := o.windows()
	w.release(p.start)
	w.fetch(exts, true)
}

// uncheckedParts returns the parts holding a row of the plan that no read
// has checked, in dataset order.
func (plan *Plan) uncheckedParts() []int {
	r := plan.r
	var parts []int
	for _, sp := range plan.spans {
		for i := r.partAt(sp.start); i < len(r.parts) && r.parts[i].start < sp.end; i++ {
			if n := len(parts); !r.parts[i].ready.Load() && (n == 0 || parts[n-1] != i) {
				parts = append(parts, i)
			}
		}
	}
	return parts
}

// checked reports whether every part holding a row of the plan is
// checked.
func (plan *Plan) checked() bool {
	for _, sp := range plan.spans {
		if !plan.r.checkedRows(sp.start, sp.end) {
			return false
		}
	}
	return true
}

// checkedRows reports whether every part holding one of the rows
// [start, end) is checked.
func (r *reader) checkedRows(start, end int64) bool {
	if start >= end {
		return true
	}
	for i := r.partAt(start); i < len(r.parts) && r.parts[i].start < end; i++ {
		if !r.parts[i].ready.Load() {
			return false
		}
	}
	return true
}

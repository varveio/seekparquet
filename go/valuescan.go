// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"slices"
	"sort"

	"github.com/parquet-go/parquet-go"
)

// ValueBatch is a positive run of consecutive selected rows in dataset
// order, as Fold.Add receives it. It never crosses a row group, a
// projected column's page boundary, or a gap in the selection. Its maximum
// size is bounded by the reader. Only batches the reader hands over carry
// data; the zero value is empty.
//
// The batch, column views and value bytes are borrowed and read-only,
// valid only until the callback that received the batch returns. Copying
// a ValueBatch or ColumnView does not retain values; use
// ColumnView.Value(i).Clone(). Start returns an independently owned
// position.
//
// Dataset ordinals and counts are int64; batch indexes and lengths are int.
// Compute a row's ordinal as start + int64(i), without converting start to int.
type ValueBatch struct {
	ds     uint64
	start  int64
	n      int
	values [][]parquet.Value
	// kinds are the columns' physical types, KindNone for a column the
	// part lacks, as Batch's.
	kinds []Kind
}

// Len returns the number of rows in the batch.
func (b *ValueBatch) Len() int { return b.n }

// Start returns an owned position at the batch's first row.
// Row i has dataset ordinal start + int64(i), where start is Start's ordinal.
// The position remains inspectable after the callback and Dataset.Close.
func (b *ValueBatch) Start() RowPosition { return RowPosition{ds: b.ds, ordinal: b.start} }

// Column returns the borrowed values of projection slot c, following
// Fold.Columns, with the same null and absent semantics as Batch.Column.
// It panics when c is outside the projection.
func (b *ValueBatch) Column(c int) ColumnView {
	if k := b.kinds[c]; k != KindNone {
		return presentView(b.values[c], k)
	}
	return absentView(b.n)
}

// maxValueBatch bounds a batch of no present column: the rows of an
// absent column's view (absentView).
const maxValueBatch = len(absentValues)

// scanValues hands fn borrowed batches of the plan's projected values,
// in dataset order, with overlapping selected rows yielded once.
//
// It executes the plan's row positions without seeking through keys,
// decoding interior key pages, or computing equal-key offsets.
// A key column explicitly included in the projection is read as requested.
//
// Selected parts and projected pages receive their normal structural
// and decoding checks. Success does not certify unread key pages.
//
// st is reset and filled on every exit. A nil fn is ErrInvalidRequest.
// Cancellation, callback errors, Stop and Dataset lifetime follow Plan.Scan.
// Source caching follows the storage layer's policy, as it does for Plan.Scan.
// Each concurrent scan has independent borrowed storage.
//
// Value pages are located by their OffsetIndex row positions; a chunk
// without one is walked by its page headers from its start. A plan with
// no columns yields batches of rows alone, at most 4,096 each and within
// a row group, checking the parts holding them and reading nothing else.
func (plan *Plan) scanValues(ctx context.Context, st *ReadStats, fn func(*ValueBatch) error) (err error) {
	st, spare := takeStats(st)
	defer dropStats(spare)
	if fn == nil {
		return invalidRequest("a nil batch callback")
	}
	r := plan.r
	rctx, err := r.begin(ctx)
	if err != nil {
		return err
	}
	defer rctx.done(ctx, &err, st)
	v := &valueScan{
		ctx: rctx, st: st, r: r, columns: plan.columns,
		b:       ValueBatch{ds: r.id, values: make([][]parquet.Value, len(plan.columns)), kinds: make([]Kind, len(plan.columns))},
		scratch: make([]pageScratch, len(plan.columns)),
		pages:   make([]*columnPages, len(plan.columns)),
		g:       groupRef{-1, 0},
		plan:    r.newReadPlan(rctx, plan.columns, plan.spans, 0),
	}
	for _, sp := range plan.spans {
		if err := v.span(sp.start, sp.end, fn); err != nil {
			if err == Stop {
				return nil
			}
			return err
		}
	}
	return nil
}

// valueScan is one scanValues call: the projected chunks of the row group
// it is in, and the batch it hands over.
type valueScan struct {
	ctx     context.Context
	st      *ReadStats
	r       *reader
	columns []string
	plan    *readPlan
	b       ValueBatch
	scratch []pageScratch
	pages   []*columnPages
	g       groupRef // the row group pages belong to
	// part is the part of row group g. keySlot is the projection slot of
	// the key column when the part is sliced and the scan projects it, -1
	// otherwise, and keyPage the first row of the key page checked last,
	// -1 for none (checkKeyPage).
	part    *part
	keySlot int
	keyPage int64
	chunks  openChunks
}

// span hands fn the rows [start, end) in batches.
func (v *valueScan) span(start, end int64, fn func(*ValueBatch) error) error {
	r := v.r
	for i := r.partAt(start); i < len(r.parts) && r.parts[i].start < end; i++ {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		p, err := r.part(v.ctx, i, v.st)
		if err != nil {
			return err
		}
		j := sort.Search(len(p.groups), func(j int) bool { return p.groups[j].end() > start })
		for ; j < len(p.groups) && p.groups[j].start < end; j++ {
			grp := p.groups[j]
			from, to := grp.row(max(start, grp.start)), grp.row(min(end, grp.end()))
			if err := v.open(p, groupRef{i, j}, from); err != nil {
				return err
			}
			for row := from; row < to; {
				k, err := v.load(row, to)
				if err != nil {
					return err
				}
				b := &v.b
				b.start, b.n = grp.ordinal(row), int(k)
				for c, cp := range v.pages {
					if cp != nil {
						at := row - cp.first
						b.values[c] = cp.values[at : at+k : at+k]
					} else {
						b.values[c] = nil
					}
				}
				if err := v.ctx.Err(); err != nil {
					return err
				}
				if err := fn(b); err != nil {
					return err
				}
				row += k
			}
		}
	}
	return nil
}

// open opens the projected chunks of row group g of part p, unless they
// are open.
func (v *valueScan) open(p *part, g groupRef, row int64) error {
	if g == v.g {
		return nil
	}
	open, owned := v.chunks.enter(p, p.groups[g.index].physical, row, v.pages)
	v.g = g
	v.part, v.keySlot, v.keyPage = p, -1, -1
	if !open {
		// Chunks open for an earlier part of the file, to read on from.
		// The key page one holds was checked for the file's parts when it
		// was loaded (load), so for this part too.
		for c, name := range v.columns {
			cp := v.pages[c]
			v.b.kinds[c] = KindNone
			if cp != nil {
				v.b.kinds[c] = kindOf(cp.c.col.typ.Kind())
			}
			if p.sliced && name == v.r.key.Column && v.keySlot < 0 {
				if v.keySlot = c; cp != nil && len(cp.values) > 0 {
					v.keyPage = cp.first
				}
			}
		}
		return nil
	}
	if err := p.checkProjection(v.columns); err != nil {
		v.g = groupRef{-1, 0}
		v.chunks.reset()
		return err
	}
	for c, name := range v.columns {
		if first := slices.Index(v.columns[:c], name); first >= 0 {
			v.pages[c], v.b.kinds[c] = v.pages[first], v.b.kinds[first]
			continue
		}
		if p.sliced && name == v.r.key.Column {
			v.keySlot = c
		}
		scratch := &v.scratch[c]
		if owned {
			scratch = nil
		}
		cp, err := p.openColumn(v.ctx, p.groups[g.index].physical, name, v.st, scratch)
		if err != nil {
			v.g = groupRef{-1, 0}
			v.chunks.reset()
			return err
		}
		v.b.kinds[c] = KindNone
		if cp != nil {
			cp.planned, cp.owned = true, owned
			v.b.kinds[c] = kindOf(cp.c.col.typ.Kind())
		}
		v.pages[c] = cp
	}
	return nil
}

// load loads, in every projected chunk, the page holding row of the
// current row group, and returns how many rows from row on, before to,
// they all hold.
func (v *valueScan) load(row, to int64) (int64, error) {
	if v.plan != nil {
		v.plan.w.release(v.r.group(v.g).ordinal(row))
		for _, cp := range v.pages {
			if cp == nil || row >= cp.first && row < cp.first+int64(len(cp.values)) {
				continue
			}
			off, size := cp.off, min(cp.c.end-cp.off, min(4<<10, v.r.limits.headerBytes()))
			if cp.locs == nil {
				// The header walker never returns to bytes before off. Retire
				// consumed prefixes even in chunks larger than a wave.
				w := v.plan.w
				w.mu.Lock()
				w.dropLocked(func(x *window) bool {
					return x.p == cp.c.p && x.off >= cp.c.start && x.end() <= cp.off
				})
				w.mu.Unlock()
			}
			if cp.locs != nil {
				loc := cp.locs[pageAt(cp.locs, row)]
				off, size = loc.offset, loc.size
			}
			if !v.plan.w.holds(cp.c.p, off, size) {
				v.wave(row)
				break
			}
		}
	}
	k := to - row
	if len(v.pages) == 0 || slices.Contains(v.pages, nil) {
		k = min(k, int64(maxValueBatch))
	}
	for c, cp := range v.pages {
		if cp == nil {
			continue
		}
		if err := cp.load(row); err != nil {
			return 0, err
		}
		if c == v.keySlot && cp.first != v.keyPage {
			if err := v.checkKeyPage(cp); err != nil {
				return 0, err
			}
			v.keyPage = cp.first
		}
		k = min(k, cp.first+int64(len(cp.values))-row)
	}
	return k, nil
}

// checkKeyPage checks the ends of sliced parts on the key page cp holds,
// which the scan decoded as a projected column of a sliced part: those of
// every part of the file on the page (checkPageEnds), or of the scan's own
// part when it is the file's only one (part.checkEnds). The scan reads no
// key page to check keys, but a key page it decodes for its values shows
// a part's first and last keys and the rows around them as any decoded key
// page does (PART-8). The keys between them are not checked here: without
// FoldOptions.CheckKeys a fold does not certify the keys of its rows, of a
// sliced part as of any other.
func (v *valueScan) checkKeyPage(cp *columnPages) error {
	p := v.part
	physical := cp.c.physical
	i := -1 // the page's number, known when the chunk has an OffsetIndex
	if cp.locs != nil {
		i = pageAt(cp.locs, cp.first)
	}
	key := func(j int) []byte { return cp.values[j].ByteArray() }
	if len(p.entries) > 1 {
		return p.checkPageEnds(physical, i, cp.first, len(cp.values), key)
	}
	fileRow := p.starts[sort.SearchInts(p.physicals, physical)] + cp.first
	return p.checkEnds(physical, i, fileRow, len(cp.values), key)
}

// wave reads a bounded wave of projected pages from row on. It uses the
// read plan's spans and operation windows, but needs no key page index.
// Locations are scheduling hints; openColumn and load still check the data.
func (v *valueScan) wave(row int64) {
	rp := v.plan
	g := v.g
	from := v.r.group(g).ordinal(row)
	var exts []extent
	var total int64
	for g.part < len(v.r.parts) {
		p := v.r.parts[g.part]
		if !p.ready.Load() {
			break
		}
		if g.index >= len(p.groups) {
			g = groupRef{g.part + 1, 0}
			continue
		}
		grp := p.groups[g.index]
		ranges, done := rp.rows(grp, max(from, grp.start))
		if done {
			break
		}
		var pages []*columnPages
		if g == v.g {
			pages = v.pages
		}
		for _, u := range rp.valueUnits(p, g, ranges, pages) {
			if u.stop {
				goto fetch
			}
			var fresh []extent
			var size int64
			for _, e := range u.exts {
				if e.size > 0 && !rp.w.holds(e.p, e.off, e.size) {
					fresh = append(fresh, e)
					size += e.size
				}
			}
			if total > 0 && total+size > rp.waveBytes || len(exts)+len(fresh) > MaxReadRanges {
				goto fetch
			}
			exts = append(exts, fresh...)
			total += size
		}
		g = g.next()
	}
fetch:
	sortExtents(exts)
	rp.w.fetchWave(exts, nil)
}

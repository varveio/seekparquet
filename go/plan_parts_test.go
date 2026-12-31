// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"math/rand"
	"slices"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// partsHolding returns the entries of d's manifest that hold one of the
// selected rows, given by position in the dataset.
func partsHolding(d *Dataset, selected func(row int64) bool) []int {
	var out []int
	row := int64(0)
	for i, e := range d.Metadata().Parts {
		holds := false
		for range e.Rows {
			holds = holds || selected(row)
			row++
		}
		if holds {
			out = append(out, i)
		}
	}
	return out
}

// checkPartIndexes requires plan to list want, and its shards the parts of
// their own rows.
func checkPartIndexes(t *testing.T, d *Dataset, plan *Plan, want []int) {
	t.Helper()
	if got := plan.PartIndexes(); !slices.Equal(got, want) || (got == nil) != (len(want) == 0) {
		t.Fatalf("parts %v, want %v", got, want)
	}
	shards, err := plan.Split(ctx, 3, nil)
	must(t, err)
	for i, shard := range shards {
		spans := shard.InputRowSpans()
		want := partsHolding(d, func(row int64) bool {
			return slices.ContainsFunc(spans, func(sp RowSpan) bool {
				start, _ := sp.Start.Ordinal()
				end, _ := sp.End.Ordinal()
				return row >= start && row < end
			})
		})
		if got := shard.PartIndexes(); !slices.Equal(got, want) {
			t.Fatalf("shard %d has parts %v, want %v", i, got, want)
		}
	}
}

// TestPlanPartIndexes: a plan lists the parts holding its rows, whatever
// selects them, and also after Close.
func TestPlanPartIndexes(t *testing.T) {
	keys := fixtureKeys(300)
	dir := write(t, parts(testutil.Part{GroupRows: 25, PageBytes: 256}, split(keys, 6)...)) // 50 rows each
	at := func(i int) []byte { return []byte(keys[i]) }
	for _, c := range []struct {
		name       string
		selections []Selection
		want       []int
	}{
		{"no selections", nil, nil},
		{"every key", []Selection{{}}, []int{0, 1, 2, 3, 4, 5}},
		{"between two keys", []Selection{{Span: Span{Start: append(at(70), 0), End: at(71)}}}, nil},
		{"a part's last key", []Selection{{Span: KeySpan(at(99))}}, []int{1}},
		{"up to a part's first key", []Selection{{Span: Span{Start: at(60), End: at(100)}}}, []int{1}},
		{"two spans of one part", []Selection{{Span: KeySpan(at(110))}, {Span: KeySpan(at(140))}}, []int{2}},
		{"spans that meet in a part", []Selection{{Span: Span{Start: at(160), End: at(260)}}, {Span: Span{Start: at(40), End: at(155)}}}, []int{0, 1, 2, 3, 4, 5}},
		{"spans apart", []Selection{{Span: KeySpan(at(290))}, {Span: KeySpan(at(10))}}, []int{0, 5}},
		{"after a cursor", []Selection{{Span: Span{End: at(160)}, Cursor: RowCursor(at(99), 0)}}, []int{2, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := open(t, dir, OpenOptions{})
			plan, err := d.Plan(ctx, c.selections, nil, nil)
			must(t, err)
			checkPartIndexes(t, d, plan, c.want)
			must(t, d.Close())
			if got := plan.PartIndexes(); !slices.Equal(got, c.want) {
				t.Fatalf("parts after Close: %v", got)
			}
		})
	}
}

// TestPlanPartIndexesSliced plans random row spans of datasets whose
// manifests name one file in many entries: each entry is its own part, and
// listing the parts neither opens nor reads a file.
func TestPlanPartIndexesSliced(t *testing.T) {
	ds := randomSliced(t, 5, true, 300, 12)
	store := loadSliceStore(t, ds.dir, true)
	d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: ds.manifest})
	must(t, err)
	t.Cleanup(func() { _ = d.Close() })
	if files := d.Metadata().Files(); len(files) >= len(ds.entries) {
		t.Fatalf("%d files for %d entries", len(files), len(ds.entries))
	}
	reads := store.reads.Load()
	rng := rand.New(rand.NewSource(9))
	for range 60 {
		// From an entry's start to about its end, or a later one's.
		from := rng.Intn(len(ds.entries))
		last := ds.entries[from+rng.Intn(len(ds.entries)-from)]
		lo := ds.entries[from].start
		hi := min(last.start+last.rows+int64(rng.Intn(3)-1), int64(len(ds.want)))
		plan, err := d.PlanRows(ctx, []RowSpan{d.r.rowSpan(lo, hi)}, nil, nil)
		must(t, err)
		checkPartIndexes(t, d, plan, partsHolding(d, func(row int64) bool { return row >= lo && row < hi }))
	}
	if opens, n := store.partOpens(), store.reads.Load()-reads; len(opens) != 0 || n != 0 {
		t.Fatalf("opened %v and read %d times", opens, n)
	}
}

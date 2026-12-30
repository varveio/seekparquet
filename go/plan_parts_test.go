// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"math/rand"
	"slices"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// openedParts returns, for each part of d, whether a read has checked it.
func openedParts(d *Dataset) []bool {
	out := make([]bool, len(d.r.parts))
	for i, p := range d.r.parts {
		out[i] = p.ready.Load()
	}
	return out
}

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

// checkParts requires plan to list want, checking no part, and the shards
// of plan to list the parts of their own rows.
func checkParts(t *testing.T, what string, d *Dataset, plan *Plan, want []int) {
	t.Helper()
	before := openedParts(d)
	got := plan.PartIndexes()
	if !slices.Equal(got, want) || (got == nil) != (len(want) == 0) {
		t.Fatalf("%s: parts %v, want %v", what, got, want)
	}
	if !slices.Equal(openedParts(d), before) {
		t.Fatalf("%s: Parts checked a part", what)
	}
	for i := range got {
		got[i] = -1
	}
	if again := plan.PartIndexes(); !slices.Equal(again, want) {
		t.Fatalf("%s: parts %v after the caller changed the first result, want %v", what, again, want)
	}
	shards, err := plan.Split(ctx, 3, nil)
	must(t, err)
	var all []int
	for i, shard := range shards {
		spans := shard.InputRowSpans()
		want := partsHolding(d, func(row int64) bool {
			return slices.ContainsFunc(spans, func(sp RowSpan) bool {
				start, _ := sp.Start.Ordinal()
				end, _ := sp.End.Ordinal()
				return row >= start && row < end
			})
		})
		got := shard.PartIndexes()
		if !slices.Equal(got, want) {
			t.Fatalf("%s: shard %d has parts %v, want %v", what, i, got, want)
		}
		all = append(all, got...)
	}
	slices.Sort(all)
	if all = slices.Compact(all); !slices.Equal(all, want) {
		t.Fatalf("%s: the shards have parts %v, want %v", what, all, want)
	}
}

// TestPlanPartIndexes: a plan lists the parts holding its rows, whatever selects
// them, with and without columns, and whether or not a read has checked
// them.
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
		{"no key", []Selection{{Span: Span{End: []byte{}}}}, nil},
		{"past the last key", []Selection{{Span: Span{Start: append(at(299), 0)}}}, nil},
		{"between two keys", []Selection{{Span: Span{Start: append(at(70), 0), End: at(71)}}}, nil},
		{"one key", []Selection{{Span: KeySpan(at(120))}}, []int{2}},
		{"a part's last key", []Selection{{Span: KeySpan(at(99))}}, []int{1}},
		{"a part's first key", []Selection{{Span: KeySpan(at(100))}}, []int{2}},
		{"up to a part's first key", []Selection{{Span: Span{Start: at(60), End: at(100)}}}, []int{1}},
		{"after a part's last key", []Selection{{Span: Span{Start: at(99), StartExclusive: true, End: at(101)}}}, []int{2}},
		{"across unchecked parts", []Selection{{Span: Span{Start: at(60), End: at(260)}}}, []int{1, 2, 3, 4, 5}},
		{"two spans of one part", []Selection{{Span: KeySpan(at(110))}, {Span: KeySpan(at(140))}}, []int{2}},
		{"spans that meet in a part", []Selection{{Span: Span{Start: at(160), End: at(260)}}, {Span: Span{Start: at(40), End: at(155)}}}, []int{0, 1, 2, 3, 4, 5}},
		{"spans apart", []Selection{{Span: KeySpan(at(290))}, {Span: KeySpan(at(10))}}, []int{0, 5}},
		{"after a cursor", []Selection{{Span: Span{End: at(160)}, Cursor: RowCursor(at(99), 0)}}, []int{2, 3}},
	} {
		for _, columns := range [][]string{nil, {"size"}} {
			d := open(t, dir, OpenOptions{})
			plan, err := d.Plan(ctx, c.selections, columns, nil)
			must(t, err)
			checkParts(t, c.name, d, plan, c.want)
		}
	}

	src := &extentSource{Source: dirOf(t, dir)}
	d, err := OpenDataset(ctx, src, OpenOptions{})
	must(t, err)
	t.Cleanup(func() { _ = d.Close() })
	plan, err := d.Plan(ctx, []Selection{{Span: Span{Start: at(50), End: at(250)}}}, nil, nil)
	must(t, err)
	if opened := openedParts(d); !slices.Equal(opened, []bool{false, true, false, false, false, false}) {
		t.Fatalf("planning checked parts %v", opened)
	}
	src.take()
	if got := plan.PartIndexes(); !slices.Equal(got, []int{1, 2, 3, 4}) {
		t.Fatalf("parts %v", got)
	}
	if reads := src.take(); len(reads) != 0 {
		t.Fatalf("Parts read %+v", reads)
	}
	must(t, d.Close())
	if got := plan.PartIndexes(); !slices.Equal(got, []int{1, 2, 3, 4}) {
		t.Fatalf("parts after Close: %v", got)
	}
}

// TestPlanPartIndexesSliced plans random key and row spans of datasets whose
// manifests name one file in many entries: each entry is its own part, and
// listing the parts opens no file.
func TestPlanPartIndexesSliced(t *testing.T) {
	for _, unique := range []bool{true, false} {
		ds := randomSliced(t, 5, unique, 300, 12)
		store := loadSliceStore(t, ds.dir, true)
		newDataset := func() *Dataset {
			d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: ds.manifest})
			must(t, err)
			t.Cleanup(func() { _ = d.Close() })
			return d
		}
		d := newDataset()
		if files := d.Metadata().Files(); len(files) >= len(ds.entries) {
			t.Fatalf("%d files for %d entries", len(files), len(ds.entries))
		}
		rng := rand.New(rand.NewSource(9))
		for i := range 60 {
			if i%10 == 0 {
				d = newDataset() // with no part checked
			}
			columns := [][]string{nil, {"size"}}[i%2]
			spans := make([]Span, 1+rng.Intn(3))
			selections := make([]Selection, len(spans))
			for j := range spans {
				a, b := rng.Intn(len(ds.want)), rng.Intn(len(ds.want))
				spans[j] = Span{Start: []byte(ds.want[min(a, b)].key), StartExclusive: rng.Intn(2) == 0, End: []byte(ds.want[max(a, b)].key)}
				selections[j].Span = spans[j]
			}
			plan, err := d.Plan(ctx, selections, columns, nil)
			must(t, err)
			reads := store.reads.Load()
			_ = plan.PartIndexes()
			if n := store.reads.Load(); n != reads {
				t.Fatalf("Parts read storage %d times", n-reads)
			}
			checkParts(t, describe(selections[0]), d, plan, partsHolding(d, func(row int64) bool { return selectsAny(spans, []byte(ds.want[row].key)) }))

			// The same dataset by row position, entry edges included.
			e := ds.entries[rng.Intn(len(ds.entries))]
			lo := e.start
			hi := min(lo+e.rows+int64(rng.Intn(3)-1), int64(len(ds.want)))
			byRow, err := d.PlanRows(context.Background(), []RowSpan{d.r.rowSpan(lo, hi)}, columns, nil)
			must(t, err)
			checkParts(t, "by row", d, byRow, partsHolding(d, func(row int64) bool { return row >= lo && row < hi }))
		}
	}
}

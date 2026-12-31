// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// TestPlanPartIndexes: a plan lists the parts holding its rows, whatever
// selects them, and also after Close; a shard lists those of its own rows.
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
			plan, err := open(t, dir, OpenOptions{}).Plan(ctx, c.selections, nil, nil)
			must(t, err)
			if got := plan.PartIndexes(); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("parts %v, want %v", got, c.want)
			}
		})
	}
	d := verified(t, dir, OpenOptions{})
	plan, err := d.Plan(ctx, []Selection{{Span: Span{Start: at(60), End: at(160)}}}, nil, nil)
	must(t, err)
	shards, err := plan.Split(ctx, 4, nil)
	must(t, err)
	must(t, d.Close())
	var got [][]int
	for _, shard := range shards {
		got = append(got, shard.PartIndexes())
	}
	if want := [][]int{{1}, {1}, {2}, {2, 3}}; !reflect.DeepEqual(got, want) { // cut at rows 75, 100 and 125
		t.Fatalf("shards' parts %v, want %v", got, want)
	}
	if got := plan.PartIndexes(); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("parts after Close: %v", got)
	}
}

// TestPlanPartIndexesSliced: each manifest entry of one file is its own
// part, and listing the parts neither opens nor reads a file.
func TestPlanPartIndexesSliced(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	groups := slicedGroups(rng, 40, true, 0)
	var segments []slicedSegment
	for i, file := range []int{0, 1, 0, 0} {
		segments = append(segments, slicedSegment{groups: groups[10*i : 10*i+10], file: file, selected: true})
	}
	ds := buildSliced(t, rng, true, segments)
	store := loadSliceStore(t, ds.dir, true)
	d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: ds.manifest})
	must(t, err)
	t.Cleanup(func() { _ = d.Close() })
	reads := store.reads.Load()
	for _, c := range []struct {
		spans  []RowSpan
		want   []int
		shards [][]int
	}{
		{[]RowSpan{d.r.rowSpan(15, 35)}, []int{1, 2, 3}, [][]int{{1}, {2}, {3}}},
		{[]RowSpan{d.r.rowSpan(0, 10), d.r.rowSpan(35, 40)}, []int{0, 3}, [][]int{{0, 3}}},
	} {
		plan, err := d.PlanRows(ctx, c.spans, nil, nil)
		must(t, err)
		shards, err := plan.Split(ctx, 3, nil)
		must(t, err)
		var got [][]int
		for _, shard := range shards {
			got = append(got, shard.PartIndexes())
		}
		if whole := plan.PartIndexes(); !slices.Equal(whole, c.want) || !reflect.DeepEqual(got, c.shards) {
			t.Errorf("parts %v of shards %v, want %v of %v", whole, got, c.want, c.shards)
		}
	}
	if opens, n := store.partOpens(), store.reads.Load()-reads; len(opens) != 0 || n != 0 {
		t.Fatalf("opened %v and read %d times", opens, n)
	}
}

// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// TestSlicedEntriesShareFile opens a file that many entries name once, and
// reads its footer and each row group's key page index once, whatever
// reads and however many at a time: through plain files and through
// RangeReader files.
func TestSlicedEntriesShareFile(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(21)), 400, true, 0)
	var segments []slicedSegment
	for lo := 0; lo < 400; lo += 2 {
		file := 0
		if lo == 200 {
			file = 1 // rows of another file between two runs of the first
		}
		segments = append(segments, slicedSegment{groups: g[lo : lo+2], file: file, selected: true})
	}
	ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 128, GroupRows: 64} })
	if len(ds.entries) != 200 {
		t.Fatalf("%d entries, want 200", len(ds.entries))
	}
	wantOpens := map[string]int{testutil.PartPath(0): 1, testutil.PartPath(1): 1}

	for _, ranged := range []bool{false, true} {
		t.Run(fmt.Sprintf("ranged=%v", ranged), func(t *testing.T) {
			store := loadSliceStore(t, ds.dir, ranged)
			d, err := OpenDataset(ctx, store, OpenOptions{Manifest: ds.manifest})
			must(t, err)
			if len(store.partOpens()) != 0 {
				t.Fatalf("opening read part files: %v", store.partOpens())
			}

			// First touches from many requests at once.
			var wg sync.WaitGroup
			for i := range 16 {
				wg.Go(func() {
					if _, err := d.Get(ctx, []byte(ds.want[i*20].key), nil, slicedColumns...); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()

			var st ReadStats
			sameRows(t, "the whole dataset", slicedScanStats(t, d, &st), ds.want)
			must(t, d.Verify(ctx, nil))
			_, err = d.BuildListIndex(ctx, ListIndexOptions{})
			must(t, err)
			checkSlicedList(t, d, ds.want, "", 50)

			if got := store.partOpens(); fmt.Sprint(got) != fmt.Sprint(wantOpens) {
				t.Fatalf("part files opened %v, want each once: %v", got, wantOpens)
			}
			if len(d.r.files) != 2 || st.PartsOpened != 0 {
				t.Fatalf("%d files for %d entries, %d parts opened by a scan after the first touches", len(d.r.files), len(d.r.parts), st.PartsOpened)
			}
			file := d.r.files[0]
			groups := 0
			for _, p := range d.r.parts {
				if p.dataFile != d.r.files[0] && p.dataFile != d.r.files[1] || p.footer != p.dataFile.footer {
					t.Fatalf("entry of %s does not share its file's state", p.name)
				}
				groups += len(p.groups)
			}
			// The retained key page indexes are the file's, one per row
			// group, however many entries select rows of it.
			indexes := 0
			for i := range file.index {
				if file.index[i].Load() != nil {
					indexes++
				}
			}
			if rowGroups := len(file.physicals); indexes != rowGroups || groups <= rowGroups {
				t.Fatalf("%d key page indexes kept for %d row groups in %d entry groups", indexes, rowGroups, groups)
			}
			must(t, d.Close())
			if n := store.open.Load(); n != 0 {
				t.Fatalf("%d files left open after Close", n)
			}
		})
	}
}

// slicedScanStats is slicedScan with the scan's statistics.
func slicedScanStats(t testing.TB, d *Dataset, st *ReadStats) []slicedRow {
	t.Helper()
	var got []slicedRow
	must(t, d.Scan(ctx, Query{Columns: slicedColumns}, st, func(b *Batch) error {
		for i := range b.Len() {
			got = append(got, readRow(t, b.Row(i)))
		}
		return nil
	}))
	return got
}

// TestSlicedReadBudget compares the source reads of a prefix count, a fold
// and a listing over a sliced dataset with those over the same rows
// written as plain parts, one part for each entry, with the same pages and
// row groups: the sliced dataset, whose three entries name two files,
// makes no more reads than the three plain parts.
func TestSlicedReadBudget(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(31)), 900, true, 0)
	geometry := testutil.Part{PageBytes: 256, GroupRows: 150}
	// A base file whose rows 300 to 420 were replaced: the replaced rows
	// stay in it, selected by no entry, and a second file holds their
	// replacement.
	var old, patch [][]testutil.Row
	for i := 300; i < 420; i++ {
		if i%2 == 0 {
			old = append(old, g[i])
		} else {
			patch = append(patch, g[i])
		}
	}
	ds := buildSlicedWith(t, true, []slicedSegment{
		{groups: g[:300], file: 0, selected: true}, {groups: old, file: 0}, {groups: patch, file: 1, selected: true, whole: true},
		{groups: g[420:], file: 0, selected: true},
	}, func(int) testutil.Part { return geometry })

	plain := testutil.Dataset{}
	for _, groups := range [][][]testutil.Row{g[:300], patch, g[420:]} {
		part := geometry
		var rows []testutil.Row
		for _, group := range groups {
			rows = append(rows, group...)
		}
		part.Rows = rows
		plain.Parts = append(plain.Parts, part)
	}
	plainDir := write(t, plain)

	type totals struct{ rows, size int64 }
	fold := Fold[totals]{
		Columns: []string{"size"},
		Add: func(acc *totals, rows *ValueBatch) error {
			for i := range rows.Len() {
				acc.rows, acc.size = acc.rows+1, acc.size+rows.Column(0).Int64(i)
			}
			return nil
		},
		Merge: func(into, from *totals) { into.rows, into.size = into.rows+from.rows, into.size+from.size },
	}
	// Each operation runs on a dataset no read has touched, and returns
	// what it found with the source reads it made.
	ops := map[string]func(t *testing.T, d *Dataset) (string, int64){
		"prefix count": func(t *testing.T, d *Dataset) (string, int64) {
			var st ReadStats
			plan, err := d.Plan(ctx, []Selection{{Span: PrefixSpan([]byte("d07/"))}, {Span: Span{Start: []byte("d06/s2"), End: []byte("d11/")}}}, nil, &st)
			must(t, err)
			n, _ := plan.Count()
			return fmt.Sprint(n), st.SourceReads
		},
		"fold": func(t *testing.T, d *Dataset) (string, int64) {
			var st ReadStats
			out, err := FoldRows(ctx, d, []RowSpan{d.r.rowSpan(250, 480), d.r.rowSpan(600, 700)}, fold, FoldOptions{CheckKeys: true}, &st)
			must(t, err)
			return fmt.Sprint(out), st.SourceReads
		},
		"listing": func(t *testing.T, d *Dataset) (string, int64) {
			var st, total ReadStats
			var out []string
			var cursor *Cursor
			for {
				entries, err := d.List(ctx, ListQuery{Prefix: []byte("d"), Delimiter: '/', Cursor: cursor, Limit: 7}, &st)
				must(t, err)
				total.Add(st)
				for _, e := range entries {
					out = append(out, string(e.Bytes()))
				}
				if len(entries) < 7 {
					return fmt.Sprint(out), total.SourceReads
				}
				cursor = entries[len(entries)-1].Cursor()
			}
		},
	}
	for name, op := range ops {
		for _, ranged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ranged=%v", name, ranged), func(t *testing.T) {
				sliced, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, ranged), OpenOptions{Manifest: ds.manifest})
				must(t, err)
				defer sliced.Close()
				whole, err := OpenDataset(ctx, loadSliceStore(t, plainDir, ranged), OpenOptions{})
				must(t, err)
				defer whole.Close()
				got, slicedReads := op(t, sliced)
				want, plainReads := op(t, whole)
				if got != want {
					t.Fatalf("the sliced dataset answers %s, the plain parts %s", got, want)
				}
				if slicedReads > plainReads || slicedReads == 0 {
					t.Fatalf("%d source reads over the sliced dataset, %d over the plain parts", slicedReads, plainReads)
				}
				t.Logf("%d source reads sliced, %d plain", slicedReads, plainReads)
			})
		}
	}
}

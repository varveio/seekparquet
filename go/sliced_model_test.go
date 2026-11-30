// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// TestSlicedModel reads datasets of sliced entries every way the reader
// reads, and compares each result with the rows the manifest selects, kept
// as a plain sorted slice: seeded random layouts of interleaved row ranges
// of shared files (randomSliced), with unique keys and with groups of
// equal keys, through a local directory and through a Source of
// RangeReader files.
func TestSlicedModel(t *testing.T) {
	seeds := []int64{1, 2, 3, 4, 5, 6}
	if testing.Short() {
		seeds = seeds[:2]
	}
	for _, unique := range []bool{true, false} {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("unique=%v/seed=%d", unique, seed), func(t *testing.T) {
				t.Parallel()
				ds := randomSliced(t, seed, unique, 500, 1+int(seed%3)*12)
				if len(ds.entries) < 8 {
					t.Fatalf("the layout has only %d entries", len(ds.entries))
				}
				t.Run("local", func(t *testing.T) {
					d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
					checkSlicedReads(t, ds, d, seed)
					checkSlicedCuts(t, ds, d)
				})
				t.Run("ranged", func(t *testing.T) {
					d, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, true), OpenOptions{ManifestPath: ds.manifest})
					must(t, err)
					t.Cleanup(func() { _ = d.Close() })
					checkSlicedReads(t, ds, d, seed)
				})
				t.Run("validate", func(t *testing.T) {
					report, err := ValidateDir(ctx, ds.dir, ValidateOptions{ManifestPath: ds.manifest})
					must(t, err)
					if report.Result() != ResultComplete {
						t.Fatalf("validation: %+v", report.Levels)
					}
				})
			})
		}
	}
}

// TestSlicedLayouts runs the model's reads over layouts built by hand: one
// file in three entries with rows no entry selects at its start, middle
// and end; two files whose entries alternate; a sliced entry that selects
// its whole file; and one file cut into many adjacent entries.
func TestSlicedLayouts(t *testing.T) {
	for _, unique := range []bool{true, false} {
		rng := rand.New(rand.NewSource(7))
		g := slicedGroups(rng, 240, unique, 0)
		seg := func(lo, hi, file int, selected bool) slicedSegment {
			return slicedSegment{groups: g[lo:hi], file: file, selected: selected}
		}
		layouts := map[string][]slicedSegment{
			"gaps":       {seg(0, 7, 0, false), seg(7, 60, 0, true), seg(60, 61, 0, true), seg(61, 100, 0, false), seg(100, 239, 0, true), seg(239, 240, 0, false)},
			"alternate":  {seg(0, 50, 0, true), seg(50, 53, 1, true), seg(53, 120, 0, true), seg(120, 200, 1, true), seg(200, 201, 0, true), seg(201, 240, 1, true)},
			"whole file": {seg(0, 240, 0, true)},
		}
		var many []slicedSegment
		for lo := 0; lo < 240; lo += 3 {
			many = append(many, seg(lo, lo+3, 0, true))
		}
		layouts["many entries"] = many
		for name, segments := range layouts {
			t.Run(fmt.Sprintf("unique=%v/%s", unique, name), func(t *testing.T) {
				ds := buildSliced(t, rand.New(rand.NewSource(11)), unique, segments)
				d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
				checkSlicedReads(t, ds, d, 3)
				d, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, true), OpenOptions{ManifestPath: ds.manifest})
				must(t, err)
				t.Cleanup(func() { _ = d.Close() })
				checkSlicedReads(t, ds, d, 4)
				report, err := ValidateDir(ctx, ds.dir, ValidateOptions{ManifestPath: ds.manifest})
				must(t, err)
				if report.Result() != ResultComplete {
					t.Fatalf("validation: %+v", report.Levels)
				}
			})
		}
	}
}

// checkSlicedCuts requires the layout of ds, which d has read, to hold the
// cases the model is for: an entry that begins inside a key page, one that
// begins inside a row group, a file that three or more entries name, and
// rows of a file that no entry selects.
func checkSlicedCuts(t *testing.T, ds *slicedDataset, d *Dataset) {
	t.Helper()
	inPage, inGroup, atPage, entries, unselected := 0, 0, 0, 0, 0
	for _, f := range d.r.files {
		rows := int64(0)
		for _, p := range f.entries {
			rows += p.rows
			if grp := p.groups[0]; p.sliced && grp.lo > 0 {
				inGroup++
				index := f.index[grp.physical].Load()
				if index.pages[index.pageAt(grp.lo)].first == grp.lo {
					atPage++
				} else {
					inPage++
				}
			}
		}
		entries = max(entries, len(f.entries))
		if rows < f.footer.NumRows() {
			unselected++
		}
	}
	if inPage == 0 || inGroup == 0 || entries < 3 || unselected == 0 {
		t.Fatalf("the layout lacks a case: %d entries begin inside a key page, %d inside a row group, a file has %d entries, %d files have unselected rows",
			inPage, inGroup, entries, unselected)
	}
	t.Logf("%d entries of %d files: %d begin inside a key page, %d between two pages of a row group", len(ds.entries), len(ds.files), inPage, atPage)
}

// TestSlicedListSkipsGroup lists a folder whose rows begin inside a row
// group, at the folder's own key, and fill the entry's part of that row
// group and the next: once the row groups' first keys are known the
// listing returns the folder without decoding its keys, with the row of
// its own key, which is the entry's first row and not the row group's.
func TestSlicedListSkipsGroup(t *testing.T) {
	var keys []string
	for i := range 30 {
		keys = append(keys, fmt.Sprintf("c/%03d", i))
	}
	keys = append(keys, "d/")
	for i := range 200 {
		keys = append(keys, fmt.Sprintf("d/%03d", i))
	}
	for i := range 10 {
		keys = append(keys, fmt.Sprintf("e/%03d", i))
	}
	groups := make([][]testutil.Row, len(keys))
	for i, row := range testutil.Rows(keys...) {
		groups[i] = []testutil.Row{row}
	}
	ds := buildSlicedWith(t, true, []slicedSegment{{groups: groups[:30], file: 0}, {groups: groups[30:], file: 0, selected: true}},
		func(int) testutil.Part { return testutil.Part{PageBytes: 128, GroupRows: 50} })

	for _, ranged := range []bool{false, true} {
		d, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, ranged), OpenOptions{ManifestPath: ds.manifest})
		must(t, err)
		t.Cleanup(func() { _ = d.Close() })
		must(t, d.Verify(ctx, nil))
		var st ReadStats
		entries, err := d.List(ctx, ListQuery{Delimiter: '/', Limit: 10, Columns: slicedColumns}, &st)
		must(t, err)
		if st.GroupsSkipped == 0 {
			t.Fatalf("ranged=%v: the listing skipped no row group: %+v", ranged, st)
		}
		if len(entries) != 2 || string(entries[0].CommonPrefix) != "d/" || entries[0].Exact == nil || string(entries[1].CommonPrefix) != "e/" {
			t.Fatalf("ranged=%v: the listing is %+v", ranged, entries)
		}
		if got := readRow(t, *entries[0].Exact); got != ds.want[0] {
			t.Fatalf("ranged=%v: the exact row of d/ is %+v, want %+v", ranged, got, ds.want[0])
		}
		if start, known := entries[0].Rows.Start.Ordinal(); !known || start != 0 {
			t.Fatalf("ranged=%v: d/ starts at row %d (known %v), want 0", ranged, start, known)
		}
		checkSlicedList(t, d, ds.want, "", 3)
	}
}

var slicedColumns = []string{"size", "name"}

// readRow converts a row a read returned.
func readRow(t testing.TB, row Row) slicedRow {
	t.Helper()
	size, ok := row.Value("size")
	name, ok2 := row.Value("name")
	if !ok || !ok2 || size.IsNull() || size.Absent() || name.Absent() {
		t.Fatalf("row %q lacks a projected value", row.Key)
	}
	out := slicedRow{key: string(row.Key), off: row.Offset, size: size.Int64(), name: "<null>"}
	if !name.IsNull() {
		out.name = string(name.Bytes())
	}
	return out
}

// sameRows fails the test unless got is want.
func sameRows(t testing.TB, what string, got, want []slicedRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows, want %d", what, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: row %d is %+v, want %+v", what, i, got[i], want[i])
		}
	}
}

// within returns the positions [lo, hi) of the rows of want that sp
// selects: bounds select whole groups of equal keys.
func within(want []slicedRow, sp Span) (lo, hi int) {
	in := func(key string) bool {
		k := []byte(key)
		switch {
		case !bytes.HasPrefix(k, sp.Prefix):
		case sp.Start != nil && (bytes.Compare(k, sp.Start) < 0 || sp.StartExclusive && bytes.Equal(k, sp.Start)):
		case sp.End != nil && bytes.Compare(k, sp.End) >= 0:
		default:
			return true
		}
		return false
	}
	lo = slices.IndexFunc(want, func(r slicedRow) bool { return in(r.key) })
	if lo < 0 {
		return 0, 0
	}
	for hi = lo; hi < len(want) && in(want[hi].key); hi++ {
	}
	return lo, hi
}

// slicedScan returns the rows Dataset.Scan hands over for q.
func slicedScan(t testing.TB, d *Dataset, q Query) []slicedRow {
	t.Helper()
	var got []slicedRow
	must(t, d.Scan(ctx, q, nil, func(b *Batch) error {
		for i := range b.Len() {
			got = append(got, readRow(t, b.Row(i)))
		}
		return nil
	}))
	return got
}

// slicedPlanScan returns the rows a plan's scan hands over.
func slicedPlanScan(t testing.TB, plan *Plan) []slicedRow {
	t.Helper()
	var got []slicedRow
	must(t, plan.Scan(ctx, nil, func(b *Batch) error {
		for i := range b.Len() {
			got = append(got, readRow(t, b.Row(i)))
		}
		return nil
	}))
	return got
}

// spanText describes a span in a failure.
func spanText(sp Span) string {
	return fmt.Sprintf("{prefix %q, start %q (exclusive %v), end %q}", sp.Prefix, sp.Start, sp.StartExclusive, sp.End)
}

// selectionsText describes selections in a failure.
func selectionsText(sels []Selection) string {
	var b strings.Builder
	for _, sel := range sels {
		b.WriteString(spanText(sel.Span))
	}
	return b.String()
}

// randomSpan returns a span whose ends are keys of the universe around the
// dataset's rows, now and then a prefix, a bound that no row has, or none.
func randomSpan(rng *rand.Rand, ds *slicedDataset) Span {
	key := func() []byte {
		rows := ds.files[rng.Intn(len(ds.files))]
		k := rows[rng.Intn(len(rows))].Key // a row of a file, selected or not
		if rng.Intn(5) == 0 {
			return append(bytes.Clone(k), '!')
		}
		return bytes.Clone(k)
	}
	var sp Span
	switch rng.Intn(6) {
	case 0:
		sp.Prefix = key()[:4]
		return sp
	case 1:
		sp.Start = key()
	case 2:
		sp.End = key()
	default:
		sp.Start, sp.End = key(), key()
		if bytes.Compare(sp.Start, sp.End) > 0 {
			sp.Start, sp.End = sp.End, sp.Start
		}
	}
	sp.StartExclusive = rng.Intn(4) == 0
	return sp
}

// checkSlicedReads compares every kind of read of d with ds.want.
func checkSlicedReads(t *testing.T, ds *slicedDataset, d *Dataset, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	want := ds.want
	total := int64(len(want))

	t.Run("scan", func(t *testing.T) {
		sameRows(t, "the whole dataset", slicedScan(t, d, Query{Columns: slicedColumns}), want)
		for range 30 {
			sp := randomSpan(rng, ds)
			lo, hi := within(want, sp)
			q := Query{Selection: Selection{Span: sp}, Columns: slicedColumns}
			sameRows(t, "span "+spanText(sp), slicedScan(t, d, q), want[lo:hi])
			if q.Limit = int64(1 + rng.Intn(40)); int64(hi-lo) > q.Limit {
				hi = lo + int(q.Limit)
			}
			sameRows(t, fmt.Sprintf("span %s limit %d", spanText(sp), q.Limit), slicedScan(t, d, q), want[lo:hi])
		}
	})

	t.Run("pages", func(t *testing.T) {
		// Rows page by page, each continuing after the last row of the one
		// before, and a scan resumed after every page.
		for _, limit := range []int64{1, 7, 64} {
			var got []slicedRow
			var cursor *Cursor
			for {
				rows, err := d.Rows(ctx, Query{Selection: Selection{Cursor: cursor}, Limit: limit, Columns: slicedColumns}, nil)
				must(t, err)
				for i := range rows {
					got = append(got, readRow(t, rows[i]))
				}
				if int64(len(rows)) < limit {
					break
				}
				cursor = rows[len(rows)-1].Cursor()
				at := len(got)
				resumed := slicedScan(t, d, Query{Selection: Selection{Cursor: cursor}, Limit: 5, Columns: slicedColumns})
				sameRows(t, fmt.Sprintf("a scan resumed at row %d", at), resumed, want[at:min(at+5, len(want))])
			}
			sameRows(t, fmt.Sprintf("pages of %d", limit), got, want)
		}
	})

	t.Run("get", func(t *testing.T) {
		selected := map[string]bool{}
		for i := 0; i < len(want); {
			j := i
			for j < len(want) && want[j].key == want[i].key {
				j++
			}
			selected[want[i].key] = true
			if rng.Intn(4) == 0 || i == 0 || j == len(want) {
				rows, err := d.Get(ctx, []byte(want[i].key), nil, slicedColumns...)
				must(t, err)
				got := make([]slicedRow, len(rows))
				for k := range rows {
					got[k] = readRow(t, rows[k])
				}
				sameRows(t, "the group of "+want[i].key, got, want[i:j])
			}
			i = j
		}
		// A key of a row that no entry selects is not in the dataset.
		for _, rows := range ds.files {
			for _, row := range rows {
				if !selected[string(row.Key)] {
					got, err := d.Get(ctx, row.Key, nil, slicedColumns...)
					if err != nil || len(got) != 0 {
						t.Fatalf("Get of the unselected key %q: %d rows, %v", row.Key, len(got), err)
					}
				}
			}
		}
	})

	list := func(t *testing.T) {
		for _, prefix := range []string{"", "d00/", "d03/s1/", "d05/", "t"} {
			checkSlicedList(t, d, want, prefix, 1+rng.Intn(9))
		}
	}
	t.Run("list", list)

	t.Run("plan", func(t *testing.T) {
		for range 25 {
			sels := make([]Selection, 1+rng.Intn(3))
			var wantRows []slicedRow
			covered := make([]bool, len(want))
			for i := range sels {
				sels[i].Span = randomSpan(rng, ds)
				lo, hi := within(want, sels[i].Span)
				for k := lo; k < hi; k++ {
					covered[k] = true
				}
			}
			for k, in := range covered {
				if in {
					wantRows = append(wantRows, want[k])
				}
			}
			plan, err := d.Plan(ctx, sels, slicedColumns, nil)
			must(t, err)
			if n, exact := plan.Count(); n != int64(len(wantRows)) || !exact {
				t.Fatalf("Count of %s is %d (exact %v), want %d", selectionsText(sels), n, exact, len(wantRows))
			}
			for i, sp := range plan.InputRowSpans() {
				lo, hi := within(want, sels[i].Span)
				start, known := sp.Start.Ordinal()
				end, known2 := sp.End.Ordinal()
				if !known || !known2 || end-start != int64(hi-lo) || hi > lo && start != int64(lo) {
					t.Fatalf("input rows of %s are [%d, %d), want [%d, %d)", spanText(sels[i].Span), start, end, lo, hi)
				}
			}
			sameRows(t, "the plan of "+selectionsText(sels), slicedPlanScan(t, plan), wantRows)
		}
	})

	t.Run("plan rows", func(t *testing.T) {
		whole := openWholeFiles(t, ds)
		for range 25 {
			lo := rng.Int63n(total + 1)
			hi := lo + rng.Int63n(total-lo+1)
			if rng.Intn(5) == 0 {
				lo, hi = 0, total
			}
			plan, err := d.PlanRows(ctx, []RowSpan{d.r.rowSpan(lo, hi)}, slicedColumns, nil)
			must(t, err)
			if n, exact := plan.Count(); n != hi-lo || !exact {
				t.Fatalf("Count of rows [%d, %d) is %d (exact %v)", lo, hi, n, exact)
			}
			sameRows(t, fmt.Sprintf("rows [%d, %d)", lo, hi), slicedPlanScan(t, plan), want[lo:hi])
			got, exact := plan.ProjectedBytes()
			if priced := ds.projectedBytes(t, whole, lo, hi); got != priced || !exact {
				t.Fatalf("ProjectedBytes of rows [%d, %d) is %d (exact %v), want %d", lo, hi, got, exact, priced)
			}

			// Shards hold the plan's rows, in order, and scan to them.
			shards, err := plan.Split(ctx, 1+rng.Intn(6), nil)
			must(t, err)
			var split []slicedRow
			counted := int64(0)
			for _, shard := range shards {
				n, _ := shard.Count()
				counted += n
				split = append(split, slicedPlanScan(t, shard)...)
			}
			if counted != hi-lo {
				t.Fatalf("the shards of rows [%d, %d) count %d rows", lo, hi, counted)
			}
			sameRows(t, fmt.Sprintf("the shards of rows [%d, %d)", lo, hi), split, want[lo:hi])

			var parallel []slicedRow
			var mu sync.Mutex
			must(t, plan.ScanParallel(ctx, 3, nil, func(b *Batch) error {
				mu.Lock()
				defer mu.Unlock()
				for i := range b.Len() {
					parallel = append(parallel, readRow(t, b.Row(i)))
				}
				return nil
			}))
			slices.SortFunc(parallel, func(a, b slicedRow) int { return int(a.size - b.size) }) // sizes ascend with the rows
			sameRows(t, fmt.Sprintf("a parallel scan of rows [%d, %d)", lo, hi), parallel, want[lo:hi])
		}
	})

	t.Run("fold", func(t *testing.T) {
		type totals struct{ rows, size int64 }
		fold := Fold[totals]{
			Columns: []string{"size"},
			Add: func(acc *totals, rows *ValueBatch) error {
				sizes := rows.Column(0)
				for i := range rows.Len() {
					acc.rows++
					acc.size += sizes.Int64(i)
				}
				return nil
			},
			Merge: func(into, from *totals) { into.rows, into.size = into.rows+from.rows, into.size+from.size },
		}
		for round := range 12 {
			var spans []RowSpan
			var wants []totals
			at := int64(0)
			for at < total && len(spans) < 6 {
				lo := at + rng.Int63n(min(total-at, 40)+1)
				hi := lo + rng.Int63n(min(total-lo, 90)+1)
				var w totals
				for _, row := range want[lo:hi] {
					w.rows++
					w.size += row.size
				}
				spans, wants, at = append(spans, d.r.rowSpan(lo, hi)), append(wants, w), hi
			}
			opt := FoldOptions{Workers: 1 + round%3, CheckKeys: round%2 == 0}
			if round >= 6 {
				opt.ValueBudgetBytes = 600 + rng.Int63n(3000) // admits some spans and refuses others
			}
			out, err := FoldRows(ctx, d, spans, fold, opt, nil)
			must(t, err)
			for i, res := range out {
				switch {
				case res.Status == FoldExact && res.Value != wants[i]:
					t.Fatalf("fold of span %d (%+v) is %+v, want %+v", i, opt, res.Value, wants[i])
				case res.Status != FoldExact && (opt.ValueBudgetBytes == 0 || res.Status != FoldBudgetExceeded):
					t.Fatalf("fold of span %d (%+v) has status %s", i, opt, res.Status)
				}
			}
		}
	})

	t.Run("verify", func(t *testing.T) { must(t, d.Verify(ctx, nil)) })

	t.Run("list index", func(t *testing.T) {
		stats, err := d.BuildListIndex(ctx, ListIndexOptions{Workers: 2})
		must(t, err)
		if stats.GroupsFailed != 0 || stats.PartsFailed != 0 {
			t.Fatalf("the list index failed groups: %+v", stats)
		}
		list(t)
		sameRows(t, "the whole dataset, after the list index", slicedScan(t, d, Query{Columns: slicedColumns}), want)
	})
}

// checkSlicedList lists prefix with delimiter '/' page by page and
// compares the entries, and the row positions they give, with the listing
// of want: a common prefix for the rows whose key has a delimiter after
// prefix, a row entry for each other row.
func checkSlicedList(t *testing.T, d *Dataset, want []slicedRow, prefix string, limit int) {
	t.Helper()
	type entry struct {
		bytes      string
		row        bool
		off        int64
		start, end int64
		exact      bool // the prefix's first row has the prefix as its key
	}
	var model []entry
	for i, row := range want {
		rest, ok := strings.CutPrefix(row.key, prefix)
		if !ok {
			continue
		}
		if cut := strings.IndexByte(rest, '/'); cut >= 0 {
			p := prefix + rest[:cut+1]
			if n := len(model); n > 0 && !model[n-1].row && model[n-1].bytes == p {
				model[n-1].end = int64(i + 1)
				continue
			}
			model = append(model, entry{bytes: p, start: int64(i), end: int64(i + 1), exact: row.key == p})
			continue
		}
		model = append(model, entry{bytes: row.key, row: true, off: row.off, start: int64(i), end: int64(i + 1)})
	}

	var cursor *Cursor
	at := 0
	for {
		entries, err := d.List(ctx, ListQuery{Prefix: []byte(prefix), Delimiter: '/', Cursor: cursor, Limit: limit, Columns: slicedColumns}, nil)
		must(t, err)
		for _, e := range entries {
			if at == len(model) {
				t.Fatalf("list %q: an entry %q past the %d expected", prefix, e.Bytes(), len(model))
			}
			m := model[at]
			if string(e.Bytes()) != m.bytes || (e.Row != nil) != m.row {
				t.Fatalf("list %q: entry %d is %q (row %v), want %q (row %v)", prefix, at, e.Bytes(), e.Row != nil, m.bytes, m.row)
			}
			if e.Row != nil {
				if got := readRow(t, *e.Row); got != want[m.start] {
					t.Fatalf("list %q: entry %d is %+v, want %+v", prefix, at, got, want[m.start])
				}
			}
			if (e.Exact != nil) != m.exact {
				t.Fatalf("list %q: entry %q has an exact row: %v, want %v", prefix, m.bytes, e.Exact != nil, m.exact)
			}
			if e.Exact != nil {
				if got := readRow(t, *e.Exact); got != want[m.start] {
					t.Fatalf("list %q: the exact row of %q is %+v, want %+v", prefix, m.bytes, got, want[m.start])
				}
			}
			if start, known := e.Rows.Start.Ordinal(); known && start != m.start {
				t.Fatalf("list %q: entry %q starts at row %d, want %d", prefix, m.bytes, start, m.start)
			}
			if end, known := e.Rows.End.Ordinal(); known && end != m.end {
				t.Fatalf("list %q: entry %q ends at row %d, want %d", prefix, m.bytes, end, m.end)
			}
			at++
		}
		if len(entries) < limit {
			break
		}
		cursor = entries[len(entries)-1].Cursor()
	}
	if at != len(model) {
		t.Fatalf("list %q: %d entries, want %d", prefix, at, len(model))
	}
}

// openWholeFiles opens each file of ds alone, as a dataset of one part
// that is not sliced, with the row count and bounds of the file's rows:
// what the reader prices for rows of a whole file.
func openWholeFiles(t *testing.T, ds *slicedDataset) []*Dataset {
	t.Helper()
	whole := make([]*Dataset, len(ds.files))
	for f, rows := range ds.files {
		name := fmt.Sprintf("manifests/whole-%d.json", f)
		ds.writeManifest(t, name, []slicedEntry{{file: f, rows: int64(len(rows)), whole: true}})
		whole[f] = open(t, ds.dir, OpenOptions{ManifestPath: name})
	}
	return whole
}

// projectedBytes returns the projected bytes of the dataset's rows
// [lo, hi): for each entry, those of its rows among them, priced as rows
// of its file opened alone. An extent that two entries' rows share is
// counted for each, as a scan reads it for each.
func (ds *slicedDataset) projectedBytes(t *testing.T, whole []*Dataset, lo, hi int64) int64 {
	t.Helper()
	i := sort.Search(len(ds.entries), func(i int) bool { return ds.entries[i].start+ds.entries[i].rows > lo })
	total := int64(0)
	for ; i < len(ds.entries) && ds.entries[i].start < hi; i++ {
		e := ds.entries[i]
		from, to := max(lo, e.start)-e.start+e.first, min(hi, e.start+e.rows)-e.start+e.first
		d := whole[e.file]
		plan, err := d.PlanRows(ctx, []RowSpan{d.r.rowSpan(from, to)}, slicedColumns, nil)
		must(t, err)
		n, exact := plan.ProjectedBytes()
		if !exact {
			t.Fatalf("file %d rows [%d, %d) are not priced exactly", e.file, from, to)
		}
		total += n
	}
	return total
}

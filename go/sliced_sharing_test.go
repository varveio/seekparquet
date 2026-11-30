// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"math/rand"
	"runtime"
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
			d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: ds.manifest})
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

			// Each file's footer was read once, as the Source saw it.
			if got := store.footerReads(); fmt.Sprint(got) != fmt.Sprint(wantOpens) {
				t.Fatalf("footers read %v, want each once: %v", got, wantOpens)
			}
			if got := store.partOpens(); fmt.Sprint(got) != fmt.Sprint(wantOpens) {
				t.Fatalf("part files opened %v, want each once: %v", got, wantOpens)
			}
			if len(d.r.files) != 2 || st.PartsOpened != 0 {
				t.Fatalf("%d files for %d entries, %d parts opened by a scan after the first touches", len(d.r.files), len(d.r.parts), st.PartsOpened)
			}
			// Every entry holds the one file state of its manifest path.
			owner := map[string]*dataFile{}
			for _, f := range d.r.files {
				if owner[f.name] != nil {
					t.Fatalf("two file states for %s", f.name)
				}
				owner[f.name] = f
			}
			file := d.r.files[0]
			groups := 0
			for i, info := range d.Metadata().Parts {
				if p := d.r.parts[i]; p.dataFile != owner[info.File.Path] {
					t.Fatalf("entry %d of %s does not hold its path's file state", i, info.File.Path)
				}
				groups += len(d.r.parts[i].groups)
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
				sliced, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, ranged), OpenOptions{ManifestPath: ds.manifest})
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

// TestUnslicedFileKeepsNoCutData: a part that is not sliced takes its row
// groups whole in the one pass of its check, and its file keeps none of
// what a sliced file keeps to find its parts' rows.
func TestUnslicedFileKeepsNoCutData(t *testing.T) {
	keys := fixtureKeys(900)
	d := open(t, write(t, parts(testutil.Part{GroupRows: 100, PageBytes: 400}, split(keys, 3)...)), OpenOptions{})
	must(t, d.r.checkParts(ctx, new(ReadStats)))
	for _, f := range d.r.files {
		if f.starts != nil || f.physicals != nil {
			t.Fatalf("the unsliced file %s keeps %d row group starts and %d row group numbers", f.name, len(f.starts), len(f.physicals))
		}
		at := f.entries[0].start
		for i, grp := range f.entries[0].groups {
			if rows := f.footer.Metadata().RowGroups[grp.physical].NumRows; grp.physical != i || grp.lo != 0 || grp.hi != rows || grp.start != at {
				t.Fatalf("row group %d of %s is %+v", i, f.name, grp)
			}
			at += grp.rows()
		}
		if at != f.entries[0].start+f.entries[0].rows || len(f.entries[0].groups) != 3 {
			t.Fatalf("%s has %d row groups ending at row %d", f.name, len(f.entries[0].groups), at)
		}
	}
}

// TestSlicedPageLogBounded: the record a request keeps of the key pages it
// decoded, to order them, grows with the pages and not with the entries
// that name them: a scan of one key page cut into one-row entries keeps
// no record at all, however many entries there are, and a scan of entries
// that each span two key pages keeps at most two records a page.
func TestSlicedPageLogBounded(t *testing.T) {
	scanLog := func(ds *slicedDataset) (rows, records int) {
		d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
		s := d.r.newScan(ctx, nil, new(ReadStats))
		must(t, s.start(nil, false, nil))
		for s.key != nil {
			rows++
			must(t, s.next())
		}
		return rows, len(s.log.spans)
	}
	g := slicedGroups(rand.New(rand.NewSource(41)), 480, true, 0)

	// One key page: the same rows as 30 entries and as 480.
	onePage := func(int) testutil.Part { return testutil.Part{PageBytes: 1 << 20} }
	for _, each := range []int{16, 1} {
		var segments []slicedSegment
		for lo := 0; lo < len(g); lo += each {
			segments = append(segments, slicedSegment{groups: g[lo : lo+each], file: 0, selected: true})
		}
		ds := buildSlicedWith(t, true, segments, onePage)
		if rows, records := scanLog(ds); rows != len(g) || records != 0 {
			t.Fatalf("%d entries of one key page: %d rows scanned, %d page records kept, want %d and none", len(ds.entries), rows, records, len(g))
		}
	}

	// Many key pages, in entries of three rows: most lie in one page, and
	// no page is recorded more than twice.
	var segments []slicedSegment
	for lo := 0; lo < len(g); lo += 3 {
		segments = append(segments, slicedSegment{groups: g[lo : lo+3], file: 0, selected: true})
	}
	ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 256} })
	d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
	must(t, d.Verify(ctx, nil))
	pages := 0
	for i := range d.r.files[0].index {
		pages += len(d.r.files[0].index[i].Load().pages)
	}
	if rows, records := scanLog(ds); rows != len(g) || records == 0 || records > 2*pages || pages >= len(ds.entries) {
		t.Fatalf("%d entries of %d key pages: %d rows scanned, %d page records kept", len(ds.entries), pages, rows, records)
	}
}

// TestSlicedPageEndsKeepNothing: checking the ends of a shared file's
// entries on a decoded key page allocates nothing and keeps nothing,
// whichever row group the page is in and however many key pages it has:
// what a dataset retains of a file does not grow with the pages its reads
// decode.
func TestSlicedPageEndsKeepNothing(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(51)), 600, true, 0)
	// One file of many row groups, each of many one-key pages, with two
	// one-row entries: its first row and its last.
	ds := buildSlicedWith(t, true, []slicedSegment{
		{groups: g[:1], file: 0, selected: true}, {groups: g[1:599], file: 0}, {groups: g[599:], file: 0, selected: true},
	}, func(int) testutil.Part { return testutil.Part{PageBytes: 1, GroupRows: 30} })
	d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
	must(t, d.Verify(ctx, nil))
	f := d.r.files[0]
	if len(f.entries) != 2 || len(f.physicals) != 20 {
		t.Fatalf("the fixture has %d entries of %d row groups", len(f.entries), len(f.physicals))
	}

	// A page of each row group in turn, none decoded before: the first
	// page of the file holds an entry's end, the others none.
	key := func(int) []byte { return g[0][0].Key }
	group := 0
	allocs := testing.AllocsPerRun(len(f.physicals)-1, func() {
		if err := f.checkPageEnds(f.physicals[group], 0, 0, 1, key); err != nil {
			t.Error(err)
		}
		group++
	})
	if allocs != 0 {
		t.Fatalf("checking a decoded page of a row group allocates %v times", allocs)
	}
}

// TestSlicedProbesUseCheckedIndex: the key pages Verify fetches ahead for
// an entry of a checked file that other entries share are located by the
// row group's checked key page index, not by decoding the row group's
// OffsetIndex again for each entry: the bytes fetchProbes allocates do not
// grow with the row group's pages.
func TestSlicedProbesUseCheckedIndex(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(61)), 2000, true, 0)
	// One row group of one-key pages, cut into one-row entries.
	var segments []slicedSegment
	for i := range g {
		segments = append(segments, slicedSegment{groups: g[i : i+1], file: 0, selected: true})
	}
	ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 1, GroupRows: len(g)} })
	d, err := OpenDataset(ctx, loadSliceStore(t, ds.dir, true), OpenOptions{ManifestPath: ds.manifest})
	must(t, err)
	defer d.Close()
	must(t, d.Verify(ctx, nil))
	p := d.r.parts[len(d.r.parts)/2]
	index := p.index[p.groups[0].physical].Load()
	if len(p.physicals) != 1 || index == nil || len(index.pages) < len(g)/2 {
		t.Fatalf("the fixture has %d row groups, index %v", len(p.physicals), index != nil)
	}

	// As if Verify had not yet decoded the entry's pages.
	p.flags.Store(0)
	p.groups[0].first.Store(nil)
	var memo pageMemo
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = d.r.fetchProbes(ctx, p, p.file, p.size, p.footer, p.groups, p.retainedBytes, false, probeVerify, &memo, new(ReadStats))
	runtime.ReadMemStats(&after)
	must(t, err)
	if memo.get(p.dataFile, index.pages[index.pageAt(p.firstRow)].offset, index.pages[index.pageAt(p.firstRow)].size) == nil {
		t.Fatal("the entry's key page was not fetched")
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > uint64(len(index.pages))*8 {
		t.Fatalf("fetching the probes of one entry allocated %d bytes for a row group of %d pages", n, len(index.pages))
	}
}

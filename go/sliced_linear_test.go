// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// The tests of this file count the work a read does over many entries that
// name rows of one physical page or row group, at two sizes: the work must
// grow with the entries, not with their square.

// onePageEntries builds files of one row group and one key page each, cut
// into n one-row entries that alternate between the files in key order.
func onePageEntries(t *testing.T, n, files int) *slicedDataset {
	t.Helper()
	g := slicedGroups(rand.New(rand.NewSource(61)), n, true, 0)
	segments := make([]slicedSegment, n)
	for i := range segments {
		segments[i] = slicedSegment{groups: g[i : i+1], file: i % files, selected: true}
	}
	return buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 1 << 20} })
}

// TestSlicedScanDecodesPageOnce: the parts that select rows of one key
// page share its decoding and its checks within a request. A scan, a page
// of rows and Verify over n one-row entries of one key page, or of the
// pages of two, three or five files in rotation, decode each page once, and
// so visit a number of keys in proportion to n, not to its square.
func TestSlicedScanDecodesPageOnce(t *testing.T) {
	type counts struct{ pages, keys int64 }
	reads := map[string]func(t *testing.T, d *Dataset, n int) counts{
		"scan": func(t *testing.T, d *Dataset, n int) counts {
			var st ReadStats
			rows := 0
			must(t, d.Scan(ctx, Query{}, &st, func(b *Batch) error {
				rows += b.Len()
				return nil
			}))
			if rows != n {
				t.Fatalf("the scan returned %d rows, want %d", rows, n)
			}
			return counts{st.KeyPagesDecoded, st.KeysDecoded}
		},
		"rows": func(t *testing.T, d *Dataset, n int) counts {
			var st ReadStats
			rows, err := d.Rows(ctx, Query{Limit: int64(n)}, &st)
			must(t, err)
			if len(rows) != n {
				t.Fatalf("%d rows, want %d", len(rows), n)
			}
			return counts{st.KeyPagesDecoded, st.KeysDecoded}
		},
		"verify": func(t *testing.T, d *Dataset, n int) counts {
			var st ReadStats
			must(t, d.Verify(ctx, &st))
			return counts{st.KeyPagesDecoded, st.KeysDecoded}
		},
	}
	for _, files := range []int{1, 2, 3, 5} {
		small, large := onePageEntries(t, 200, files), onePageEntries(t, 400, files)
		for name, read := range reads {
			t.Run(fmt.Sprintf("files=%d/%s", files, name), func(t *testing.T) {
				a := read(t, open(t, small.dir, OpenOptions{ManifestPath: small.manifest}), 200)
				b := read(t, open(t, large.dir, OpenOptions{ManifestPath: large.manifest}), 400)
				t.Logf("200 entries: %+v; 400 entries: %+v", a, b)
				// Each key page is decoded a few times at most, whatever
				// the number of entries, and its keys visited as often.
				if most := int64(2 * files); a.pages > most || b.pages > most {
					t.Fatalf("key pages decoded %d times for 200 entries and %d for 400, want at most %d", a.pages, b.pages, most)
				}
				if b.keys > 3*a.keys || b.keys > 4*400 {
					t.Fatalf("keys decoded: %d for 200 entries, %d for 400", a.keys, b.keys)
				}
			})
		}
	}
}

// TestSlicedFoldAdmissionPricesEachPartOnce: a fold with a value budget
// admits a span part by part, pricing the rows it has reached. Each step
// prices the part it reaches, not every part before it again: one span
// over n entries prices n row groups, not n*n/2.
func TestSlicedFoldAdmissionPricesEachPartOnce(t *testing.T) {
	priced := func(n int) (count, sum int64) {
		ds := onePageEntries(t, n, 1)
		d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
		must(t, d.Verify(ctx, nil))
		testPriced = func() { count++ }
		defer func() { testPriced = nil }()
		total := Fold[int64]{
			Columns: []string{"size"},
			Add: func(acc *int64, rows *ValueBatch) error {
				for i := range rows.Len() {
					*acc += rows.Column(0).Int64(i)
				}
				return nil
			},
			Merge: func(into, from *int64) { *into += *from },
		}
		out, err := FoldRows(ctx, d, []RowSpan{d.r.rowSpan(0, int64(n))}, total, FoldOptions{ValueBudgetBytes: 1 << 40}, nil)
		must(t, err)
		if len(out) != 1 || out[0].Status != FoldExact {
			t.Fatalf("the fold over %d entries is %+v", n, out)
		}
		return count, out[0].Value
	}
	a, sumA := priced(100)
	b, sumB := priced(200)
	t.Logf("row groups priced: %d for 100 entries, %d for 200", a, b)
	// The rows' sizes are 0 to n-1 (slicedGroups).
	if sumA != 99*100/2 || sumB != 199*200/2 {
		t.Fatalf("the folds sum %d and %d", sumA, sumB)
	}
	if a > 2*100 || b > 2*200 {
		t.Fatalf("row groups priced: %d for 100 entries, %d for 200, want at most two an entry", a, b)
	}
}

// TestSlicedProjectionWalksChunkOnce: the parts that select rows of one
// row group one after the other read its projected chunks on from where
// the part before left them. A column without an OffsetIndex (COL-4),
// whose pages are found by walking their headers from the chunk's start,
// is walked once for n one-row entries, a page each, not once an entry,
// also when the entries of three or five files follow each other in
// rotation: a scan, a page of rows and a fold read a number of headers in
// proportion to n.
func TestSlicedProjectionWalksChunkOnce(t *testing.T) {
	build := func(n, files int) *slicedDataset {
		g := slicedGroups(rand.New(rand.NewSource(71)), n, true, 0)
		segments := make([]slicedSegment, n)
		for i := range segments {
			segments[i] = slicedSegment{groups: g[i : i+1], file: i % files, selected: true}
		}
		ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 1} })
		// The size column loses its page indexes; the manifest is written
		// again for the files' new sizes.
		for f := range files {
			must(t, testutil.RewriteFooter(partFile(ds.dir, f), func(m *format.FileMetaData) error {
				for i := range m.RowGroups {
					for j := range m.RowGroups[i].Columns {
						if c := &m.RowGroups[i].Columns[j]; c.MetaData.PathInSchema[0] == "size" {
							c.ColumnIndexOffset, c.ColumnIndexLength, c.OffsetIndexOffset, c.OffsetIndexLength = 0, 0, 0, 0
						}
					}
				}
				return nil
			}))
		}
		ds.writeManifest(t, ds.manifest, ds.entries)
		return ds
	}
	columns := []string{"size"}
	reads := map[string]func(t *testing.T, d *Dataset, n int) int64{
		"scan": func(t *testing.T, d *Dataset, n int) int64 {
			var st ReadStats
			sum := int64(0)
			must(t, d.Scan(ctx, Query{Columns: columns}, &st, func(b *Batch) error {
				for i := range b.Len() {
					sum += b.Column(0).Int64(i)
				}
				return nil
			}))
			if sum != int64(n*(n-1)/2) {
				t.Fatalf("the scan sums %d", sum)
			}
			return st.ValuePagesDecoded + st.SourceReads
		},
		"rows": func(t *testing.T, d *Dataset, n int) int64 {
			var st ReadStats
			rows, err := d.Rows(ctx, Query{Limit: int64(n), Columns: columns}, &st)
			must(t, err)
			sum := int64(0)
			for i := range rows {
				sum += rows[i].Values[0].Int64()
			}
			if len(rows) != n || sum != int64(n*(n-1)/2) {
				t.Fatalf("%d rows summing %d", len(rows), sum)
			}
			return st.ValuePagesDecoded + st.SourceReads
		},
		"fold": func(t *testing.T, d *Dataset, n int) int64 {
			must(t, d.Verify(ctx, nil))
			total := Fold[int64]{
				Columns: columns,
				Add: func(acc *int64, rows *ValueBatch) error {
					for i := range rows.Len() {
						*acc += rows.Column(0).Int64(i)
					}
					return nil
				},
				Merge: func(into, from *int64) { *into += *from },
			}
			var st ReadStats
			out, err := FoldRows(ctx, d, []RowSpan{d.r.rowSpan(0, int64(n))}, total, FoldOptions{}, &st)
			must(t, err)
			if len(out) != 1 || out[0].Status != FoldExact || out[0].Value != int64(n*(n-1)/2) {
				t.Fatalf("the fold is %+v", out)
			}
			return st.ValuePagesDecoded + st.SourceReads
		},
	}
	for _, files := range []int{1, 3, 5} {
		small, large := build(100, files), build(200, files)
		for name, read := range reads {
			t.Run(fmt.Sprintf("files=%d/%s", files, name), func(t *testing.T) {
				a := read(t, open(t, small.dir, OpenOptions{ManifestPath: small.manifest}), 100)
				b := read(t, open(t, large.dir, OpenOptions{ManifestPath: large.manifest}), 200)
				t.Logf("value pages decoded and source reads: %d for 100 entries, %d for 200", a, b)
				if b > 3*a || b > 20*200 {
					t.Fatalf("value pages decoded and source reads: %d for 100 entries, %d for 200", a, b)
				}
			})
		}
	}
}

// TestSlicedListIndexBuildSharesRowGroup: a build of the list index loads
// the key page index of a row group once for the parts that select rows of
// it, and decodes a key page once for the parts on it, also when the parts
// of three or five files follow each other in rotation. With n entries of
// a key page each, it reads each row group's two page indexes once, not
// once an entry; with n one-row entries of one key page a file, it decodes
// each page once.
func TestSlicedListIndexBuildSharesRowGroup(t *testing.T) {
	// One entry a key page: the source reads of a build.
	reads := func(n, files int) int64 {
		g := slicedGroups(rand.New(rand.NewSource(81)), n, true, 0)
		segments := make([]slicedSegment, n)
		for i := range segments {
			segments[i] = slicedSegment{groups: g[i : i+1], file: i % files, selected: true}
		}
		ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 1} })
		store := loadSliceStore(t, ds.dir, false)
		d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: ds.manifest, Read: ReadPolicy{DisableSpeculation: true}})
		must(t, err)
		defer d.Close()
		stats, err := d.BuildListIndex(ctx, ListIndexOptions{})
		must(t, err)
		if stats.Pages != int64(n) || stats.GroupsFailed != 0 {
			t.Fatalf("the build of %d entries: %+v", n, stats)
		}
		return store.reads.Load()
	}
	for _, files := range []int{1, 3, 5} {
		a, b := reads(100, files), reads(200, files)
		t.Logf("%d files: source reads of a build: %d for 100 entries of a key page each, %d for 200", files, a, b)
		// A read a key page, and a fixed number a file for its footer
		// and its indexes.
		if a > int64(100+20*files) || b > int64(200+20*files) {
			t.Fatalf("%d files: source reads of a build: %d for 100 entries, %d for 200, want about one an entry", files, a, b)
		}

		// One key page a file for every entry: the pages a build decodes.
		for _, n := range []int{100, 200} {
			ds := onePageEntries(t, n, files)
			d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
			stats, err := d.BuildListIndex(ctx, ListIndexOptions{})
			must(t, err)
			t.Logf("%d one-row entries of the key pages of %d files: %d key pages decoded by the build", n, files, stats.Pages)
			if stats.Pages > int64(2*files) || stats.GroupsFailed != 0 {
				t.Fatalf("the build of %d one-row entries of %d key pages decoded %d pages: %+v", n, files, stats.Pages, stats)
			}
		}
	}
}

// TestPlanEndAtRowGroupFirstKey: with unique keys, a selection end equal to
// a row group's first key is placed without decoding a key page once reads
// decoded the first keys the routing to that row group compares: after
// Verify, which decodes them all, and after an earlier plan of the same
// ends. The end is searched for among the first keys, not looked for in
// every row group.
func TestPlanEndAtRowGroupFirstKey(t *testing.T) {
	keys := make([]string, 400)
	for i := range keys {
		keys[i] = fmt.Sprintf("key/%05d", i)
	}
	dir := write(t, parts(testutil.Part{GroupRows: 10, PageBytes: 64}, keys))
	var sels []Selection
	for g := 1; g+3 < 40; g += 4 {
		sels = append(sels, Selection{Span: Span{Start: []byte(keys[10*g]), End: []byte(keys[10*(g+3)])}})
	}
	plan := func(d *Dataset) (int64, int64) {
		var st ReadStats
		plan, err := d.Plan(ctx, sels, nil, &st)
		must(t, err)
		n, exact := plan.Count()
		if !exact {
			t.Fatal("the plan's count is not exact")
		}
		return n, st.KeyPagesDecoded
	}
	want := int64(30 * len(sels))

	d := verified(t, dir, OpenOptions{})
	if n, decoded := plan(d); n != want || decoded != 0 {
		t.Fatalf("after Verify the plan counts %d rows with %d key pages decoded, want %d and none", n, decoded, want)
	}
	d = open(t, dir, OpenOptions{})
	n, cold := plan(d)
	if n != want || cold == 0 {
		t.Fatalf("the first plan counts %d rows with %d key pages decoded, want %d and some", n, cold, want)
	}
	if n, decoded := plan(d); n != want || decoded != 0 {
		t.Fatalf("the same plan again counts %d rows with %d key pages decoded, want %d and none", n, decoded, want)
	}
}

// TestUnslicedScanHoldsNoPages: what a request holds for the parts of a
// shared file is made only when it reads one. A scan of files of one part
// each decodes into its one key scratch, as it always did, and holds no
// key page and no scratch besides.
func TestUnslicedScanHoldsNoPages(t *testing.T) {
	keys := fixtureKeys(900)
	d := open(t, write(t, parts(testutil.Part{GroupRows: 100, PageBytes: 400}, split(keys, 3)...)), OpenOptions{})
	var scans []*scan
	rows := 0
	must(t, d.r.rangeBatches(ctx, Query{Columns: []string{"size"}}, nil, keyReuse{retire: func(s *scan) {
		if len(scans) == 0 || scans[len(scans)-1] != s {
			scans = append(scans, s)
		}
	}}, func(b *Batch) error {
		rows += b.Len()
		return nil
	}))
	if rows != len(keys) || len(scans) != 1 {
		t.Fatalf("%d rows from %d scans", rows, len(scans))
	}
	if s := scans[0]; s.log.held != nil {
		t.Fatal("a scan of unsliced parts holds key pages")
	}
}

// TestSlicedHeldPagesStayWithinAllowance: the key pages a request holds
// for later parts stay within requestMemoBytes. Five files of one key page
// of about a megabyte of keys each, their entries in rotation, do not all
// fit: the pages that do are decoded once, the others once for each entry
// that selects rows of them, and the scan returns the same rows.
func TestSlicedHeldPagesStayWithinAllowance(t *testing.T) {
	const files, perFile, entries = 5, 1000, 4
	var segments []slicedSegment
	id := int64(0)
	for range entries {
		for f := range files {
			var groups [][]testutil.Row
			for range perFile / entries {
				size := id
				key := fmt.Sprintf("k%06d/", id) + strings.Repeat("x", 1100)
				groups = append(groups, []testutil.Row{{Key: []byte(key), Size: &size}})
				id++
			}
			segments = append(segments, slicedSegment{groups: groups, file: f, selected: true})
		}
	}
	ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 1 << 24} })
	d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})

	var st ReadStats
	s := d.r.newScan(ctx, nil, &st)
	must(t, s.start(nil, false, nil))
	rows, most := 0, int64(0)
	for s.key != nil {
		if string(s.key) != ds.want[rows].key {
			t.Fatalf("row %d has key %.20q, want %.20q", rows, s.key, ds.want[rows].key)
		}
		rows++
		if s.log.held != nil {
			most = max(most, s.log.held.bytes)
		}
		must(t, s.next())
	}
	if rows != len(ds.want) {
		t.Fatalf("%d rows scanned, want %d", rows, len(ds.want))
	}
	t.Logf("%d key pages decoded for %d entries of %d files; at most %d bytes of pages held", st.KeyPagesDecoded, len(ds.entries), files, most)
	if most == 0 || most > requestMemoBytes {
		t.Fatalf("the scan held %d bytes of key pages, want some and at most %d", most, requestMemoBytes)
	}
	// Every page is decoded at least once, a page that was not held once
	// for each of its entries, and not every page fits.
	if st.KeyPagesDecoded <= files || st.KeyPagesDecoded >= int64(len(ds.entries)) {
		t.Fatalf("%d key pages decoded for %d entries of %d files", st.KeyPagesDecoded, len(ds.entries), files)
	}
}

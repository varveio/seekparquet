// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"math/rand"
	"testing"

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
// of rows and Verify over n one-row entries of one key page, or of the two
// pages of two files in turn, decode each page once or a fixed number of
// times, and so visit a number of keys in proportion to n, not to its
// square.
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
	for _, files := range []int{1, 2} {
		small, large := onePageEntries(t, 200, files), onePageEntries(t, 400, files)
		for name, read := range reads {
			t.Run(fmt.Sprintf("files=%d/%s", files, name), func(t *testing.T) {
				a := read(t, open(t, small.dir, OpenOptions{ManifestPath: small.manifest}), 200)
				b := read(t, open(t, large.dir, OpenOptions{ManifestPath: large.manifest}), 400)
				t.Logf("200 entries: %+v; 400 entries: %+v", a, b)
				// Each key page is decoded a few times at most, whatever
				// the number of entries, and its keys visited as often.
				if most := int64(4 * files); a.pages > most || b.pages > most {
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

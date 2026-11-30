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

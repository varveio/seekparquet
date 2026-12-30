// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// padFooter grows the footer of the Parquet file at path, with a key-value
// entry no reader looks at, until the file is size bytes.
func padFooter(t *testing.T, path string, size int64) {
	t.Helper()
	raw, err := os.ReadFile(path)
	must(t, err)
	for key := 1; key <= 4; key++ {
		for n := 0; n <= int(size); n++ {
			must(t, os.WriteFile(path, raw, 0o644))
			must(t, testutil.RewriteFooter(path, func(m *format.FileMetaData) error {
				m.KeyValueMetadata = append(m.KeyValueMetadata, format.KeyValue{Key: strings.Repeat("p", key), Value: strings.Repeat("x", n)})
				return nil
			}))
			info, err := os.Stat(path)
			must(t, err)
			if info.Size() == size {
				return
			}
			if info.Size() > size {
				break
			}
		}
	}
	t.Fatalf("no padding makes %s %d bytes", path, size)
}

// TestVerifySharesItsHandle: a Source's immutability holds per handle, so
// two handles of one path may hold versions that lay the same rows, in the
// same bytes and bounds, out in different row groups. A read that comes to
// a part while Verify fetches it waits for that fetch and opens no handle
// of its own, whose version would have two row groups where Verify's has
// one, with unsliced and with sliced entries.
func TestVerifySharesItsHandle(t *testing.T) {
	keys := fixtureKeys(600)
	for _, sliced := range []bool{false, true} {
		t.Run(fmt.Sprintf("sliced=%v", sliced), func(t *testing.T) {
			one := write(t, parts(testutil.Part{PageBytes: 400}, keys))
			two := write(t, parts(testutil.Part{GroupRows: 300, PageBytes: 400}, keys))
			a, err := os.Stat(partFile(one, 0))
			must(t, err)
			b, err := os.Stat(partFile(two, 0))
			must(t, err)
			size := max(a.Size(), b.Size()) + 64
			padFooter(t, partFile(one, 0), size)
			padFooter(t, partFile(two, 0), size)
			must(t, testutil.SyncSizes(one))
			if sliced {
				must(t, testutil.EditManifest(one, func(m map[string]any) {
					m["draft_revision"] = 2
					part := testutil.ManifestPart(m, 0)
					part["first_row"], part["file_rows"] = 0, len(keys)
				}))
			}
			other := dirOf(t, two)

			src := newVersionSource(t, one)
			src.open = func(name string, nth int) (Source, string) {
				if nth == 1 { // a second open
					return other, name
				}
				return nil, ""
			}
			reading, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			src.read = func(_ string, nth int, _ []byte, _ int64) {
				if nth == 0 { // Verify's handle: held before its first read, of its end
					once.Do(func() { close(reading) })
					<-release
				}
			}
			d := openWith(t, ctx, src, OpenOptions{}, false)
			verified := make(chan error, 1)
			go func() { verified <- d.Verify(ctx, nil) }()
			select {
			case <-reading:
			case err := <-verified:
				t.Fatalf("Verify returned before it read its handle: %v", err)
			}
			read := make(chan error, 1)
			go func() {
				_, err := d.Columns(ctx, 0, nil)
				read <- err
			}()
			awaitHolders(d, 0, 2)
			close(release)
			must(t, <-read)
			must(t, <-verified)
			if n := len(d.r.parts[0].groups); n != 1 || src.opened.Load() != 1 {
				t.Fatalf("%d row groups published of %d handles, want the 1 of 1", n, src.opened.Load())
			}
			rows, err := d.Rows(ctx, Query{Limit: int64(len(keys)) + 1}, nil)
			must(t, err)
			if got := keysOf(rows); fmt.Sprint(got) != fmt.Sprint(keys) {
				t.Fatalf("%d rows after Verify, want the %d of the part", len(got), len(keys))
			}
		})
	}
}

// TestListIndexBuildWorkersShareIndex: a cold build of the list index with
// two workers over two entries of one file, the second in two row groups.
// The first entry's build leaves the first row group's key page index for
// the second entry; its two workers then take that index and load the
// second row group's at the same time. Each worker gets the index of its
// own row group, and the build's shared state is read and written under
// its lock (run under the race detector).
func TestListIndexBuildWorkersShareIndex(t *testing.T) {
	rows := testutil.Rows("d/a", "d/b", "e/c")
	groups := [][]testutil.Row{{rows[0]}, {rows[1]}, {rows[2]}}
	for round := range 20 {
		ds := buildSlicedWith(t, true, []slicedSegment{
			{groups: groups[:1], file: 0, selected: true}, {groups: groups[1:], file: 0, selected: true},
		}, func(int) testutil.Part { return testutil.Part{Groups: []int{2, 1}} })
		d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
		stats, err := d.BuildListIndex(ctx, ListIndexOptions{Workers: 2})
		must(t, err)
		if stats.GroupsFailed != 0 || stats.PartsFailed != 0 || stats.Pages != 3 {
			t.Fatalf("round %d: the build is %+v", round, stats)
		}
		checkSlicedList(t, d, ds.want, "", 2)
		must(t, d.Close())
	}
}

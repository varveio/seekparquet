// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// This file builds datasets of sliced entries for tests (draft revision 2):
// part files written by the test writer from known sorted rows, and
// manifests, made here, whose entries select row ranges of them. What a
// dataset holds is known from the rows alone: no expectation comes from
// the reader.

// slicedRow is one row as a test expects it and as a read returns it: its
// key, its offset in its group of equal keys, and its values.
type slicedRow struct {
	key  string
	off  int64
	size int64
	name string // "<null>" for a null name
}

// slicedEntry is one manifest entry of a slicedDataset: rows first to
// first+rows of file, whose first selected row is the dataset's row start.
type slicedEntry struct {
	file        int
	first, rows int64
	start       int64
	whole       bool // written without first_row and file_rows
}

// slicedDataset is a directory of part files and one manifest of sliced
// entries over them, with the rows the manifest selects, in order.
type slicedDataset struct {
	dir      string
	manifest string // under dir
	unique   bool
	files    [][]testutil.Row
	entries  []slicedEntry
	want     []slicedRow
}

// slicedGroups returns n groups of equal keys in ascending key order, one
// row each when unique and otherwise one to four, now and then twelve, so
// that a group spans key pages. Keys nest under '/' for listings, and some
// are a folder's own key, which a listing returns with the folder's common
// prefix. Every row has a distinct size, counted from base.
func slicedGroups(rng *rand.Rand, n int, unique bool, base int) [][]testutil.Row {
	keys := make([]string, 0, n)
	for i := range n {
		switch {
		case i%40 == 0 && i%80 != 0:
			keys = append(keys, fmt.Sprintf("d%02d/", i/40))
		case i%11 == 0:
			keys = append(keys, fmt.Sprintf("d%02d/f%05d", i/40, i))
		case i%17 == 0:
			keys = append(keys, fmt.Sprintf("t%05d", i))
		default:
			keys = append(keys, fmt.Sprintf("d%02d/s%d/f%05d", i/40, i%40/14, i))
		}
	}
	slices.Sort(keys)
	groups := make([][]testutil.Row, len(keys))
	id := base
	for i, key := range keys {
		rows := 1
		if !unique {
			if rows = 1 + rng.Intn(4); rng.Intn(15) == 0 {
				rows = 12
			}
		}
		for range rows {
			size := int64(id)
			row := testutil.Row{Key: []byte(key), Size: &size}
			if id%3 != 2 {
				row.Name = ptr(fmt.Sprintf("n%d", id))
			}
			groups[i] = append(groups[i], row)
			id++
		}
	}
	return groups
}

// slicedSegment is a run of consecutive key groups that one file holds,
// selected by an entry or not.
type slicedSegment struct {
	groups   [][]testutil.Row
	file     int
	selected bool
	whole    bool // the file's only rows, in an entry that is not sliced
	join     bool // one entry with the segment before it, of the same file
}

// buildSliced writes the files of segments under a new directory, with
// small pages and row groups so that entries begin and end inside them,
// and the manifest selecting the selected segments, each an entry, or one
// entry with the segment before it when join is set and the two are
// adjacent rows of one file.
func buildSliced(t testing.TB, rng *rand.Rand, unique bool, segments []slicedSegment) *slicedDataset {
	t.Helper()
	return buildSlicedWith(t, unique, segments, func(int) testutil.Part {
		part := testutil.Part{PageBytes: 64 + rng.Intn(200), GroupRows: 20 + rng.Intn(60)}
		if rng.Intn(3) == 0 {
			part.IndexSizeLimit = 5 // bounds shortened to a common prefix: they decide little
		}
		return part
	})
}

// buildSlicedWith is buildSliced with each file's pages and row groups as
// geometry gives them.
func buildSlicedWith(t testing.TB, unique bool, segments []slicedSegment, geometry func(file int) testutil.Part) *slicedDataset {
	t.Helper()
	ds := &slicedDataset{unique: unique, manifest: "manifests/sliced.json"}
	for i, seg := range segments {
		for len(ds.files) <= seg.file {
			ds.files = append(ds.files, nil)
		}
		first := int64(len(ds.files[seg.file]))
		n := int64(0)
		for _, g := range seg.groups {
			ds.files[seg.file] = append(ds.files[seg.file], g...)
			n += int64(len(g))
		}
		if !seg.selected {
			continue
		}
		start := int64(len(ds.want))
		for _, g := range seg.groups {
			for off, row := range g {
				ds.want = append(ds.want, wantRow(row, int64(off)))
			}
		}
		if last := len(ds.entries) - 1; seg.join && i > 0 && segments[i-1].selected && segments[i-1].file == seg.file && last >= 0 &&
			ds.entries[last].file == seg.file && ds.entries[last].first+ds.entries[last].rows == first {
			ds.entries[last].rows += n
			continue
		}
		ds.entries = append(ds.entries, slicedEntry{file: seg.file, first: first, rows: n, start: start, whole: seg.whole})
	}

	parts := make([]testutil.Part, len(ds.files))
	for i, rows := range ds.files {
		if len(rows) == 0 {
			t.Fatalf("file %d has no rows", i)
		}
		parts[i] = geometry(i)
		parts[i].Rows = rows
	}
	ds.dir = write(t, testutil.Dataset{RepeatedKeys: !unique, Parts: parts})
	ds.writeManifest(t, ds.manifest, ds.entries)
	return ds
}

// wantRow returns the row a read of row, at offset off of its group,
// returns.
func wantRow(row testutil.Row, off int64) slicedRow {
	out := slicedRow{key: string(row.Key), off: off, size: *row.Size, name: "<null>"}
	if row.Name != nil {
		out.name = *row.Name
	}
	return out
}

// writeManifest writes a draft revision 2 manifest of entries at name
// under the dataset's directory, with each entry's bounds and counts taken
// from the rows of its file.
func (ds *slicedDataset) writeManifest(t testing.TB, name string, entries []slicedEntry) {
	t.Helper()
	ds.writeManifestWith(t, name, entries, nil)
}

// writeManifestWith is writeManifest after edit changed the decoded part
// entries.
func (ds *slicedDataset) writeManifestWith(t testing.TB, name string, entries []slicedEntry, edit func(parts []map[string]any)) {
	t.Helper()
	parts := make([]map[string]any, len(entries))
	for i, e := range entries {
		rows := ds.files[e.file]
		info, err := os.Stat(partFile(ds.dir, e.file))
		must(t, err)
		parts[i] = map[string]any{
			"path": testutil.PartPath(e.file), "rows": e.rows, "bytes": info.Size(),
			"min_key_base64": base64.StdEncoding.EncodeToString(rows[e.first].Key),
			"max_key_base64": base64.StdEncoding.EncodeToString(rows[e.first+e.rows-1].Key),
		}
		if !e.whole {
			parts[i]["first_row"], parts[i]["file_rows"] = e.first, len(rows)
		}
	}
	if edit != nil {
		edit(parts)
	}
	raw, err := json.MarshalIndent(map[string]any{
		"format": "seekparquet", "format_version": 0, "draft_revision": 2, "schema_id": testutil.SchemaID,
		"key": map[string]any{"column": testutil.KeyColumn, "unique": ds.unique}, "parts": parts,
	}, "", "  ")
	must(t, err)
	path := filepath.Join(ds.dir, filepath.FromSlash(name))
	must(t, os.MkdirAll(filepath.Dir(path), 0o755))
	must(t, os.WriteFile(path, raw, 0o644))
}

// randomSliced builds a dataset from a seed: two or three files whose row
// ranges interleave in key order, in runs of one to maxRun key groups, a
// quarter of them selected by no entry, some adjacent runs of one file
// joined into one entry and others left as two; and two more files of one
// run each, one selected whole by an entry that is not sliced and one by a
// sliced entry.
func randomSliced(t testing.TB, seed int64, unique bool, groups, maxRun int) *slicedDataset {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	all := slicedGroups(rng, groups, unique, 0)
	shared := 2 + rng.Intn(2)
	var segments []slicedSegment
	for at := 0; at < len(all); {
		n := min(1+rng.Intn(maxRun), len(all)-at)
		segments = append(segments, slicedSegment{groups: all[at : at+n], file: rng.Intn(shared), selected: rng.Intn(4) != 0, join: rng.Intn(2) == 0})
		at += n
	}
	// Every shared file holds a run, and two runs have a file of their own.
	for f := range shared {
		segments[f].file = f
	}
	for i, at := range rng.Perm(len(segments) - shared)[:2] {
		segments[shared+at] = slicedSegment{groups: segments[shared+at].groups, file: shared + i, selected: true, whole: i == 0}
	}
	return buildSliced(t, rng, unique, segments)
}

// sliceStore is an in-memory Source over the files of a directory, counting
// the files it opens, the reads they serve and, of those, the reads of a
// file's last bytes, where its footer ends: a footer is read once for each
// of them. With ranged its files are RangeReaders, read as a remote
// Source's are.
type sliceStore struct {
	objects map[string][]byte
	ranged  bool
	mu      sync.Mutex
	opens   map[string]int
	footers map[string]int
	open    atomic.Int64 // handles not yet closed
	reads   atomic.Int64
}

func loadSliceStore(t testing.TB, dir string, ranged bool) *sliceStore {
	t.Helper()
	s := &sliceStore{objects: map[string][]byte{}, ranged: ranged, opens: map[string]int{}, footers: map[string]int{}}
	must(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		s.objects[filepath.ToSlash(rel)], err = os.ReadFile(path)
		return err
	}))
	return s
}

func (s *sliceStore) Open(_ context.Context, path string) (SourceFile, error) {
	data, ok := s.objects[path]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	s.mu.Lock()
	s.opens[path]++
	s.mu.Unlock()
	s.open.Add(1)
	f := &sliceFile{s: s, path: path, data: data, part: strings.HasSuffix(path, ".parquet")}
	if s.ranged {
		return sliceRangeFile{f}, nil
	}
	return f, nil
}

// partOpens returns the number of times each part file was opened.
func (s *sliceStore) partOpens() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int{}
	for path, n := range s.opens {
		if strings.HasSuffix(path, ".parquet") {
			out[path] = n
		}
	}
	return out
}

// footerReads returns the number of reads of each part file's last bytes.
func (s *sliceStore) footerReads() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int{}
	for path, n := range s.footers {
		out[path] = n
	}
	return out
}

type sliceFile struct {
	s    *sliceStore
	path string
	data []byte
	part bool
}

// read counts a read of the n bytes at off.
func (f *sliceFile) read(off int64, n int) {
	if f.part && n > 0 && off+int64(n) == int64(len(f.data)) {
		f.s.mu.Lock()
		f.s.footers[f.path]++
		f.s.mu.Unlock()
	}
}

func (f *sliceFile) Size() int64 { return int64(len(f.data)) }

func (f *sliceFile) Close() error {
	f.s.open.Add(-1)
	return nil
}

func (f *sliceFile) ReadAt(p []byte, off int64) (int, error) {
	if f.part {
		f.s.reads.Add(1)
	}
	if off < 0 || off > int64(len(f.data)) {
		return 0, io.EOF
	}
	f.read(off, len(p))
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

type sliceRangeFile struct{ *sliceFile }

func (f sliceRangeFile) ReadRanges(_ context.Context, ranges []ReadRange) error {
	f.s.reads.Add(1)
	for _, r := range ranges {
		if r.Off < 0 || r.Off > int64(len(f.data)) || int64(len(r.Buf)) > int64(len(f.data))-r.Off {
			return fmt.Errorf("range outside the file: %w", ErrInvalidRequest)
		}
		f.read(r.Off, len(r.Buf))
		copy(r.Buf, f.data[r.Off:])
	}
	return nil
}

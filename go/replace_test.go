// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// replaceKey is the key of number n in the random tests.
func replaceKey(n int) string { return fmt.Sprintf("k%05d", n) }

// replaceKeys returns the keys of the numbers [lo, hi) stepping by step,
// each repeated 1 to 3 times when repeated.
func replaceKeys(rng *rand.Rand, lo, hi, step int, repeated bool) []string {
	var keys []string
	for n := lo; n < hi; n += step {
		copies := 1
		if repeated {
			copies = 1 + rng.IntN(3)
		}
		for range copies {
			keys = append(keys, replaceKey(n))
		}
	}
	return keys
}

// randomReplacement returns 1 to 3 random spans over the numbers [0,
// limit), in order and not overlapping, as plain, exclusive-start and
// prefix spans, and random sorted keys inside them, often none.
func randomReplacement(rng *rand.Rand, limit int, repeated bool) ([]Span, []string) {
	for {
		var spans []Span
		var keys []string
		at := 0
		for range 1 + rng.IntN(3) {
			lo := at + rng.IntN(limit/3)
			var sp Span
			first, last := lo, lo
			switch rng.IntN(4) {
			case 0: // a prefix: the ten numbers under one stem
				lo = (lo + 9) / 10 * 10
				sp = PrefixSpan([]byte(replaceKey(lo)[:5]))
				first, last = lo, lo+10
			case 1: // an exclusive start
				hi := lo + 1 + rng.IntN(60)
				sp = Span{Start: []byte(replaceKey(lo)), StartExclusive: true, End: []byte(replaceKey(hi))}
				first, last = lo+1, hi
			default:
				hi := lo + 1 + rng.IntN(60)
				sp = Span{Start: []byte(replaceKey(lo)), End: []byte(replaceKey(hi))}
				first, last = lo, hi
			}
			if last > limit {
				break
			}
			spans = append(spans, sp)
			if rng.IntN(3) > 0 && last > first {
				for range rng.IntN(8) {
					n := first + rng.IntN(last-first)
					keys = append(keys, replaceKey(n))
					if repeated && rng.IntN(2) == 0 {
						keys = append(keys, replaceKey(n))
					}
				}
			}
			at = last
		}
		if len(spans) == 0 {
			continue
		}
		slices.Sort(keys)
		if !repeated {
			keys = slices.Compact(keys)
		}
		return spans, keys
	}
}

// replacing returns the replacement of the file at path, none when path
// is empty.
func replacing(path string) []Replacement {
	if path == "" {
		return nil
	}
	return []Replacement{{Path: path}}
}

// patchFile is a replacement part file of the tests: its path and its
// sorted keys.
type patchFile struct {
	path string
	keys []string
}

// replacements returns the request's Replacement of each file.
func replacements(files []patchFile) []Replacement {
	var reps []Replacement
	for _, f := range files {
		reps = append(reps, Replacement{Path: f.path})
	}
	return reps
}

// writePatches cuts sorted keys into 1 to n files at random points between
// different keys, so that no group of equal keys is divided, adds an empty
// file now and then, writes each under dir at name-0, name-1, and so on,
// and returns them in key order.
func writePatches(t testing.TB, rng *rand.Rand, dir, name string, repeated bool, keys []string, n int) []patchFile {
	t.Helper()
	var cuts []int // the indexes that begin a group of equal keys
	for i := 1; i < len(keys); i++ {
		if keys[i] != keys[i-1] {
			cuts = append(cuts, i)
		}
	}
	rng.Shuffle(len(cuts), func(i, j int) { cuts[i], cuts[j] = cuts[j], cuts[i] })
	cuts = cuts[:min(len(cuts), rng.IntN(n))]
	slices.Sort(cuts)
	cuts = append(cuts, len(keys))

	var files []patchFile
	at := 0
	for _, c := range cuts {
		if rng.IntN(8) == 0 {
			files = append(files, patchFile{path: fmt.Sprintf("%s-%d", name, len(files))})
		}
		files = append(files, patchFile{fmt.Sprintf("%s-%d", name, len(files)), keys[at:c]})
		at = c
	}
	for _, f := range files {
		writePatch(t, dir, f.path, repeated, "", f.keys)
	}
	return files
}

// evenKeys returns the keys of the even numbers [lo, hi).
func evenKeys(lo, hi int) []string { return replaceKeys(nil, lo, hi, 2, false) }

// keySpan returns the span of the keys of the numbers [lo, hi).
func keySpan(lo, hi int) Span {
	return Span{Start: []byte(replaceKey(lo)), End: []byte(replaceKey(hi))}
}

// TestReplaceSpansModel checks one replacement of an unsliced dataset of
// three parts against the model, for random spans and replacement rows cut
// into one to four files, unique and repeated keys: the manifest's entries,
// and every row read back through it.
func TestReplaceSpansModel(t *testing.T) {
	for _, repeated := range []bool{false, true} {
		t.Run(fmt.Sprintf("repeated=%v", repeated), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, map[bool]uint64{false: 2, true: 3}[repeated]))
			dir, model := writeReplaceDataset(t, repeated,
				replaceKeys(rng, 0, 300, 2, repeated), replaceKeys(rng, 300, 600, 2, repeated), replaceKeys(rng, 600, 900, 2, repeated))
			d := open(t, dir, OpenOptions{})
			several := 0 // the replacements with rows in more than one file
			for i := range 150 {
				spans, keys := randomReplacement(rng, 1000, repeated)
				var files []patchFile
				if len(keys) > 0 {
					files = writePatches(t, rng, dir, fmt.Sprintf("patch/p%03d", i), repeated, keys, 4)
				}
				if withRows := len(slices.DeleteFunc(slices.Clone(files), func(f patchFile) bool { return len(f.keys) == 0 })); withRows > 1 {
					several++
				}
				got, err := d.ReplaceSpans(ctx, spans, replacements(files), nil)
				if err != nil {
					t.Fatalf("replacement %d: %v", i, err)
				}
				want := model.replaceFiles(t, spans, files)
				checkManifest(t, dir, d.Metadata(), got, want)
				readReplaced(t, dir, fmt.Sprintf("m/%03d.json", i), got, want)
			}
			if several < 30 {
				t.Fatalf("%d of 150 replacements have rows in more than one file", several)
			}
			t.Logf("%d of 150 replacements have rows in more than one file", several)
		})
	}
}

// readReplaced stores m under dir at name, opens it, verifies it and
// compares every row with the model.
func readReplaced(t testing.TB, dir, name string, m Manifest, want *replaceModel) {
	t.Helper()
	raw, err := MarshalManifest(m)
	must(t, err)
	must(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755))
	must(t, os.WriteFile(filepath.Join(dir, name), raw, 0o644))
	d, err := OpenDir(ctx, dir, OpenOptions{ManifestPath: name})
	must(t, err)
	defer func() { must(t, d.Close()) }()
	must(t, d.Verify(ctx, nil))
	scanModel(t, d, want)
}

// TestReplaceSpansChained applies replacement after replacement, each of
// one to three files, storing and reopening each result, and reads every
// result back.
func TestReplaceSpansChained(t *testing.T) {
	for _, repeated := range []bool{false, true} {
		t.Run(fmt.Sprintf("repeated=%v", repeated), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(4, map[bool]uint64{false: 5, true: 6}[repeated]))
			dir, model := writeReplaceDataset(t, repeated,
				replaceKeys(rng, 0, 300, 2, repeated), replaceKeys(rng, 300, 600, 2, repeated), replaceKeys(rng, 600, 900, 2, repeated))
			d, err := OpenDir(ctx, dir, OpenOptions{})
			must(t, err)
			for i := range 40 {
				spans, keys := randomReplacement(rng, 1000, repeated)
				var files []patchFile
				if len(keys) > 0 {
					files = writePatches(t, rng, dir, fmt.Sprintf("patch/p%03d", i), repeated, keys, 3)
				}
				got, err := d.ReplaceSpans(ctx, spans, replacements(files), nil)
				if err != nil {
					t.Fatalf("replacement %d: %v", i, err)
				}
				model = model.replaceFiles(t, spans, files)
				checkManifest(t, dir, d.Metadata(), got, model)
				d = reopenReplaced(t, dir, d, got)
				scanModel(t, d, model)
			}
			must(t, d.Close())
		})
	}
}

// TestReplaceSpansEdges checks chosen replacements of a dataset of three
// parts of 20 rows each, keys 0 to 118 even.
func TestReplaceSpansEdges(t *testing.T) {
	dir, model := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80), evenKeys(80, 120))
	d := open(t, dir, OpenOptions{})
	cases := []struct {
		name  string
		spans []Span
		keys  []string
		want  []modelEntry
	}{{
		name:  "whole entries removed",
		spans: []Span{keySpan(40, 80)},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 20, 0, "k00000", "k00038"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "inside one entry",
		spans: []Span{keySpan(10, 20)},
		keys:  []string{"k00011", "k00013"},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"patch/inside-one-entry", 0, 2, 0, "k00011", "k00013"},
			{"data/part-00000.parquet", 10, 10, 20, "k00020", "k00038"},
			{"data/part-00001.parquet", 0, 20, 0, "k00040", "k00078"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "everything",
		spans: []Span{{}},
		keys:  []string{"a", "k00011", "z"},
		want:  []modelEntry{{"patch/everything", 0, 3, 0, "a", "z"}},
	}, {
		name:  "empty part",
		spans: []Span{keySpan(10, 20), keySpan(70, 90)},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"data/part-00000.parquet", 10, 10, 20, "k00020", "k00038"},
			{"data/part-00001.parquet", 0, 15, 20, "k00040", "k00068"},
			{"data/part-00002.parquet", 5, 15, 20, "k00090", "k00118"},
		},
	}, {
		name:  "insertion between two rows",
		spans: []Span{KeySpan([]byte("k00011"))},
		keys:  []string{"k00011"},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 6, 20, "k00000", "k00010"},
			{"patch/insertion-between-two-rows", 0, 1, 0, "k00011", "k00011"},
			{"data/part-00000.parquet", 6, 14, 20, "k00012", "k00038"},
			{"data/part-00001.parquet", 0, 20, 0, "k00040", "k00078"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "nothing on either side",
		spans: []Span{KeySpan([]byte("k00011"))},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 20, 0, "k00000", "k00038"},
			{"data/part-00001.parquet", 0, 20, 0, "k00040", "k00078"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "across parts",
		spans: []Span{keySpan(30, 50), {Start: []byte("k00116"), StartExclusive: true}},
		keys:  []string{"k00031", "k00049", "k00117", "k00200"},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 15, 20, "k00000", "k00028"},
			{"patch/across-parts", 0, 2, 4, "k00031", "k00049"},
			{"data/part-00001.parquet", 5, 15, 20, "k00050", "k00078"},
			{"data/part-00002.parquet", 0, 19, 20, "k00080", "k00116"},
			{"patch/across-parts", 2, 2, 4, "k00117", "k00200"},
		},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := ""
			if len(c.keys) > 0 {
				path = "patch/" + strings.ReplaceAll(c.name, " ", "-")
				writePatch(t, dir, path, false, "", c.keys)
			}
			got, err := d.ReplaceSpans(ctx, c.spans, replacing(path), nil)
			must(t, err)
			want := model.replace(t, c.spans, path, c.keys)
			if e := want.entries(); !slices.Equal(e, c.want) {
				t.Fatalf("the model disagrees with the case:\n model %v\n case  %v", e, c.want)
			}
			checkManifest(t, dir, d.Metadata(), got, want)
		})
	}
}

// TestReplaceSpansSeveralFiles checks chosen replacements with several
// files of a dataset of three parts of 20 rows each, keys 0 to 118 even,
// and reads each result back.
func TestReplaceSpansSeveralFiles(t *testing.T) {
	dir, model := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80), evenKeys(80, 120))
	d := open(t, dir, OpenOptions{})
	cases := []struct {
		name  string
		spans []Span
		files []patchFile
		want  []modelEntry
	}{{
		name:  "no files",
		spans: []Span{keySpan(10, 20)},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"data/part-00000.parquet", 10, 10, 20, "k00020", "k00038"},
			{"data/part-00001.parquet", 0, 20, 0, "k00040", "k00078"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "a file serves two spans",
		spans: []Span{keySpan(10, 20), keySpan(50, 60), keySpan(90, 100)},
		files: []patchFile{{"patch/two-spans-a", []string{"k00011", "k00051"}}, {"patch/two-spans-b", []string{"k00091"}}},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"patch/two-spans-a", 0, 1, 2, "k00011", "k00011"},
			{"data/part-00000.parquet", 10, 10, 20, "k00020", "k00038"},
			{"data/part-00001.parquet", 0, 5, 20, "k00040", "k00048"},
			{"patch/two-spans-a", 1, 1, 2, "k00051", "k00051"},
			{"data/part-00001.parquet", 10, 10, 20, "k00060", "k00078"},
			{"data/part-00002.parquet", 0, 5, 20, "k00080", "k00088"},
			{"patch/two-spans-b", 0, 1, 0, "k00091", "k00091"},
			{"data/part-00002.parquet", 10, 10, 20, "k00100", "k00118"},
		},
	}, {
		name:  "a span served by three files",
		spans: []Span{keySpan(10, 70)},
		files: []patchFile{
			{"patch/three-a", []string{"k00011", "k00013"}},
			{"patch/three-b", []string{"k00031"}},
			{"patch/three-c", []string{"k00051", "k00061"}},
		},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"patch/three-a", 0, 2, 0, "k00011", "k00013"},
			{"patch/three-b", 0, 1, 0, "k00031", "k00031"},
			{"patch/three-c", 0, 2, 0, "k00051", "k00061"},
			{"data/part-00001.parquet", 15, 5, 20, "k00070", "k00078"},
			{"data/part-00002.parquet", 0, 20, 0, "k00080", "k00118"},
		},
	}, {
		name:  "empty files between",
		spans: []Span{keySpan(10, 20), keySpan(90, 100)},
		files: []patchFile{
			{"patch/between-a", nil},
			{"patch/between-b", []string{"k00011"}},
			{"patch/between-c", nil},
			{"patch/between-d", []string{"k00091"}},
		},
		want: []modelEntry{
			{"data/part-00000.parquet", 0, 5, 20, "k00000", "k00008"},
			{"patch/between-b", 0, 1, 0, "k00011", "k00011"},
			{"data/part-00000.parquet", 10, 10, 20, "k00020", "k00038"},
			{"data/part-00001.parquet", 0, 20, 0, "k00040", "k00078"},
			{"data/part-00002.parquet", 0, 5, 20, "k00080", "k00088"},
			{"patch/between-d", 0, 1, 0, "k00091", "k00091"},
			{"data/part-00002.parquet", 10, 10, 20, "k00100", "k00118"},
		},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, f := range c.files {
				writePatch(t, dir, f.path, false, "", f.keys)
			}
			want := model.replaceFiles(t, c.spans, c.files)
			if e := want.entries(); !slices.Equal(e, c.want) {
				t.Fatalf("the model disagrees with the case:\n model %v\n case  %v", e, c.want)
			}
			requests := [][]Replacement{replacements(c.files)}
			if len(c.files) == 0 {
				requests = append(requests, []Replacement{}) // as nil
			}
			for _, reps := range requests {
				got, err := d.ReplaceSpans(ctx, c.spans, reps, nil)
				must(t, err)
				checkManifest(t, dir, d.Metadata(), got, want)
				readReplaced(t, dir, "m/"+strings.ReplaceAll(c.name, " ", "-")+".json", got, want)
			}
		})
	}
}

// TestReplaceSpansSeveralFilesRefused checks the requests of several files
// ReplaceSpans refuses: files that are not in ascending key order, overlap,
// or divide a group of equal keys between them; a path given twice; a
// Replacement without a path; and, when the result keeps no file of the
// dataset, files that disagree on a column.
func TestReplaceSpansSeveralFilesRefused(t *testing.T) {
	dir, _ := writeReplaceDataset(t, true, evenKeys(0, 40), evenKeys(40, 80))
	for path, keys := range map[string][]string{
		"patch/a":        {"k00011", "k00013"},
		"patch/b":        {"k00051"},
		"patch/overlaps": {"k00012"},
		"patch/group":    {"k00013", "k00013", "k00015"},
		"patch/after":    {"k00015"},
	} {
		writePatch(t, dir, path, true, "", keys)
	}
	narrow := replaceGeometry
	narrow.Rows = []struct {
		Key  []byte `parquet:"key"`
		File string `parquet:"file"`
		Row  int32  `parquet:"row"`
	}{{Key: []byte("k00051"), File: "patch/narrow", Row: 0}}
	writePatchPart(t, dir, "patch/narrow", true, "", narrow)
	d := open(t, dir, OpenOptions{})
	both := []Span{keySpan(10, 20), keySpan(50, 60)}

	cases := []struct {
		name  string
		spans []Span
		paths []string
		code  RefusalCode
		text  string
	}{
		{name: "descending", spans: both, paths: []string{"patch/b", "patch/a"}, text: "does not begin after part patch/b ends"},
		{name: "overlapping", spans: both, paths: []string{"patch/a", "patch/overlaps"}, text: "does not begin after part patch/a ends"},
		{name: "a group divided", spans: both, paths: []string{"patch/a", "patch/group"}, text: "does not begin after part patch/a ends"},
		{name: "a path twice", spans: both, paths: []string{"patch/a", "patch/a"}, text: "more than one replacement"},
		{name: "no path", spans: both, paths: []string{"patch/a", ""}, text: "has no path"},
		{name: "a column of another type", spans: []Span{{}}, paths: []string{"patch/a", "patch/narrow"}, code: CodeInconsistentColumn},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var reps []Replacement
			for _, p := range c.paths {
				reps = append(reps, Replacement{Path: p})
			}
			_, err := d.ReplaceSpans(ctx, c.spans, reps, nil)
			switch {
			case c.code != "":
				var refusal *RefusalError
				if !errors.As(err, &refusal) || refusal.Code != c.code || refusal.Part != "patch/narrow" {
					t.Fatalf("got %v, want %s of patch/narrow", err, c.code)
				}
			case !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), c.text):
				t.Fatalf("got %v, want ErrInvalidRequest saying %q", err, c.text)
			}
		})
	}

	// Files in order are accepted, the one after the group included.
	if _, err := d.ReplaceSpans(ctx, both, []Replacement{{Path: "patch/a"}, {Path: "patch/after"}, {Path: "patch/b"}}, nil); err != nil {
		t.Fatal(err)
	}
	// When the result keeps a file of the dataset, the narrow file is
	// compared with that file first: it is refused against it, though no
	// other replacement file comes before it.
	writePatch(t, dir, "patch/c", true, "", []string{"k00055"})
	_, err := d.ReplaceSpans(ctx, []Span{keySpan(50, 60)}, []Replacement{{Path: "patch/narrow"}, {Path: "patch/c"}}, nil)
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Code != CodeInconsistentColumn || refusal.Part != "patch/narrow" ||
		!strings.Contains(err.Error(), "from part data/part-") {
		t.Fatalf("got %v, want %s of patch/narrow against the kept file", err, CodeInconsistentColumn)
	}
}

// TestReplaceSpansColumnsAcrossFiles: a column is compared across every
// replacement file that has it, not only with the first file, which may
// lack it.
func TestReplaceSpansColumnsAcrossFiles(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40))
	without := replaceGeometry
	without.Rows = []struct {
		Key  []byte `parquet:"key"`
		File string `parquet:"file"`
	}{{Key: []byte("a"), File: "patch/without"}}
	writePatchPart(t, dir, "patch/without", false, "", without)
	narrow := replaceGeometry
	narrow.Rows = []struct {
		Key  []byte `parquet:"key"`
		File string `parquet:"file"`
		Row  int32  `parquet:"row"`
	}{{Key: []byte("b"), File: "patch/narrow", Row: 0}}
	writePatchPart(t, dir, "patch/narrow", false, "", narrow)
	writePatch(t, dir, "patch/wide", false, "", []string{"c"})
	d := open(t, dir, OpenOptions{})

	reps := []Replacement{{Path: "patch/without"}, {Path: "patch/narrow"}, {Path: "patch/wide"}}
	_, err := d.ReplaceSpans(ctx, []Span{{}}, reps, nil)
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Code != CodeInconsistentColumn || refusal.Part != "patch/wide" ||
		!strings.Contains(err.Error(), "column row differs") || !strings.Contains(err.Error(), "from part patch/narrow") {
		t.Fatalf("got %v, want %s of patch/wide against patch/narrow", err, CodeInconsistentColumn)
	}
	// The file without the column beside either of the others is accepted.
	for _, other := range []string{"patch/narrow", "patch/wide"} {
		if _, err := d.ReplaceSpans(ctx, []Span{{}}, []Replacement{{Path: "patch/without"}, {Path: other}}, nil); err != nil {
			t.Fatalf("%s: %v", other, err)
		}
	}
}

// TestReplaceSpansUnorderedFile: a replacement file whose keys are out of
// order at the rows ReplaceSpans reads is refused with bounds_mismatch, as
// a read refuses it, not returned as an entry whose first key is above its
// last.
func TestReplaceSpansUnorderedFile(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, []string{"c"})
	p := replaceGeometry
	p.PageBytes, p.GroupRows = 1, 0 // a page per row, one row group
	p.Rows = replaceRows("patch/unordered", []string{"b", "a", "d", "e"})
	writePatchPart(t, dir, "patch/unordered", false, "", p)
	d := open(t, dir, OpenOptions{})

	spans := []Span{{End: []byte("c")}, {Start: []byte("d")}}
	m, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/unordered"}}, nil)
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Code != CodeBoundsMismatch || refusal.Part != "patch/unordered" {
		t.Fatalf("got %v and entries %+v, want bounds_mismatch of patch/unordered", err, m.Parts)
	}
}

// TestReplaceSpansUnorderedKeptPart: with repeated keys, finding the row
// group of a cut in the dataset also reads the keys before it, and a kept
// part whose keys are out of order there is refused, not kept with a row
// the span deletes.
func TestReplaceSpansUnorderedKeptPart(t *testing.T) {
	p := replaceGeometry
	p.GroupRows = 1 // a row group per row
	p.Rows = replaceRows(testutil.PartPath(0), []string{"a", "d", "b", "e", "e"})
	dir := write(t, testutil.Dataset{RepeatedKeys: true, Parts: []testutil.Part{p}})
	d := open(t, dir, OpenOptions{})

	m, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("c")}}, nil, nil)
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Part != testutil.PartPath(0) {
		t.Fatalf("got %v and entries %+v, want a refusal of %s", err, m.Parts, testutil.PartPath(0))
	}
}

// TestReplaceSpansUnorderedInsideOneSpan pins what ReplaceSpans does not
// prove: it reads a replacement file's first and last keys and the keys at
// its cuts, not every key, so it accepts a file inside one span whose keys
// b, z, d are out of order between them. Validation at the profile level
// and a scan of the result refuse it.
func TestReplaceSpansUnorderedInsideOneSpan(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, []string{"c"})
	p := replaceGeometry
	p.GroupRows = 1 // a row group per row
	p.Rows = replaceRows("patch/unordered", []string{"b", "z", "d"})
	writePatchPart(t, dir, "patch/unordered", false, "", p)
	d := open(t, dir, OpenOptions{})

	m, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("a"), End: []byte("e")}}, []Replacement{{Path: "patch/unordered"}}, nil)
	must(t, err)
	if len(m.Parts) != 1 || string(m.Parts[0].MinKey) != "b" || string(m.Parts[0].MaxKey) != "d" {
		t.Fatalf("parts: %+v", m.Parts)
	}
	raw, err := MarshalManifest(m)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "next.json"), raw, 0o644))

	report, err := ValidateDir(ctx, dir, ValidateOptions{Level: LevelProfile, ManifestPath: "next.json"})
	must(t, err)
	if lr, _ := report.Level(LevelProfile); lr.Result != ResultFailed || lr.Failure == nil || lr.Failure.Part != "patch/unordered" {
		t.Fatalf("validation at the profile level: %+v", report.Levels)
	}
	next, err := OpenDir(ctx, dir, OpenOptions{ManifestPath: "next.json"})
	must(t, err)
	defer next.Close()
	err = next.Scan(ctx, Query{}, nil, func(*Batch) error { return nil })
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Part != "patch/unordered" {
		t.Fatalf("a scan of the result: %v", err)
	}
}

// TestReplaceSpansFileInOneSpan: a file whose first and last keys lie in
// one span is that span's piece whole: ReplaceSpans reads its footer and
// the key pages of its first and last rows, and plans nothing on it.
func TestReplaceSpansFileInOneSpan(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40))
	var keys []string
	for n := range 2000 {
		keys = append(keys, fmt.Sprintf("k00011-%04d", n))
	}
	writePatch(t, dir, "patch/p", false, "", keys)
	d := open(t, dir, OpenOptions{})
	spans := []Span{keySpan(10, 14)}

	var without, with ReadStats
	_, err := d.ReplaceSpans(ctx, spans, nil, &without)
	must(t, err)
	got, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p"}}, &with)
	must(t, err)
	if n := len(got.Parts); n != 3 || got.Parts[1].File.Path != "patch/p" || got.Parts[1].Rows != 2000 {
		t.Fatalf("parts: %+v", got.Parts)
	}
	if extra := with.KeyPagesDecoded - without.KeyPagesDecoded; extra > 2 {
		t.Fatalf("the file cost %d key pages, want at most its first and last rows' 2", extra)
	}
}

// TestReplaceSpansStampedKey: a replacement file stamped with another key
// declaration is refused with stamp_mismatch, as a read refuses a part.
func TestReplaceSpansStampedKey(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40))
	writePatch(t, dir, "patch/repeated", true, "", []string{"k00011", "k00011"})
	d := open(t, dir, OpenOptions{})
	_, err := d.ReplaceSpans(ctx, []Span{keySpan(10, 12)}, []Replacement{{Path: "patch/repeated"}}, nil)
	if RefusalCodeOf(err) != CodeStampMismatch {
		t.Fatalf("got %v, want %s", err, CodeStampMismatch)
	}
}

// TestReplaceSpansRepeatedKeyReads: reading the key at a row of a long
// group of equal keys does not walk back to the group's first row.
func TestReplaceSpansRepeatedKeyReads(t *testing.T) {
	var keys []string
	for range 2000 {
		keys = append(keys, "k00011")
	}
	dir, _ := writeReplaceDataset(t, true, append(evenKeys(0, 10), "k00011"))
	writePatch(t, dir, "patch/p", true, "", keys)
	d := open(t, dir, OpenOptions{})
	var st ReadStats
	_, err := d.ReplaceSpans(ctx, []Span{KeySpan([]byte("k00011"))}, []Replacement{{Path: "patch/p"}}, &st)
	must(t, err)
	if st.KeyPagesDecoded > 6 {
		t.Fatalf("decoded %d key pages", st.KeyPagesDecoded)
	}
}

// TestReplaceSpansSeveralFilesNamed: one of several files may be one the
// manifest already names, under the rule for one file: the same files
// again give the same entries, and a file the manifest names in an entry
// outside the spans is refused.
func TestReplaceSpansSeveralFilesNamed(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	writePatch(t, dir, "patch/a", false, "", []string{"k00011"})
	writePatch(t, dir, "patch/b", false, "", []string{"k00051"})
	d := open(t, dir, OpenOptions{})
	spans := []Span{keySpan(10, 14), keySpan(50, 54)}
	reps := []Replacement{{Path: "patch/a"}, {Path: "patch/b"}}
	first, err := d.ReplaceSpans(ctx, spans, reps, nil)
	must(t, err)
	d = reopenReplaced(t, dir, d, first)
	defer d.Close()

	again, err := d.ReplaceSpans(ctx, spans, reps, nil)
	must(t, err)
	if !reflect.DeepEqual(again.Parts, first.Parts) {
		t.Fatalf("again:\n %+v\nfirst:\n %+v", again.Parts, first.Parts)
	}
	// A new file beside one the manifest names.
	writePatch(t, dir, "patch/c", false, "", []string{"k00053"})
	if _, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/a"}, {Path: "patch/c"}}, nil); err != nil {
		t.Fatal(err)
	}
	// patch/b rewritten with a row of the first span: its entry at k00051
	// lies outside the one span.
	must(t, os.Remove(filepath.Join(dir, "patch", "b")))
	writePatch(t, dir, "patch/b", false, "", []string{"k00013"})
	writePatch(t, dir, "patch/d", false, "", []string{"k00011"})
	if _, err := d.ReplaceSpans(ctx, spans[:1], []Replacement{{Path: "patch/d"}, {Path: "patch/b"}}, nil); !errors.Is(err, ErrInvalidRequest) ||
		!strings.Contains(err.Error(), "patch/b is already in the manifest, in an entry outside the spans") {
		t.Fatalf("a named file outside the spans: %v", err)
	}
}

// holdingSource counts the files under dir it holds open, and the most
// it held at once.
type holdingSource struct {
	Source
	dir       string
	held, max atomic.Int64
}

func (s *holdingSource) Open(ctx context.Context, path string) (SourceFile, error) {
	f, err := s.Source.Open(ctx, path)
	if err != nil || !strings.HasPrefix(path, s.dir) {
		return f, err
	}
	n := s.held.Add(1)
	for m := s.max.Load(); n > m && !s.max.CompareAndSwap(m, n); m = s.max.Load() {
	}
	return &heldFile{SourceFile: f, held: &s.held}, nil
}

// heldFile is a file holdingSource counts until it is closed.
type heldFile struct {
	SourceFile
	held   *atomic.Int64
	closed atomic.Bool
}

func (f *heldFile) Close() error {
	if f.closed.CompareAndSwap(false, true) {
		f.held.Add(-1)
	}
	return f.SourceFile.Close()
}

// TestReplaceSpansOpensOneFileAtATime: a replacement of many files holds
// one of them open at a time, and closes them all.
func TestReplaceSpansOpensOneFileAtATime(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 200))
	var reps []Replacement
	for i := range 12 {
		path := fmt.Sprintf("patch/p%02d", i)
		writePatch(t, dir, path, false, "", []string{replaceKey(10*i + 1), replaceKey(10*i + 3)})
		reps = append(reps, Replacement{Path: path})
	}
	src := &holdingSource{Source: dirOf(t, dir), dir: "patch/"}
	d, err := OpenDataset(ctx, src, OpenOptions{})
	must(t, err)
	defer d.Close()
	var st ReadStats
	if _, err := d.ReplaceSpans(ctx, []Span{keySpan(0, 120)}, reps, &st); err != nil {
		t.Fatal(err)
	}
	if src.max.Load() != 1 || src.held.Load() != 0 || st.PartsOpened != 13 {
		t.Fatalf("%d files open at most, %d left open, %d parts opened", src.max.Load(), src.held.Load(), st.PartsOpened)
	}
}

// TestReplaceSpansRepeatedKeys cuts a dataset whose groups of equal keys
// cross pages and row groups: every cut falls on a group's first row.
func TestReplaceSpansRepeatedKeys(t *testing.T) {
	var keys []string
	for n := range 30 {
		for range 1 + n%7 {
			keys = append(keys, replaceKey(n))
		}
	}
	dir, model := writeReplaceDataset(t, true, keys)
	d := open(t, dir, OpenOptions{})
	for i, sp := range []Span{KeySpan([]byte(replaceKey(6))), keySpan(5, 9), {Start: []byte(replaceKey(13)), StartExclusive: true, End: []byte(replaceKey(20))}} {
		patch := []string{replaceKey(6), replaceKey(6), replaceKey(6)}
		if i == 2 {
			patch = []string{replaceKey(14), replaceKey(14)}
		}
		path := fmt.Sprintf("patch/r%d", i)
		writePatch(t, dir, path, true, "", patch)
		got, err := d.ReplaceSpans(ctx, []Span{sp}, replacing(path), nil)
		must(t, err)
		checkManifest(t, dir, d.Metadata(), got, model.replace(t, []Span{sp}, path, patch))
	}
}

// TestReplaceSpansReplacesPatch replaces a range inserted by an earlier
// replacement: the earlier patch file leaves the manifest, and the entries
// it split join again.
func TestReplaceSpansReplacesPatch(t *testing.T) {
	dir, model := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	d, err := OpenDir(ctx, dir, OpenOptions{})
	must(t, err)
	spans := []Span{keySpan(11, 14)}
	writePatch(t, dir, "patch/first", false, "", []string{"k00011", "k00013"})
	got, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/first"}}, nil)
	must(t, err)
	model = model.replace(t, spans, "patch/first", []string{"k00011", "k00013"})
	checkManifest(t, dir, d.Metadata(), got, model)
	d = reopenReplaced(t, dir, d, got)

	// The same span with no part: the first patch and k00012 go.
	got, err = d.ReplaceSpans(ctx, spans, nil, nil)
	must(t, err)
	model = model.replace(t, spans, "", nil)
	checkManifest(t, dir, d.Metadata(), got, model)
	for _, p := range got.Parts {
		if p.File.Path == "patch/first" {
			t.Fatalf("the replaced patch is still named: %+v", got.Parts)
		}
	}

	// A span around the patch only, again with no part: part 0 joins.
	d = reopenReplaced(t, dir, d, got)
	writePatch(t, dir, "patch/second", false, "", []string{"k00012"})
	got, err = d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/second"}}, nil)
	must(t, err)
	model = model.replace(t, spans, "patch/second", []string{"k00012"})
	checkManifest(t, dir, d.Metadata(), got, model)
	if len(got.Parts) != 4 {
		t.Fatalf("parts: %+v", got.Parts)
	}
	d = reopenReplaced(t, dir, d, got)
	scanModel(t, d, model)
	must(t, d.Close())
}

// TestReplaceSpansSource replaces a range of a dataset opened with
// OpenDataset over an in-memory Source, at manifest.json and at a manifest
// named by OpenOptions.ManifestPath: the part is opened through that Source,
// and the result reads back through it.
func TestReplaceSpansSource(t *testing.T) {
	dir, model := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	keys := []string{"k00011", "k00013"}
	writePatch(t, dir, "patch/p.parquet", false, "", keys)
	raw, err := os.ReadFile(filepath.Join(dir, ManifestName))
	must(t, err)
	must(t, os.MkdirAll(filepath.Join(dir, "manifests"), 0o755))
	must(t, os.WriteFile(filepath.Join(dir, "manifests", "current.json"), raw, 0o644))
	spans := []Span{keySpan(10, 20)}
	want := model.replace(t, spans, "patch/p.parquet", keys)

	for _, name := range []string{"", "manifests/current.json"} {
		t.Run(cmp.Or(name, ManifestName), func(t *testing.T) {
			store := loadSliceStore(t, dir, true)
			d, err := OpenDataset(ctx, store, OpenOptions{ManifestPath: name})
			must(t, err)
			got, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p.parquet"}}, nil)
			must(t, err)
			checkManifest(t, dir, d.Metadata(), got, want)
			if n := store.partOpens()["patch/p.parquet"]; n == 0 {
				t.Fatal("the part was not opened through the dataset's Source")
			}
			must(t, d.Close())

			next, err := MarshalManifest(got)
			must(t, err)
			store.objects["manifests/next.json"] = next
			d, err = OpenDataset(ctx, store, OpenOptions{ManifestPath: "manifests/next.json"})
			must(t, err)
			must(t, d.Verify(ctx, nil))
			scanModel(t, d, want)
			must(t, d.Close())
		})
	}
}

// TestReplaceSpansRefused checks the requests ReplaceSpans refuses.
func TestReplaceSpansRefused(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	writePatch(t, dir, "patch/ok", false, "", []string{"k00011", "k00051"})
	writePatch(t, dir, "patch/other-schema", false, "other/v1", []string{"k00011"})
	// The part exists where the filesystem can hold its name, so that only
	// the path check refuses it; APFS refuses a name that is not UTF-8.
	if runtime.GOOS != "darwin" {
		writePatch(t, dir, "patch/p\xff", false, "", []string{"k00011"})
	}
	narrow := replaceGeometry
	narrow.Rows = []struct {
		Key  []byte `parquet:"key"`
		File string `parquet:"file"`
		Row  int32  `parquet:"row"`
	}{{Key: []byte("k00011"), File: "patch/narrow", Row: 0}}
	writePatchPart(t, dir, "patch/narrow", false, "", narrow)
	d := open(t, dir, OpenOptions{})
	both := []Span{keySpan(10, 12), keySpan(50, 52)}
	cases := []struct {
		name  string
		spans []Span
		part  string
		code  RefusalCode
	}{
		{name: "no spans", spans: nil, part: "patch/ok"},
		{name: "a row outside every span", spans: both[:1], part: "patch/ok"},
		{name: "overlapping", spans: []Span{keySpan(10, 60), keySpan(50, 52)}, part: "patch/ok"},
		{name: "descending", spans: []Span{both[1], both[0]}, part: "patch/ok"},
		{name: "unbounded then another", spans: []Span{{Start: []byte("k00010")}, keySpan(50, 52)}},
		{name: "a key in two spans", spans: []Span{KeySpan([]byte("k00010")), {Start: []byte("k00010"), End: []byte("k00012")}}},
		{name: "an empty span", spans: []Span{keySpan(12, 12)}},
		{name: "an empty end", spans: []Span{{End: []byte{}}}},
		{name: "a dot segment", spans: both, part: "patch/../patch/ok"},
		{name: "absolute", spans: both, part: "/patch/ok"},
		{name: "already in the manifest", spans: both, part: testutil.PartPath(1)},
		{name: "missing", spans: both, part: "patch/none", code: CodeMissingPart},
		{name: "another schema", spans: []Span{keySpan(10, 12)}, part: "patch/other-schema", code: CodeStampMismatch},
		{name: "not UTF-8", spans: []Span{keySpan(10, 12)}, part: "patch/p\xff"},
		{name: "a column of another type", spans: []Span{keySpan(10, 12)}, part: "patch/narrow", code: CodeInconsistentColumn},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := d.ReplaceSpans(ctx, c.spans, replacing(c.part), nil)
			switch {
			case c.code != "" && RefusalCodeOf(err) != c.code:
				t.Fatalf("got %v, want %s", err, c.code)
			case c.code == "" && !errors.Is(err, ErrInvalidRequest):
				t.Fatalf("got %v, want ErrInvalidRequest", err)
			}
		})
	}
	// A column of another type is accepted when every file holding it is
	// replaced.
	got, err := d.ReplaceSpans(ctx, []Span{{}}, []Replacement{{Path: "patch/narrow"}}, nil)
	must(t, err)
	if len(got.Parts) != 1 || got.Parts[0].File.Path != "patch/narrow" {
		t.Fatalf("parts: %+v", got.Parts)
	}
	// Adjacent spans are not overlapping.
	if _, err := d.ReplaceSpans(ctx, []Span{keySpan(10, 12), keySpan(12, 52)}, []Replacement{{Path: "patch/ok"}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ReplaceSpans(ctx, []Span{KeySpan([]byte("k00010")), {Start: []byte("k00010"), StartExclusive: true, End: []byte("k00052")}}, []Replacement{{Path: "patch/ok"}}, nil); err != nil {
		t.Fatal(err)
	}
}

// TestReplaceSpansDigest: a Replacement's SHA256 is carried onto every
// entry that names its file, and nothing else; a malformed one, or one
// without a path, is an invalid request.
func TestReplaceSpansDigest(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	writePatch(t, dir, "patch/p", false, "", []string{"k00011", "k00051"})
	d := open(t, dir, OpenOptions{})
	spans := []Span{keySpan(10, 12), keySpan(50, 52)}
	sum := strings.Repeat("0123456789abcdef", 4)

	got, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p", SHA256: sum}}, nil)
	must(t, err)
	named := 0
	for _, p := range got.Parts {
		switch {
		case p.File.Path == "patch/p" && p.File.SHA256 != sum:
			t.Errorf("entry of the replacement has sha256 %q, want %q", p.File.SHA256, sum)
		case p.File.Path != "patch/p" && p.File.SHA256 != "":
			t.Errorf("entry of %s has sha256 %q", p.File.Path, p.File.SHA256)
		}
		if p.File.Path == "patch/p" {
			named++
		}
	}
	if named != 2 {
		t.Fatalf("%d entries name the replacement, want 2: %+v", named, got.Parts)
	}
	if _, err := MarshalManifest(got); err != nil {
		t.Fatal(err)
	}

	for _, rep := range []Replacement{
		{Path: "patch/p", SHA256: strings.ToUpper(sum)},
		{Path: "patch/p", SHA256: sum[:63]},
		{SHA256: sum},
	} {
		if _, err := d.ReplaceSpans(ctx, spans, []Replacement{rep}, nil); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%+v: got %v, want ErrInvalidRequest", rep, err)
		}
	}
}

// TestReplaceSpansReadCost checks that a replacement reads only key
// pages, and few of them: per cut, the row-group first keys that route to
// it (a binary search over each part's 125 row groups) and the key page
// holding it, and the patch's.
func TestReplaceSpansReadCost(t *testing.T) {
	keys := evenKeys(0, 8000)
	dir, _ := writeReplaceDataset(t, false, keys[:2000], keys[2000:])
	writePatch(t, dir, "patch/p", false, "", []string{replaceKey(2001), replaceKey(2003), replaceKey(5555)})
	var all ReadStats
	must(t, open(t, dir, OpenOptions{}).Scan(ctx, Query{}, &all, func(*Batch) error { return nil }))
	d := open(t, dir, OpenOptions{})

	var st ReadStats
	spans := []Span{keySpan(2000, 2010), keySpan(5550, 5560)}
	_, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p"}}, &st)
	must(t, err)
	if st.ValuePagesDecoded != 0 || st.KeyPagesDecoded == 0 || st.KeyPagesDecoded > 32 || all.KeyPagesDecoded < 400 {
		t.Fatalf("decoded %d key pages and %d value pages of %d key pages", st.KeyPagesDecoded, st.ValuePagesDecoded, all.KeyPagesDecoded)
	}
	if st.PartsOpened != 3 {
		t.Fatalf("opened %d parts, want the dataset's two and the patch", st.PartsOpened)
	}
	t.Logf("decoded %d of %d key pages, %d source bytes", st.KeyPagesDecoded, all.KeyPagesDecoded, st.SourceBytes)
}

// writeReplaceHistory writes a dataset of one part of the even keys 0 to
// 1998 and replaces, n times, the ten keys from 20i with a new part of
// two odd keys, storing and reopening each result, as a caller that
// replaces one range per call does. The dataset then names n+1 files.
func writeReplaceHistory(t *testing.T, n int) string {
	t.Helper()
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 2000))
	for i := range n {
		path := fmt.Sprintf("patch/p%03d.parquet", i)
		writePatch(t, dir, path, false, "", []string{replaceKey(20*i + 1), replaceKey(20*i + 3)})
		d, err := OpenDir(ctx, dir, OpenOptions{})
		must(t, err)
		got, err := d.ReplaceSpans(ctx, []Span{keySpan(20*i, 20*i+10)}, replacing(path), nil)
		must(t, err)
		must(t, d.Close())

		raw, err := MarshalManifest(got)
		must(t, err)
		must(t, os.WriteFile(filepath.Join(dir, ManifestName), raw, 0o644))
	}
	return dir
}

// TestReplaceSpansReadsDoNotGrow checks that one more replacement of a
// freshly opened dataset opens, and reads the footer of, the same files
// whether 20 or 80 replacements came before it: the file at the cut, or
// the first file the result keeps when nothing is cut, and the new file.
// A new file whose column disagrees with the dataset's is refused through
// that one file.
func TestReplaceSpansReadsDoNotGrow(t *testing.T) {
	cases := []struct {
		name string
		span Span
		keys []string
		// opened is the one file of the dataset the replacement opens.
		opened string
	}{
		{name: "a cut", span: keySpan(1900, 1910), keys: []string{replaceKey(1901), replaceKey(1903)}, opened: testutil.PartPath(0)},
		{name: "no cut", span: keySpan(1999, 2000), keys: []string{replaceKey(1999)}, opened: "patch/p000.parquet"},
	}
	for _, n := range []int{20, 80} {
		dir := writeReplaceHistory(t, n)
		for _, c := range cases {
			writePatch(t, dir, "patch/next.parquet", false, "", c.keys)
			narrow := replaceGeometry
			narrow.Rows = []struct {
				Key  []byte `parquet:"key"`
				File string `parquet:"file"`
				Row  int32  `parquet:"row"`
			}{{Key: []byte(c.keys[0]), File: "patch/narrow.parquet", Row: 0}}
			writePatchPart(t, dir, "patch/narrow.parquet", false, "", narrow)

			for _, part := range []string{"patch/next.parquet", "patch/narrow.parquet"} {
				t.Run(fmt.Sprintf("%d earlier/%s/%s", n, c.name, part), func(t *testing.T) {
					store := loadSliceStore(t, dir, true)
					d, err := OpenDataset(ctx, store, OpenOptions{})
					must(t, err)
					defer func() { must(t, d.Close()) }()
					if files := len(d.Metadata().Files()); files != n+1 {
						t.Fatalf("the dataset names %d files, want %d", files, n+1)
					}

					var st ReadStats
					_, err = d.ReplaceSpans(ctx, []Span{c.span}, []Replacement{{Path: part}}, &st)
					switch {
					case part == "patch/narrow.parquet" && RefusalCodeOf(err) != CodeInconsistentColumn:
						t.Fatalf("got %v, want %s", err, CodeInconsistentColumn)
					case part == "patch/next.parquet" && err != nil:
						t.Fatal(err)
					}

					want := map[string]int{c.opened: 1, part: 1}
					if got := store.partOpens(); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("part files opened %v, want %v", got, want)
					}
					if got := store.footerReads(); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("footers read %v, want %v", got, want)
					}
					if st.PartsOpened != 2 {
						t.Fatalf("%d parts opened, want 2", st.PartsOpened)
					}
				})
			}
		}
	}
}

// TestReplaceSpansRetainedPiecesAllocateNothing: finding the entries
// that hold a run of retained rows allocates nothing beyond the pieces
// themselves, so a replacement of many spans does not redo work over every
// entry for each gap between them.
func TestReplaceSpansRetainedPiecesAllocateNothing(t *testing.T) {
	// Entries enough that a copy of their starts is not kept on the stack.
	var parts [][]string
	for lo := 0; lo < 320; lo += 20 {
		parts = append(parts, evenKeys(lo, lo+20))
	}
	dir, _ := writeReplaceDataset(t, false, parts...)
	d := open(t, dir, OpenOptions{})
	pieces := make([]rowPiece, 0, 3)
	allocs := testing.AllocsPerRun(100, func() {
		pieces = d.appendRetained(pieces[:0], 15, 35)
	})
	if allocs != 0 || len(pieces) != 3 || pieces[0].lo != 15 || pieces[2].hi != 35 {
		t.Fatalf("%v allocations for the pieces %+v", allocs, pieces)
	}
}

// TestReplaceSpansRowTotalLimit: a replacement whose result holds more
// rows than a reader opens is refused with the reader's limit, though each
// entry fits; one that keeps the total is not.
func TestReplaceSpansRowTotalLimit(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, []string{"a"}, []string{"b"})
	declarePartRows(t, dir, 0, math.MaxInt64-1)
	writePatch(t, dir, "patch/c", false, "", []string{"c"})
	d := open(t, dir, OpenOptions{})

	_, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("c")}}, []Replacement{{Path: "patch/c"}}, nil)
	var limit *LimitError
	if !errors.As(err, &limit) || limit.Limit != LimitDatasetRows {
		t.Fatalf("got %v, want a %s limit error", err, LimitDatasetRows)
	}
	got, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("b")}}, []Replacement{{Path: "patch/c"}}, nil)
	must(t, err)
	if len(got.Parts) != 2 || got.Parts[1].File.Path != "patch/c" {
		t.Fatalf("parts: %+v", got.Parts)
	}
}

// TestReplaceSpansSameFileAgain: a replacement may name a file the
// manifest already names when every entry naming it lies wholly inside
// the spans, and the file's size, rows and digest agree with those
// entries: replacing a span with a file and then the same span with the
// same file again gives the same entries. A file named by an entry outside
// the spans, or whose digest differs, is refused.
func TestReplaceSpansSameFileAgain(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	writePatch(t, dir, "patch/p", false, "", []string{"k00011", "k00051"})
	d := open(t, dir, OpenOptions{})
	spans := []Span{keySpan(10, 12), keySpan(50, 52)}
	sum := strings.Repeat("0123456789abcdef", 4)
	first, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p", SHA256: sum}}, nil)
	must(t, err)
	d = reopenReplaced(t, dir, d, first)
	defer d.Close()

	again, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p", SHA256: sum}}, nil)
	must(t, err)
	if !reflect.DeepEqual(again.Parts, first.Parts) {
		t.Fatalf("again:\n %+v\nfirst:\n %+v", again.Parts, first.Parts)
	}

	// Another digest for the same file.
	other := strings.Repeat("f", 64)
	if _, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/p", SHA256: other}}, nil); !errors.Is(err, ErrInvalidRequest) ||
		!strings.Contains(err.Error(), "sha256") {
		t.Fatalf("another digest: %v", err)
	}
	// The file rewritten with rows of the first span only: one of its
	// entries lies outside the spans.
	writePatch(t, dir, "patch/p", false, "", []string{"k00011", "k00013"})
	if _, err := d.ReplaceSpans(ctx, []Span{keySpan(10, 14)}, []Replacement{{Path: "patch/p"}}, nil); !errors.Is(err, ErrInvalidRequest) ||
		!strings.Contains(err.Error(), "outside the spans") {
		t.Fatalf("an entry outside the spans: %v", err)
	}
}

// TestReplaceSpansSameFileAdjacentSpans: an entry of the file that the
// first call joined from the pieces of adjacent spans is covered by those
// spans together, so the same call again succeeds; spans with a gap over
// the entry do not cover it.
func TestReplaceSpansSameFileAdjacentSpans(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false)
	writePatch(t, dir, "p", false, "", []string{"a", "b"})
	d := open(t, dir, OpenOptions{})
	spans := []Span{{Start: []byte("a"), End: []byte("b")}, {Start: []byte("b"), End: []byte("c")}}
	first, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "p"}}, nil)
	must(t, err)
	if len(first.Parts) != 1 || first.Parts[0].Sliced() {
		t.Fatalf("the first call's entries: %+v", first.Parts)
	}
	d = reopenReplaced(t, dir, d, first)
	defer d.Close()

	again, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "p"}}, nil)
	must(t, err)
	if !reflect.DeepEqual(again.Parts, first.Parts) {
		t.Fatalf("again:\n %+v\nfirst:\n %+v", again.Parts, first.Parts)
	}

	// The file replaced by one of keys a and c, which spans with a gap at
	// b hold, though they leave the entry's row b. The Dataset keeps its
	// handle of the file it checked.
	must(t, os.Remove(filepath.Join(dir, "p")))
	writePatch(t, dir, "p", false, "", []string{"a", "c"})
	gap := []Span{{Start: []byte("a"), End: []byte("b")}, {Start: []byte("b"), StartExclusive: true, End: []byte("d")}}
	if _, err := d.ReplaceSpans(ctx, gap, []Replacement{{Path: "p"}}, nil); !errors.Is(err, ErrInvalidRequest) ||
		!strings.Contains(err.Error(), "outside the spans") {
		t.Fatalf("spans with a gap over the entry: %v", err)
	}
}

// TestReplaceSpansCutRefusal: a cut between equal keys cannot come from
// spans, which select whole groups of equal keys; reading one means a file
// breaks the order the reader routed by, a bounds_mismatch of the file that
// holds the cut (PART-8), not an unclassified error.
func TestReplaceSpansCutRefusal(t *testing.T) {
	keys := map[int64][]byte{4: []byte("b"), 5: []byte("b"), 7: []byte("c"), 8: []byte("d")}
	name := func(c int64) string { return fmt.Sprintf("data/part-%d", c) }
	if err := checkCuts(keys, []int64{8}, name); err != nil {
		t.Fatalf("distinct keys: %v", err)
	}
	err := checkCuts(keys, []int64{8, 5}, name)
	var refusal *RefusalError
	if !errors.As(err, &refusal) || refusal.Code != CodeBoundsMismatch || refusal.Part != "data/part-5" {
		t.Fatalf("got %v, want bounds_mismatch of data/part-5", err)
	}
}

// TestReplaceSpansNamedEmptyPatch replaces spans with a named part file
// of no rows: the spans are emptied and the part is named by no entry.
func TestReplaceSpansNamedEmptyPatch(t *testing.T) {
	dir, model := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	d := open(t, dir, OpenOptions{})
	spans := []Span{keySpan(10, 20), keySpan(70, 90)}
	writePatch(t, dir, "patch/empty", false, "", nil)
	got, err := d.ReplaceSpans(ctx, spans, []Replacement{{Path: "patch/empty"}}, nil)
	must(t, err)
	checkManifest(t, dir, d.Metadata(), got, model.replace(t, spans, "patch/empty", nil))
	if slices.ContainsFunc(got.Parts, func(p PartEntry) bool { return p.File.Path == "patch/empty" }) {
		t.Fatalf("the empty part is named: %+v", got.Parts)
	}
}

// TestReplaceSpansKeepsExtensions keeps two adjacent entries of one file
// apart when their extensions differ, and carries each entry's extensions.
func TestReplaceSpansKeepsExtensions(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80))
	d := open(t, dir, OpenOptions{})
	m := Manifest{Key: d.Metadata().Key, Version: Version{0, 2}, SchemaID: d.Metadata().SchemaID}
	whole := d.Metadata().Parts
	first, second := whole[0], whole[0]
	first.Rows, first.MaxKey = 10, []byte("k00018")
	first.Extensions = json.RawMessage(`{"test":{"half":1}}`)
	second.FirstRow, second.Rows, second.MinKey = 10, 10, []byte("k00020")
	second.Extensions = json.RawMessage(`{"test":{"half":2}}`)
	m.Parts = []PartEntry{first, second, whole[1]}
	d = reopenReplaced(t, dir, d, m)
	defer d.Close()

	got, err := d.ReplaceSpans(ctx, []Span{keySpan(60, 70)}, nil, nil)
	must(t, err)
	if len(got.Parts) != 4 {
		t.Fatalf("parts: %+v", got.Parts)
	}
	for i, want := range []string{`{"test":{"half":1}}`, `{"test":{"half":2}}`} {
		p := got.Parts[i]
		var ext bytes.Buffer
		must(t, json.Compact(&ext, p.Extensions))
		if p.FirstRow != int64(10*i) || p.Rows != 10 || ext.String() != want {
			t.Fatalf("part %d: %+v, want rows %d to %d with extensions %s", i, p, 10*i, 10*i+10, want)
		}
	}
}

// blockingSource blocks opening one path until the open's context ends.
type blockingSource struct {
	Source
	path     string
	entered  chan struct{}
	returned atomic.Bool
}

func (s *blockingSource) Open(ctx context.Context, path string) (SourceFile, error) {
	if path != s.path {
		return s.Source.Open(ctx, path)
	}
	close(s.entered)
	<-ctx.Done()
	s.returned.Store(true)
	return nil, ctx.Err()
}

// TestReplaceSpansClose closes a dataset while ReplaceSpans opens the
// part: Close ends the open and returns after it, and the replacement
// fails with ErrClosed.
func TestReplaceSpansClose(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40))
	src := &blockingSource{Source: dirOf(t, dir), path: "patch/p", entered: make(chan struct{})}
	d, err := OpenDataset(ctx, src, OpenOptions{})
	must(t, err)
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := d.ReplaceSpans(caller, []Span{keySpan(10, 12)}, []Replacement{{Path: "patch/p"}}, nil)
		done <- err
	}()

	<-src.entered
	must(t, d.Close())
	if !src.returned.Load() {
		cancel()
		t.Fatal("Close returned while the part was still being opened")
	}
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

// TestReplaceSpansOneFileBytes pins the stored manifest of calls with one
// replacement file: MarshalManifest of the result equals that of the
// entries spelled out here, byte for byte, sizes taken from the files.
func TestReplaceSpansOneFileBytes(t *testing.T) {
	dir, _ := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80), evenKeys(80, 120))
	writePatch(t, dir, "patch/inside", false, "", []string{"k00011", "k00013"})
	writePatch(t, dir, "patch/across", false, "", []string{"k00031", "k00049", "k00117", "k00200"})
	writePatch(t, dir, "patch/everything", false, "", []string{"a", "k00011", "z"})
	d := open(t, dir, OpenOptions{})
	sum := strings.Repeat("0123456789abcdef", 4)
	// entry is one expected entry: rows [first, first+rows) of the file at
	// path, which holds fileRows rows.
	type entry struct {
		path                  string
		first, rows, fileRows int64
		minKey, maxKey        string
		sha256                string
	}
	const p0, p1, p2 = "data/part-00000.parquet", "data/part-00001.parquet", "data/part-00002.parquet"
	cases := []struct {
		name     string
		spans    []Span
		reps     []Replacement
		revision int64
		want     []entry
	}{{
		name:     "inside one entry",
		spans:    []Span{keySpan(10, 20)},
		reps:     []Replacement{{Path: "patch/inside", SHA256: sum}},
		revision: 2,
		want: []entry{
			{p0, 0, 5, 20, "k00000", "k00008", ""},
			{"patch/inside", 0, 2, 2, "k00011", "k00013", sum},
			{p0, 10, 10, 20, "k00020", "k00038", ""},
			{p1, 0, 20, 20, "k00040", "k00078", ""},
			{p2, 0, 20, 20, "k00080", "k00118", ""},
		},
	}, {
		name:     "one file in two spans",
		spans:    []Span{keySpan(30, 50), {Start: []byte("k00116"), StartExclusive: true}},
		reps:     []Replacement{{Path: "patch/across"}},
		revision: 2,
		want: []entry{
			{p0, 0, 15, 20, "k00000", "k00028", ""},
			{"patch/across", 0, 2, 4, "k00031", "k00049", ""},
			{p1, 5, 15, 20, "k00050", "k00078", ""},
			{p2, 0, 19, 20, "k00080", "k00116", ""},
			{"patch/across", 2, 2, 4, "k00117", "k00200", ""},
		},
	}, {
		name:     "no file",
		spans:    []Span{keySpan(10, 20), keySpan(70, 90)},
		revision: 2,
		want: []entry{
			{p0, 0, 5, 20, "k00000", "k00008", ""},
			{p0, 10, 10, 20, "k00020", "k00038", ""},
			{p1, 0, 15, 20, "k00040", "k00068", ""},
			{p2, 5, 15, 20, "k00090", "k00118", ""},
		},
	}, {
		name:     "everything",
		spans:    []Span{{}},
		reps:     []Replacement{{Path: "patch/everything"}},
		revision: 1,
		want:     []entry{{"patch/everything", 0, 3, 3, "a", "z", ""}},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := d.ReplaceSpans(ctx, c.spans, c.reps, nil)
			must(t, err)
			raw, err := MarshalManifest(got)
			must(t, err)

			m := Manifest{Key: d.Metadata().Key, Version: Version{0, c.revision}, SchemaID: d.Metadata().SchemaID}
			for _, e := range c.want {
				info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(e.path)))
				must(t, err)
				m.Parts = append(m.Parts, PartEntry{
					File:     PartFile{Path: e.path, Rows: e.fileRows, Bytes: info.Size(), SHA256: e.sha256},
					FirstRow: e.first,
					Rows:     e.rows,
					MinKey:   []byte(e.minKey),
					MaxKey:   []byte(e.maxKey),
				})
			}
			want, err := MarshalManifest(m)
			must(t, err)
			if !bytes.Equal(raw, want) {
				t.Fatalf("manifest:\n%s\nwant:\n%s", raw, want)
			}
		})
	}
}

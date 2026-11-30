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

// replaceRow is a row of the ReplaceSpans tests: its key and the file and
// row it was written as, so that a read says where each row came from.
type replaceRow struct {
	Key  []byte `parquet:"key"`
	File string `parquet:"file"`
	Row  int64  `parquet:"row"`
}

// modelRow is a row of the replacement model.
type modelRow struct {
	key  string
	file string
	row  int64
}

// replaceModel is a dataset as a plain sorted list of rows, the oracle of
// ReplaceSpans, with the row count of every file written.
type replaceModel struct {
	rows     []modelRow
	fileRows map[string]int64
}

// modelEntry is what the model expects of one manifest entry. fileRows is
// 0 for an unsliced entry.
type modelEntry struct {
	path           string
	firstRow, rows int64
	fileRows       int64
	minKey, maxKey string
}

// replaceGeometry gives the test parts small pages and row groups, so that
// cuts fall inside pages and inside row groups.
var replaceGeometry = testutil.Part{PageBytes: 96, GroupRows: 16}

// writeReplaceDataset writes a dataset of one part per key list into a new
// directory and returns the directory and its model.
func writeReplaceDataset(t testing.TB, repeated bool, parts ...[]string) (string, *replaceModel) {
	t.Helper()
	dir := t.TempDir()
	m := &replaceModel{fileRows: map[string]int64{}}
	d := testutil.Dataset{RepeatedKeys: repeated}
	for i, keys := range parts {
		path := testutil.PartPath(i)
		p := replaceGeometry
		p.Rows = replaceRows(path, keys)
		d.Parts = append(d.Parts, p)
		for j, k := range keys {
			m.rows = append(m.rows, modelRow{k, path, int64(j)})
		}
		m.fileRows[path] = int64(len(keys))
	}
	must(t, testutil.Write(dir, d))
	return dir, m
}

func replaceRows(path string, keys []string) []replaceRow {
	rows := make([]replaceRow, len(keys))
	for i, k := range keys {
		rows[i] = replaceRow{Key: []byte(k), File: path, Row: int64(i)}
	}
	return rows
}

// writePatch writes a part of keys, which must be sorted, at path under
// dir, stamped as testutil stamps a dataset's parts, with schema id
// schemaID ("" for the default).
func writePatch(t testing.TB, dir, path string, repeated bool, schemaID string, keys []string) {
	t.Helper()
	p := replaceGeometry
	p.Rows = replaceRows(path, keys)
	writePatchPart(t, dir, path, repeated, schemaID, p)
}

// writePatchPart writes the part p at path under dir, as writePatch does.
func writePatchPart(t testing.TB, dir, path string, repeated bool, schemaID string, p testutil.Part) {
	t.Helper()
	tmp := t.TempDir()
	must(t, testutil.Write(tmp, testutil.Dataset{RepeatedKeys: repeated, SchemaID: schemaID, Parts: []testutil.Part{p}}))
	raw, err := os.ReadFile(partFile(tmp, 0))
	must(t, err)
	to := filepath.Join(dir, filepath.FromSlash(path))
	must(t, os.MkdirAll(filepath.Dir(to), 0o755))
	must(t, os.WriteFile(to, raw, 0o644))
}

// inSpan reports whether key lies in sp, from the Span's fields directly.
func inSpan(sp Span, key string) bool {
	k := []byte(key)
	switch {
	case !bytes.HasPrefix(k, sp.Prefix):
		return false
	case sp.Start != nil && bytes.Compare(k, sp.Start) < 0:
		return false
	case sp.Start != nil && sp.StartExclusive && bytes.Equal(k, sp.Start):
		return false
	case sp.End != nil && bytes.Compare(k, sp.End) >= 0:
		return false
	}
	return true
}

// replace returns the model with the rows of each span replaced by the
// rows of the part at path, keys sorted; every key must lie in a span.
func (m *replaceModel) replace(t testing.TB, spans []Span, path string, keys []string) *replaceModel {
	t.Helper()
	out := &replaceModel{fileRows: map[string]int64{}}
	for f, n := range m.fileRows {
		out.fileRows[f] = n
	}
	for _, r := range m.rows {
		if !slices.ContainsFunc(spans, func(sp Span) bool { return inSpan(sp, r.key) }) {
			out.rows = append(out.rows, r)
		}
	}
	for i, k := range keys {
		if !slices.ContainsFunc(spans, func(sp Span) bool { return inSpan(sp, k) }) {
			t.Fatalf("model: patch key %q lies in no span", k)
		}
		out.rows = append(out.rows, modelRow{k, path, int64(i)})
	}
	if path != "" {
		out.fileRows[path] = int64(len(keys))
	}
	slices.SortStableFunc(out.rows, func(a, b modelRow) int { return strings.Compare(a.key, b.key) })
	return out
}

// entries returns the manifest entries the model expects: one per maximal
// run of consecutive rows of one file, unsliced when a file's only run is
// the whole file.
func (m *replaceModel) entries() []modelEntry {
	var out []modelEntry
	for _, r := range m.rows {
		if n := len(out); n > 0 && out[n-1].path == r.file && out[n-1].firstRow+out[n-1].rows == r.row {
			out[n-1].rows++
			out[n-1].maxKey = r.key
			continue
		}
		out = append(out, modelEntry{path: r.file, firstRow: r.row, rows: 1, fileRows: m.fileRows[r.file], minKey: r.key, maxKey: r.key})
	}
	runs := map[string]int{}
	for _, e := range out {
		runs[e.path]++
	}
	for i := range out {
		e := &out[i]
		if runs[e.path] == 1 && e.firstRow == 0 && e.rows == e.fileRows {
			e.fileRows = 0
		}
	}
	return out
}

func (m *replaceModel) sliced() bool {
	return slices.ContainsFunc(m.entries(), func(e modelEntry) bool { return e.fileRows != 0 })
}

// checkManifest checks that MarshalManifest takes got, compares got with
// the model's entries, and checks what the model does not say: sizes,
// version and carried members.
func checkManifest(t testing.TB, dir string, before Metadata, got Manifest, want *replaceModel) {
	t.Helper()
	if _, err := MarshalManifest(got); err != nil {
		t.Fatalf("MarshalManifest: %v", err)
	}
	var entries []modelEntry
	for _, p := range got.Parts {
		var fileRows int64 // the model's: 0 for an entry that is not sliced
		if p.Sliced() {
			fileRows = p.File.Rows
		}
		entries = append(entries, modelEntry{p.File.Path, p.FirstRow, p.Rows, fileRows, string(p.MinKey), string(p.MaxKey)})
	}
	if w := want.entries(); !slices.Equal(entries, w) {
		t.Fatalf("entries:\n got  %v\n want %v", entries, w)
	}
	for _, p := range got.Parts {
		info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(p.File.Path)))
		must(t, err)
		if p.File.Bytes != info.Size() {
			t.Fatalf("%s: bytes %d, the file %d", p.File.Path, p.File.Bytes, info.Size())
		}
	}
	wantVersion := before.Version
	if want.sliced() {
		wantVersion = Version{0, 2}
	}
	if got.Version != wantVersion || got.Key != before.Key || got.SchemaID != before.SchemaID || !bytes.Equal(got.Extensions, before.Extensions) {
		t.Fatalf("manifest members: got %+v %+v %q %s, before %+v %+v %q %s", got.Version, got.Key, got.SchemaID, got.Extensions,
			before.Version, before.Key, before.SchemaID, before.Extensions)
	}
}

// scanModel reads every row of d and compares it with the model.
func scanModel(t testing.TB, d *Dataset, want *replaceModel) {
	t.Helper()
	var got []modelRow
	err := d.Scan(ctx, Query{Columns: []string{"file", "row"}}, nil, func(b *Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			got = append(got, modelRow{string(r.Key), string(r.Values[0].Bytes()), r.Values[1].Int64()})
		}
		return nil
	})
	must(t, err)
	if !slices.Equal(got, want.rows) {
		t.Fatalf("rows:\n got  %v\n want %v", got, want.rows)
	}
}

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

// TestReplaceSpansModel checks the manifest of one replacement of an
// unsliced dataset of three parts against the model, for random spans and
// parts, unique and repeated keys.
func TestReplaceSpansModel(t *testing.T) {
	for _, repeated := range []bool{false, true} {
		t.Run(fmt.Sprintf("repeated=%v", repeated), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, map[bool]uint64{false: 2, true: 3}[repeated]))
			dir, model := writeReplaceDataset(t, repeated,
				replaceKeys(rng, 0, 300, 2, repeated), replaceKeys(rng, 300, 600, 2, repeated), replaceKeys(rng, 600, 900, 2, repeated))
			d := open(t, dir, OpenOptions{})
			for i := range 150 {
				spans, keys := randomReplacement(rng, 1000, repeated)
				path := ""
				if len(keys) > 0 {
					path = fmt.Sprintf("patch/p%03d.parquet", i)
					writePatch(t, dir, path, repeated, "", keys)
				}
				got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: path}, nil)
				if err != nil {
					t.Fatalf("replacement %d: %v", i, err)
				}
				checkManifest(t, dir, d.Metadata(), got, model.replace(t, spans, path, keys))
			}
		})
	}
}

// TestReplaceSpansChained applies replacement after replacement, storing
// and reopening each result, and reads every result back.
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
				path := ""
				if len(keys) > 0 {
					path = fmt.Sprintf("patch/p%03d.parquet", i)
					writePatch(t, dir, path, repeated, "", keys)
				}
				got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: path}, nil)
				if err != nil {
					t.Fatalf("replacement %d: %v", i, err)
				}
				model = model.replace(t, spans, path, keys)
				checkManifest(t, dir, d.Metadata(), got, model)
				d = reopenReplaced(t, dir, d, got)
				scanModel(t, d, model)
			}
			must(t, d.Close())
		})
	}
}

// reopenReplaced stores m as dir's manifest, closes d and opens the
// dataset again, verified.
func reopenReplaced(t testing.TB, dir string, d *Dataset, m Manifest) *Dataset {
	t.Helper()
	raw, err := MarshalManifest(m)
	must(t, err)
	must(t, d.Close())
	must(t, os.WriteFile(filepath.Join(dir, ManifestName), raw, 0o644))
	next, err := OpenDir(ctx, dir, OpenOptions{})
	must(t, err)
	must(t, next.Verify(ctx, nil))
	return next
}

// evenKeys returns the keys of the even numbers [lo, hi).
func evenKeys(lo, hi int) []string { return replaceKeys(nil, lo, hi, 2, false) }

func keySpan(lo, hi int) Span {
	return Span{Start: []byte(replaceKey(lo)), End: []byte(replaceKey(hi))}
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
			got, err := d.ReplaceSpans(ctx, c.spans, Replacement{Path: path}, nil)
			must(t, err)
			want := model.replace(t, c.spans, path, c.keys)
			if e := want.entries(); !slices.Equal(e, c.want) {
				t.Fatalf("the model disagrees with the case:\n model %v\n case  %v", e, c.want)
			}
			checkManifest(t, dir, d.Metadata(), got, want)
		})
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
		got, err := d.ReplaceSpans(ctx, []Span{sp}, Replacement{Path: path}, nil)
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
	got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/first"}, nil)
	must(t, err)
	model = model.replace(t, spans, "patch/first", []string{"k00011", "k00013"})
	checkManifest(t, dir, d.Metadata(), got, model)
	d = reopenReplaced(t, dir, d, got)

	// The same span with no part: the first patch and k00012 go.
	got, err = d.ReplaceSpans(ctx, spans, Replacement{}, nil)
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
	got, err = d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/second"}, nil)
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
			got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p.parquet"}, nil)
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
			_, err := d.ReplaceSpans(ctx, c.spans, Replacement{Path: c.part}, nil)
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
	got, err := d.ReplaceSpans(ctx, []Span{{}}, Replacement{Path: "patch/narrow"}, nil)
	must(t, err)
	if len(got.Parts) != 1 || got.Parts[0].File.Path != "patch/narrow" {
		t.Fatalf("parts: %+v", got.Parts)
	}
	// Adjacent spans are not overlapping.
	if _, err := d.ReplaceSpans(ctx, []Span{keySpan(10, 12), keySpan(12, 52)}, Replacement{Path: "patch/ok"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ReplaceSpans(ctx, []Span{KeySpan([]byte("k00010")), {Start: []byte("k00010"), StartExclusive: true, End: []byte("k00052")}}, Replacement{Path: "patch/ok"}, nil); err != nil {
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

	got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p", SHA256: sum}, nil)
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
		if _, err := d.ReplaceSpans(ctx, spans, rep, nil); !errors.Is(err, ErrInvalidRequest) {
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
	_, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p"}, &st)
	must(t, err)
	if st.ValuePagesDecoded != 0 || st.KeyPagesDecoded == 0 || st.KeyPagesDecoded > 32 || all.KeyPagesDecoded < 400 {
		t.Fatalf("decoded %d key pages and %d value pages of %d key pages", st.KeyPagesDecoded, st.ValuePagesDecoded, all.KeyPagesDecoded)
	}
	if st.PartsOpened != 3 {
		t.Fatalf("opened %d parts, want the dataset's two and the patch", st.PartsOpened)
	}
	t.Logf("decoded %d of %d key pages, %d source bytes", st.KeyPagesDecoded, all.KeyPagesDecoded, st.SourceBytes)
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

	_, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("c")}}, Replacement{Path: "patch/c"}, nil)
	var limit *LimitError
	if !errors.As(err, &limit) || limit.Limit != LimitDatasetRows {
		t.Fatalf("got %v, want a %s limit error", err, LimitDatasetRows)
	}
	got, err := d.ReplaceSpans(ctx, []Span{{Start: []byte("b")}}, Replacement{Path: "patch/c"}, nil)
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
	first, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p", SHA256: sum}, nil)
	must(t, err)
	d = reopenReplaced(t, dir, d, first)
	defer d.Close()

	again, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p", SHA256: sum}, nil)
	must(t, err)
	if !reflect.DeepEqual(again.Parts, first.Parts) {
		t.Fatalf("again:\n %+v\nfirst:\n %+v", again.Parts, first.Parts)
	}

	// Another digest for the same file.
	other := strings.Repeat("f", 64)
	if _, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/p", SHA256: other}, nil); !errors.Is(err, ErrInvalidRequest) ||
		!strings.Contains(err.Error(), "sha256") {
		t.Fatalf("another digest: %v", err)
	}
	// The file rewritten with rows of the first span only: one of its
	// entries lies outside the spans.
	writePatch(t, dir, "patch/p", false, "", []string{"k00011", "k00013"})
	if _, err := d.ReplaceSpans(ctx, []Span{keySpan(10, 14)}, Replacement{Path: "patch/p"}, nil); !errors.Is(err, ErrInvalidRequest) ||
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
	first, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "p"}, nil)
	must(t, err)
	if len(first.Parts) != 1 || first.Parts[0].Sliced() {
		t.Fatalf("the first call's entries: %+v", first.Parts)
	}
	d = reopenReplaced(t, dir, d, first)
	defer d.Close()

	again, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "p"}, nil)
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
	if _, err := d.ReplaceSpans(ctx, gap, Replacement{Path: "p"}, nil); !errors.Is(err, ErrInvalidRequest) ||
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
	got, err := d.ReplaceSpans(ctx, spans, Replacement{Path: "patch/empty"}, nil)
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

	got, err := d.ReplaceSpans(ctx, []Span{keySpan(60, 70)}, Replacement{}, nil)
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
		_, err := d.ReplaceSpans(caller, []Span{keySpan(10, 12)}, Replacement{Path: "patch/p"}, nil)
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

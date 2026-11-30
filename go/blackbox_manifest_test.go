// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet_test

// Hand-written manifests with sliced entries (proposal 0002, Conformance):
// the valid shapes, read against the source rows, and the refusals with the
// codes the specification names.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// bbFixture is a dataset root holding three part files whose rows are known.
type bbFixture struct {
	root  string
	files map[string][]bbRow
	info  map[string]seekparquet.PartEntry
}

// bbNewFixture writes:
//   - u.parquet: unique keys k00..k19, 3-row pages and 7-row row groups,
//     so that cuts land inside pages and row groups;
//   - v.parquet: unique keys k05a, k05b, k12a, which fall between u's keys;
//   - r.parquet: repeated keys g0×2 g1×3 g2×1 g3×3 g4×2, 2-row pages and
//     4-row row groups (written for a non-unique key declaration).
func bbNewFixture(t *testing.T) *bbFixture {
	t.Helper()
	f := &bbFixture{root: t.TempDir(), files: map[string][]bbRow{}, info: map[string]seekparquet.PartEntry{}}
	var u []bbRow
	for i := range 20 {
		u = append(u, bbRow{Key: fmt.Sprintf("k%02d", i), N: int64(100 + i)})
	}
	v := []bbRow{{"k05a", 500}, {"k05b", 501}, {"k12a", 502}}
	var r []bbRow
	n := int64(900)
	for g, size := range []int{2, 3, 1, 3, 2} {
		for range size {
			r = append(r, bbRow{Key: fmt.Sprintf("g%d", g), N: n})
			n++
		}
	}
	for _, x := range []struct {
		path   string
		rows   []bbRow
		unique bool
		g      bbGeometry
	}{
		{"data/u.parquet", u, true, bbGeometry{PageRows: 3, RowGroupRows: 7}},
		{"data/v.parquet", v, true, bbGeometry{PageRows: 3, RowGroupRows: 7}},
		{"data/r.parquet", r, false, bbGeometry{PageRows: 2, RowGroupRows: 4}},
	} {
		f.info[x.path] = bbWritePart(t, f.root, x.path, x.rows, x.unique, x.g)
		f.files[x.path] = x.rows
	}
	return f
}

// bbEntry is a hand-written part entry: json members exactly as given.
type bbEntry map[string]any

// slice is the sliced entry of path's rows first to first+rows, with
// exact bounds, file size and row count.
func (f *bbFixture) slice(path string, first, rows int) bbEntry {
	src := f.files[path]
	return bbEntry{
		"path":           path,
		"rows":           rows,
		"bytes":          f.info[path].File.Bytes,
		"first_row":      first,
		"file_rows":      len(src),
		"min_key_base64": base64.StdEncoding.EncodeToString([]byte(src[first].Key)),
		"max_key_base64": base64.StdEncoding.EncodeToString([]byte(src[first+rows-1].Key)),
	}
}

// whole is the unsliced entry of path.
func (f *bbFixture) whole(path string) bbEntry {
	e := f.slice(path, 0, len(f.files[path]))
	delete(e, "first_row")
	delete(e, "file_rows")
	return e
}

func (e bbEntry) with(k string, v any) bbEntry {
	out := bbEntry{}
	for a, b := range e {
		out[a] = b
	}
	if v == nil {
		delete(out, k)
	} else {
		out[k] = v
	}
	return out
}

func bbB64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func (f *bbFixture) sha(path string) string {
	raw, err := os.ReadFile(filepath.Join(f.root, filepath.FromSlash(path)))
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// manifest writes a hand-written manifest and returns its name.
func (f *bbFixture) manifest(t *testing.T, name string, revision int, unique bool, entries ...bbEntry) string {
	t.Helper()
	if entries == nil {
		entries = []bbEntry{}
	}
	raw, err := json.Marshal(map[string]any{
		"format":         "seekparquet",
		"format_version": 0,
		"draft_revision": revision,
		"schema_id":      bbSchemaID,
		"key":            map[string]any{"column": "key", "unique": unique},
		"parts":          entries,
	})
	if err != nil {
		t.Fatal(err)
	}
	bbWriteFile(t, f.root, name, raw)
	return name
}

// rowsOf is the model of a list of (path, first, rows) selections.
func (f *bbFixture) rowsOf(sel ...any) []bbRow {
	var out []bbRow
	for i := 0; i < len(sel); i += 3 {
		src := f.files[sel[i].(string)]
		first, n := sel[i+1].(int), sel[i+2].(int)
		out = append(out, src[first:first+n]...)
	}
	return out
}

// bbCheckDataset reads a valid dataset every public way and compares with
// the model.
func bbCheckDataset(t *testing.T, root, name string, rows []bbRow, desc string) {
	t.Helper()
	ctx := context.Background()
	d, err := seekparquet.OpenDir(ctx, root, seekparquet.OpenOptions{ManifestPath: name})
	if err != nil {
		t.Fatalf("%s: open: %v", desc, err)
	}
	defer d.Close()
	bbCompareRows(t, desc+": full scan", bbScanAll(t, d), rows, bbAll(rows))
	if err := d.Verify(ctx, nil); err != nil {
		t.Errorf("%s: Verify: %v", desc, err)
	}
	rep, err := seekparquet.ValidateDir(ctx, root, seekparquet.ValidateOptions{ManifestPath: name})
	if err != nil {
		t.Fatalf("%s: validate: %v", desc, err)
	}
	for _, l := range rep.Levels {
		if l.Result != seekparquet.ResultComplete {
			t.Errorf("%s: validate level %s: %s %v %s", desc, l.Level, l.Result, l.Failure, l.Reason)
		}
	}
	// Every range of one to three rows' worth of keys, and each key's lookup.
	keys := map[string]bool{}
	for _, r := range rows {
		keys[r.Key] = true
	}
	for _, s := range []seekparquet.Span{{}, {Start: []byte("k03")}, {Start: []byte("k04"), End: []byte("k13")},
		seekparquet.PrefixSpan([]byte("k1")), seekparquet.PrefixSpan([]byte("k05")), seekparquet.PrefixSpan([]byte("g")),
		{Start: []byte("g1"), StartExclusive: true, End: []byte("g4")}} {
		for limit := 1; limit <= 4; limit++ {
			var cur *seekparquet.Cursor
			for page := 0; page < 40; page++ {
				got, err := d.Rows(ctx, seekparquet.Query{Selection: seekparquet.Selection{Span: s, Cursor: cur}, Limit: int64(limit), Columns: []string{"n"}}, nil)
				if err != nil {
					t.Fatalf("%s: rows: %v", desc, err)
				}
				bbCompareRows(t, fmt.Sprintf("%s: range %s limit %d page %d", desc, bbSpansString([]seekparquet.Span{s}), limit, page), got, rows, bbRange(rows, s, cur, limit))
				if len(got) < limit {
					break
				}
				cur = got[len(got)-1].Cursor()
			}
		}
		plan, err := d.Plan(ctx, []seekparquet.Selection{{Span: s}}, nil, nil)
		if err != nil {
			t.Fatalf("%s: plan: %v", desc, err)
		}
		want := bbRange(rows, s, nil, 0)
		if n, exact := plan.Count(); !exact || n != int64(len(want)) {
			t.Errorf("%s: plan %s count %d exact %t, want %d", desc, bbSpansString([]seekparquet.Span{s}), n, exact, len(want))
		}
		res := bbFold(t, ctx, d, plan.InputRowSpans(), rows)
		if res[0].Status != seekparquet.FoldExact || res[0].Value.count != int64(len(want)) || res[0].Value.bad != 0 {
			t.Errorf("%s: fold %s: %v %+v, want %d rows", desc, bbSpansString([]seekparquet.Span{s}), res[0].Status, res[0].Value, len(want))
		}
	}
	for _, k := range []string{"k00", "k02", "k03", "k05a", "k09", "k12", "k12a", "k19", "g0", "g1", "g3", "g4", "zz"} {
		got, err := d.Get(ctx, []byte(k), nil, "n")
		if err != nil {
			t.Fatalf("%s: get %q: %v", desc, k, err)
		}
		bbCompareRows(t, fmt.Sprintf("%s: get %q", desc, k), got, rows, bbRange(rows, seekparquet.KeySpan([]byte(k)), nil, 0))
	}
	for _, p := range []string{"", "k", "k0", "k1", "g"} {
		for limit := 1; limit <= 3; limit++ {
			q := seekparquet.ListQuery{Prefix: []byte(p), Delimiter: '0', Limit: limit, Columns: []string{"n"}}
			for page := 0; page < 40; page++ {
				got, err := d.List(ctx, q, nil)
				if err != nil {
					t.Fatalf("%s: list: %v", desc, err)
				}
				want := bbList(rows, q)
				if len(got) != len(want) {
					t.Errorf("%s: list %q limit %d page %d: %d entries, want %d", desc, p, limit, page, len(got), len(want))
					break
				}
				for i := range got {
					if string(got[i].Bytes()) != want[i].Prefix && (got[i].Row == nil || string(got[i].Row.Key) != rows[want[i].Row].Key || bbN(got[i].Row) != rows[want[i].Row].N) {
						t.Errorf("%s: list %q limit %d page %d entry %d: %q, want %+v", desc, p, limit, page, i, got[i].Bytes(), want[i])
					}
					if a, ok := got[i].Rows.Start.Ordinal(); ok && a != int64(want[i].Rows[0]) {
						t.Errorf("%s: list %q entry %d start ordinal %d, want %d", desc, p, i, a, want[i].Rows[0])
					}
				}
				if len(got) < limit {
					break
				}
				q.Cursor = got[len(got)-1].Cursor()
			}
		}
	}
}

func TestBlackboxHandWrittenValid(t *testing.T) {
	f := bbNewFixture(t)
	u, v, r := "data/u.parquet", "data/v.parquet", "data/r.parquet"
	for _, tc := range []struct {
		desc    string
		unique  bool
		entries []bbEntry
		rows    []bbRow
	}{
		{"one sliced entry, cut inside a page and a row group", true,
			[]bbEntry{f.slice(u, 4, 5)}, f.rowsOf(u, 4, 5)},
		{"one file in three entries, rows unselected at start, middle and end", true,
			[]bbEntry{f.slice(u, 1, 3), f.slice(u, 6, 4), f.slice(u, 12, 6)}, f.rowsOf(u, 1, 3, u, 6, 4, u, 12, 6)},
		{"two files whose row ranges interleave", true,
			[]bbEntry{f.slice(u, 0, 6), f.slice(v, 0, 2), f.slice(u, 6, 7), f.slice(v, 2, 1), f.slice(u, 13, 7)},
			f.rowsOf(u, 0, 6, v, 0, 2, u, 6, 7, v, 2, 1, u, 13, 7)},
		{"interleaved, entries of one path with a digest", true,
			[]bbEntry{f.slice(u, 0, 6).with("sha256", f.sha(u)), f.whole(v), f.slice(u, 13, 7).with("sha256", f.sha(u))},
			f.rowsOf(u, 0, 6, v, 0, 3, u, 13, 7)},
		{"a sliced entry that selects its whole file", true,
			[]bbEntry{f.slice(u, 0, 20)}, f.rowsOf(u, 0, 20)},
		{"a one-row sliced entry at the last row", true,
			[]bbEntry{f.slice(u, 19, 1)}, f.rowsOf(u, 19, 1)},
		{"non-unique keys, cuts on group boundaries", false,
			[]bbEntry{f.slice(r, 0, 2), f.slice(r, 5, 1), f.slice(r, 9, 2)}, f.rowsOf(r, 0, 2, r, 5, 1, r, 9, 2)},
		{"non-unique keys, middle groups", false,
			[]bbEntry{f.slice(r, 2, 7)}, f.rowsOf(r, 2, 7)},
		{"revision 2 with no sliced entry (superset of revision 1)", true,
			[]bbEntry{f.whole(u)}, f.rowsOf(u, 0, 20)},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			name := f.manifest(t, "m/valid.json", 2, tc.unique, tc.entries...)
			bbCheckDataset(t, f.root, name, tc.rows, tc.desc)
		})
	}
}

func TestBlackboxHandWrittenRefusedOnOpen(t *testing.T) {
	f := bbNewFixture(t)
	u, v, r := "data/u.parquet", "data/v.parquet", "data/r.parquet"
	ctx := context.Background()
	for _, tc := range []struct {
		desc     string
		revision int
		unique   bool
		entries  []bbEntry
	}{
		{"first_row without file_rows", 2, true, []bbEntry{f.slice(u, 2, 3).with("file_rows", nil)}},
		{"file_rows without first_row", 2, true, []bbEntry{f.slice(u, 0, 3).with("first_row", nil)}},
		{"file_rows zero", 2, true, []bbEntry{f.slice(u, 0, 3).with("file_rows", 0)}},
		{"negative first_row", 2, true, []bbEntry{f.slice(u, 0, 3).with("first_row", -1)}},
		{"a range past file_rows", 2, true, []bbEntry{f.slice(u, 15, 5).with("rows", 6)}},
		{"first_row plus rows overflows", 2, true, []bbEntry{f.slice(u, 0, 1).with("first_row", int64(1<<63-1))}},
		{"entries of one path disagree on bytes", 2, true, []bbEntry{f.slice(u, 0, 2), f.slice(u, 5, 2).with("bytes", f.info[u].File.Bytes+1)}},
		{"entries of one path disagree on file_rows", 2, true, []bbEntry{f.slice(u, 0, 2), f.slice(u, 5, 2).with("file_rows", 21)}},
		{"entries of one path disagree on sha256", 2, true, []bbEntry{f.slice(u, 0, 2).with("sha256", f.sha(u)), f.slice(u, 5, 2).with("sha256", f.sha(v))}},
		{"sha256 present in one entry of a path only", 2, true, []bbEntry{f.slice(u, 0, 2).with("sha256", f.sha(u)), f.slice(u, 5, 2)}},
		// Bounds are written ascending so that only the row ranges are at fault.
		{"overlapping row ranges of one path", 2, true, []bbEntry{f.slice(u, 0, 5), f.slice(u, 4, 3).with("min_key_base64", bbB64("k05")).with("max_key_base64", bbB64("k07"))}},
		{"descending row ranges of one path", 2, true, []bbEntry{
			f.slice(u, 10, 2).with("min_key_base64", bbB64("k00")).with("max_key_base64", bbB64("k01")),
			f.slice(u, 0, 2).with("min_key_base64", bbB64("k10")).with("max_key_base64", bbB64("k11"))}},
		{"a path both sliced and not sliced", 2, true, []bbEntry{f.whole(u), f.slice(u, 0, 1).with("min_key_base64", bbB64("z0")).with("max_key_base64", bbB64("z0"))}},
		{"a path both sliced and not sliced, sliced first", 2, true, []bbEntry{f.slice(u, 0, 1).with("min_key_base64", bbB64("a0")).with("max_key_base64", bbB64("a0")), f.whole(u)}},
		{"two unsliced entries of one path", 2, true, []bbEntry{f.whole(v), f.whole(v).with("min_key_base64", bbB64("z0")).with("max_key_base64", bbB64("z1"))}},
		{"bounds out of order across entries", 2, true, []bbEntry{f.slice(v, 0, 2), f.slice(u, 0, 3)}},
		{"equal bounds across entries split a group", 2, false, []bbEntry{f.slice(r, 0, 3), f.slice(r, 3, 2)}},
		{"revision 1 with first_row and file_rows", 1, true, []bbEntry{f.slice(u, 0, 20)}},
		{"revision 1 with a sliced entry", 1, true, []bbEntry{f.slice(u, 2, 3)}},
		{"revision 1 with file_rows only", 1, true, []bbEntry{f.whole(u).with("file_rows", 20)}},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			name := f.manifest(t, "m/refused.json", tc.revision, tc.unique, tc.entries...)
			_, err := seekparquet.OpenDir(ctx, f.root, seekparquet.OpenOptions{ManifestPath: name})
			if code := seekparquet.RefusalCodeOf(err); code != seekparquet.CodeInvalidManifest {
				t.Errorf("open: code %q (%v), want invalid_manifest", code, err)
			}
			raw, _ := os.ReadFile(filepath.Join(f.root, name))
			_, err = seekparquet.ParseManifest(raw, seekparquet.Limits{})
			if code := seekparquet.RefusalCodeOf(err); code != seekparquet.CodeInvalidManifest {
				t.Errorf("ParseManifest: code %q (%v), want invalid_manifest", code, err)
			}
			rep, err := seekparquet.ValidateDir(ctx, f.root, seekparquet.ValidateOptions{Level: seekparquet.LevelStructural, ManifestPath: name})
			if err != nil {
				t.Fatalf("validate: %v", err)
			}
			if l, _ := rep.Level(seekparquet.LevelStructural); l.Result != seekparquet.ResultFailed || l.Failure == nil || l.Failure.Code != seekparquet.CodeInvalidManifest {
				t.Errorf("validate structural: %s %v, want failed invalid_manifest", l.Result, l.Failure)
			}
		})
	}
}

func TestBlackboxHandWrittenRefusedOnRead(t *testing.T) {
	f := bbNewFixture(t)
	u, r := "data/u.parquet", "data/r.parquet"
	ctx := context.Background()
	for _, tc := range []struct {
		desc    string
		unique  bool
		entries []bbEntry
		code    seekparquet.RefusalCode
		// scanMay is set where the key that breaks PART-8 lies in a page a
		// scan of the entry does not decode: CHECK-2 asks for the check
		// "with the keys it decodes", so a scan may return the rows.
		scanMay bool
	}{
		{"min bound is not the first selected key", true, []bbEntry{f.slice(u, 3, 4).with("min_key_base64", bbB64("k02"))}, seekparquet.CodeBoundsMismatch, false},
		{"min bound between the unselected and the first selected key", true, []bbEntry{f.slice(u, 3, 4).with("min_key_base64", bbB64("k02z"))}, seekparquet.CodeBoundsMismatch, false},
		{"max bound is the next unselected key", true, []bbEntry{f.slice(u, 3, 4).with("max_key_base64", bbB64("k07"))}, seekparquet.CodeBoundsMismatch, false},
		{"max bound short of the last selected key", true, []bbEntry{f.slice(u, 3, 4).with("max_key_base64", bbB64("k05z"))}, seekparquet.CodeBoundsMismatch, false},
		{"second entry's bounds wrong", true, []bbEntry{f.slice(u, 0, 3), f.slice(u, 8, 4).with("max_key_base64", bbB64("k10"))}, seekparquet.CodeBoundsMismatch, false},
		{"cut inside a group at the start (PART-8)", false, []bbEntry{f.slice(r, 1, 4)}, seekparquet.CodeBoundsMismatch, false},
		{"cut inside a group at the end, next key in the next row group (PART-8)", false, []bbEntry{f.slice(r, 2, 2)}, seekparquet.CodeBoundsMismatch, true},
		{"cut inside a group at the end, next key in the next row group, second cut (PART-8)", false, []bbEntry{f.slice(r, 6, 2)}, seekparquet.CodeBoundsMismatch, true},
		{"cut inside a group at the end, next key in the same page (PART-8)", false, []bbEntry{f.slice(r, 5, 2)}, seekparquet.CodeBoundsMismatch, false},
		{"footer row count differs from file_rows", true, []bbEntry{f.slice(u, 0, 5).with("file_rows", 21)}, seekparquet.CodePartMismatch, false},
		{"footer row count differs from file_rows, whole range", true, []bbEntry{f.slice(u, 0, 19).with("file_rows", 19)}, seekparquet.CodePartMismatch, false},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			name := f.manifest(t, "m/read.json", 2, tc.unique, tc.entries...)
			d, err := seekparquet.OpenDir(ctx, f.root, seekparquet.OpenOptions{ManifestPath: name})
			if err != nil {
				t.Fatalf("open: %v (the fault is in the part, opening reads no part)", err)
			}
			defer d.Close()
			err = d.Scan(ctx, seekparquet.Query{}, nil, func(*seekparquet.Batch) error { return nil })
			if code := seekparquet.RefusalCodeOf(err); code != tc.code && !(tc.scanMay && err == nil) {
				t.Errorf("full scan: code %q (%v), want %s", code, err, tc.code)
			} else if err == nil {
				t.Logf("full scan returned the entry's rows without checking the key after its end (CHECK-2 permits this)")
			}
			d2, err := seekparquet.OpenDir(ctx, f.root, seekparquet.OpenOptions{ManifestPath: name})
			if err != nil {
				t.Fatal(err)
			}
			defer d2.Close()
			if code := seekparquet.RefusalCodeOf(d2.Verify(ctx, nil)); code != tc.code {
				t.Errorf("Verify: code %q, want %s", code, tc.code)
			}
			rep, err := seekparquet.ValidateDir(ctx, f.root, seekparquet.ValidateOptions{Level: seekparquet.LevelProfile, ManifestPath: name})
			if err != nil {
				t.Fatalf("validate: %v", err)
			}
			if rep.Result() != seekparquet.ResultFailed {
				t.Errorf("validate profile: %s, want failed %s", rep.Result(), tc.code)
			}
			for _, l := range rep.Levels {
				if l.Result == seekparquet.ResultFailed && (l.Failure == nil || l.Failure.Code != tc.code) {
					t.Errorf("validate %s: failed with %v, want %s", l.Level, l.Failure, tc.code)
				}
			}
		})
	}
}

// TestBlackboxReplaceSpansRequests checks the requests ReplaceSpans must
// refuse as invalid (its documentation), and that a refused request leaves
// the dataset readable.
func TestBlackboxReplaceSpansRequests(t *testing.T) {
	f := bbNewFixture(t)
	ctx := context.Background()
	name := f.manifest(t, "m/base.json", 1, true, f.whole("data/u.parquet"))
	d := bbOpen(t, f.root, name)
	// A part of keys k05a, k05b, k12a.
	part := "data/v.parquet"
	for _, tc := range []struct {
		desc  string
		spans []seekparquet.Span
		part  string
	}{
		{"no spans", nil, part},
		{"spans out of order", []seekparquet.Span{seekparquet.PrefixSpan([]byte("k1")), seekparquet.PrefixSpan([]byte("k0"))}, part},
		{"spans overlap", []seekparquet.Span{{Start: []byte("k0"), End: []byte("k13")}, {Start: []byte("k12"), End: []byte("k2")}}, part},
		{"a span that selects no key", []seekparquet.Span{{Start: []byte("k1"), End: []byte("k1")}}, part},
		{"a part row outside every span", []seekparquet.Span{seekparquet.PrefixSpan([]byte("k05"))}, part},
		{"an invalid part path", []seekparquet.Span{{}}, "../v.parquet"},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			_, err := d.ReplaceSpans(ctx, tc.spans, seekparquet.Replacement{Path: tc.part}, nil)
			if !errors.Is(err, seekparquet.ErrInvalidRequest) {
				t.Errorf("err %v, want ErrInvalidRequest", err)
			}
		})
	}
	// A part the manifest names may replace the rows of all its entries,
	// itself among them: the entry comes back as it was.
	same, err := d.ReplaceSpans(ctx, []seekparquet.Span{{}}, seekparquet.Replacement{Path: "data/u.parquet"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(same.Parts) != 1 || !reflect.DeepEqual(same.Parts[0], d.Metadata().Parts[0]) {
		t.Fatalf("replacing a part with itself: %+v", same.Parts)
	}
	// A valid request after the refusals: two spans, rows inserted where
	// there were none and where there were.
	m, err := d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("k05")), {Start: []byte("k12"), End: []byte("k13")}}, seekparquet.Replacement{Path: part}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bbWriteManifest(t, f.root, "m/next.json", m)
	u := f.files["data/u.parquet"]
	var want []bbRow
	want = append(want, u[:5]...)
	want = append(want, f.files[part][:2]...)
	want = append(want, u[6:12]...)
	want = append(want, f.files[part][2])
	want = append(want, u[13:]...)
	bbCheckDataset(t, f.root, "m/next.json", want, "replace k05 and [k12,k13)")
}

// TestValidateDigestWalksEntries: the digest level of a manifest whose
// entries declare no digest allocates as many times beyond parsing it for
// many entries as for few, within the parser's own variation of a few
// allocations: it collects nothing of the entries to skip them. The race
// detector varies the parser's allocations further.
func TestValidateDigestWalksEntries(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts vary under the race detector")
	}
	ctx := context.Background()
	beyondParsing := func(n int) float64 {
		m := seekparquet.Manifest{Key: seekparquet.Key{Column: "key", Unique: true}, SchemaID: "s",
			Version: seekparquet.Version{FormatVersion: seekparquet.FormatVersion, DraftRevision: seekparquet.DraftRevision}}
		for i := range n {
			key := fmt.Appendf(nil, "k%05d", i)
			m.Parts = append(m.Parts, seekparquet.PartEntry{File: seekparquet.PartFile{Path: fmt.Sprintf("data/p%05d.parquet", i), Rows: 1, Bytes: 1},
				Rows: 1, MinKey: key, MaxKey: key})
		}
		raw, err := seekparquet.MarshalManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), raw, 0o644); err != nil {
			t.Fatal(err)
		}

		opt := seekparquet.ValidateOptions{Level: seekparquet.LevelDigest, Limits: seekparquet.Limits{Parts: n}}
		validating := testing.AllocsPerRun(5, func() {
			if report, err := seekparquet.ValidateDir(ctx, dir, opt); err != nil || report.Result() != seekparquet.ResultComplete {
				t.Fatalf("%v: %+v", err, report)
			}
		})
		parsing := testing.AllocsPerRun(5, func() {
			if _, err := seekparquet.ParseManifest(raw, opt.Limits); err != nil {
				t.Fatal(err)
			}
		})
		return validating - parsing
	}
	if few, many := beyondParsing(100), beyondParsing(3200); many > few+4 {
		t.Fatalf("beyond parsing the manifest, %v allocations for 100 entries and %v for 3200", few, many)
	}
}

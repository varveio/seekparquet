// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet_test

// Chains of Dataset.ReplaceSpans checked against a model of the rows,
// through every public read, at every version.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// bbUniverse is every key a chain may use, in order: one to three
// slash-separated segments, and the same with a trailing slash, so that
// listings meet common prefixes, exact rows and rows.
func bbUniverse() []string {
	var keys []string
	for _, a := range []string{"a", "b", "c", "d"} {
		keys = append(keys, a, a+"/")
		for _, b := range []string{"0", "1", "2", "3", "4", "5"} {
			keys = append(keys, a+"/"+b, a+"/"+b+"/")
			for _, c := range []string{"p", "q", "r"} {
				keys = append(keys, a+"/"+b+"/"+c)
			}
		}
	}
	slices.Sort(keys)
	return keys
}

var bbPrefixes = []string{"", "a", "a/", "b/3/", "c/1", "d/2/p", "b/", "c/5/", "e"}

type bbVersion struct {
	name string
	rows []bbRow
	m    seekparquet.Manifest
}

type bbChain struct {
	t        *testing.T
	root     string
	unique   bool
	geom     bbGeometry
	rng      *rand.Rand
	universe []string
	files    map[string][]bbRow
	versions []bbVersion
	nextN    int64
	nextPart int
}

func (c *bbChain) groupSize() int {
	if c.unique {
		return 1
	}
	return 1 + c.rng.IntN(3)
}

// rowsFor makes rows for keys, a group of one or more rows per key.
func (c *bbChain) rowsFor(keys []string) []bbRow {
	var rows []bbRow
	for _, k := range keys {
		for range c.groupSize() {
			c.nextN++
			rows = append(rows, bbRow{Key: k, N: c.nextN*7 + 3})
		}
	}
	return rows
}

func (c *bbChain) writePart(path string, rows []bbRow) seekparquet.PartEntry {
	p := bbWritePart(c.t, c.root, path, rows, c.unique, c.geom)
	c.files[path] = slices.Clone(rows)
	return p
}

// base writes a dataset of parts whole and unsliced, split at group
// boundaries, and its revision 1 manifest.
func (c *bbChain) base(parts int) {
	var keys []string
	for _, k := range c.universe {
		if c.rng.IntN(10) < 6 {
			keys = append(keys, k)
		}
	}
	rows := c.rowsFor(keys)
	m := seekparquet.Manifest{
		Key:      seekparquet.Key{Column: "key", Unique: c.unique},
		Version:  seekparquet.Version{FormatVersion: 0, DraftRevision: 1},
		SchemaID: bbSchemaID,
	}
	var groups []int // the index of each group's first row
	for i := range rows {
		if i == 0 || rows[i].Key != rows[i-1].Key {
			groups = append(groups, i)
		}
	}
	per := (len(groups) + parts - 1) / parts
	for p := 0; p*per < len(groups); p++ {
		i, j := groups[p*per], len(rows)
		if (p+1)*per < len(groups) {
			j = groups[(p+1)*per]
		}
		m.Parts = append(m.Parts, c.writePart(fmt.Sprintf("data/base-%d.parquet", p), rows[i:j]))
	}
	name := "versions/v000.json"
	bbWriteManifest(c.t, c.root, name, m)
	c.versions = append(c.versions, bbVersion{name: name, rows: rows, m: m})
}

func (c *bbChain) randKey() string { return c.universe[c.rng.IntN(len(c.universe))] }

// randSpan is a span of one of the shapes a caller writes.
func (c *bbChain) randSpan() seekparquet.Span {
	switch c.rng.IntN(10) {
	case 0:
		return seekparquet.Span{}
	case 1, 2, 3:
		return seekparquet.PrefixSpan([]byte(bbPrefixes[1+c.rng.IntN(len(bbPrefixes)-1)]))
	case 4, 5:
		return seekparquet.KeySpan([]byte(c.randKey()))
	default:
		a, b := c.randKey(), c.randKey()
		if a > b {
			a, b = b, a
		}
		s := seekparquet.Span{Start: []byte(a), StartExclusive: c.rng.IntN(3) == 0, End: []byte(b)}
		switch c.rng.IntN(5) {
		case 0:
			s.Start = nil
			s.StartExclusive = false
		case 1:
			s.End = nil
		}
		return s
	}
}

// replaceSpans is one to three ascending, non-overlapping spans that each
// select some keys.
func (c *bbChain) replaceSpans() ([]seekparquet.Span, []bbInterval) {
	type cand struct {
		s  seekparquet.Span
		iv bbInterval
	}
	var cands []cand
	for range 1 + c.rng.IntN(4) {
		s := c.randSpan()
		iv := bbSpanInterval(s)
		if iv.Hi != nil && bytes.Compare(iv.Lo, iv.Hi) >= 0 {
			continue
		}
		cands = append(cands, cand{s, iv})
	}
	slices.SortFunc(cands, func(a, b cand) int { return bytes.Compare(a.iv.Lo, b.iv.Lo) })
	var spans []seekparquet.Span
	var ivs []bbInterval
	for _, x := range cands {
		if n := len(ivs); n > 0 && (ivs[n-1].Hi == nil || bytes.Compare(ivs[n-1].Hi, x.iv.Lo) > 0) {
			continue
		}
		spans = append(spans, x.s)
		ivs = append(ivs, x.iv)
	}
	if len(spans) == 0 {
		s := seekparquet.KeySpan([]byte(c.randKey()))
		return []seekparquet.Span{s}, []bbInterval{bbSpanInterval(s)}
	}
	return spans, ivs
}

func bbInAny(ivs []bbInterval, key string) bool {
	for _, iv := range ivs {
		if iv.contains(key) {
			return true
		}
	}
	return false
}

// step applies one ReplaceSpans and checks the new version.
func (c *bbChain) step(ctx context.Context) {
	t := c.t
	prev := c.versions[len(c.versions)-1]
	d := bbOpen(t, c.root, prev.name)
	spans, ivs := c.replaceSpans()

	var keys []string
	density := []int{0, 3, 7, 10}[c.rng.IntN(4)]
	for _, k := range c.universe {
		if bbInAny(ivs, k) && c.rng.IntN(10) < density {
			keys = append(keys, k)
		}
	}
	repl := c.rowsFor(keys)
	part := ""
	if len(repl) > 0 {
		c.nextPart++
		part = fmt.Sprintf("data/r%03d.parquet", c.nextPart)
		c.writePart(part, repl)
	}

	var rows []bbRow
	for _, r := range prev.rows {
		if !bbInAny(ivs, r.Key) {
			rows = append(rows, r)
		}
	}
	rows = append(rows, repl...)
	slices.SortStableFunc(rows, func(a, b bbRow) int { return bytes.Compare([]byte(a.Key), []byte(b.Key)) })

	desc := fmt.Sprintf("step %d: spans %s, part %q (%d rows)", len(c.versions), bbSpansString(spans), part, len(repl))
	m, err := d.ReplaceSpans(ctx, spans, seekparquet.Replacement{Path: part}, nil)
	if err != nil {
		t.Fatalf("%s: ReplaceSpans: %v", desc, err)
	}
	c.checkManifest(desc, prev.m, m, rows)
	name := fmt.Sprintf("versions/v%03d.json", len(c.versions))
	bbWriteManifest(t, c.root, name, m)
	c.versions = append(c.versions, bbVersion{name: name, rows: rows, m: m})
	c.checkReads(ctx, desc, name, rows)
	// Every earlier manifest still opens and returns its own rows.
	for _, v := range c.versions[:len(c.versions)-1] {
		got := bbScanAll(t, bbOpen(t, c.root, v.name))
		bbCompareRows(t, desc+": earlier "+v.name, got, v.rows, bbAll(v.rows))
	}
}

func bbSpansString(spans []seekparquet.Span) string {
	var b bytes.Buffer
	for i, s := range spans {
		if i > 0 {
			b.WriteString(" ")
		}
		fmt.Fprintf(&b, "{prefix %q start %q excl %t end %q nilEnd %t}", s.Prefix, s.Start, s.StartExclusive, s.End, s.End == nil)
	}
	return b.String()
}

// checkManifest checks the properties every version's manifest has, and
// that its entries select exactly the model's rows.
func (c *bbChain) checkManifest(desc string, prev, m seekparquet.Manifest, rows []bbRow) {
	t := c.t
	if m.Key != prev.Key || m.SchemaID != prev.SchemaID {
		t.Errorf("%s: key or schema id changed: %+v %q", desc, m.Key, m.SchemaID)
	}
	sliced := false
	var total int64
	type fileState struct {
		sliced, whole      bool
		bytes, fileRows    int64
		sha                string
		lastEnd            int64
		entries, lastIndex int
	}
	files := map[string]*fileState{}
	pos := 0
	for i, p := range m.Parts {
		total += p.Rows
		src, ok := c.files[p.File.Path]
		if !ok {
			t.Errorf("%s: entry %d names unknown file %q", desc, i, p.File.Path)
			continue
		}
		fi, err := os.Stat(filepath.Join(c.root, filepath.FromSlash(p.File.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if p.File.Bytes != fi.Size() {
			t.Errorf("%s: entry %d bytes %d, file has %d", desc, i, p.File.Bytes, fi.Size())
		}
		if p.File.SHA256 != "" {
			raw, _ := os.ReadFile(filepath.Join(c.root, filepath.FromSlash(p.File.Path)))
			sum := sha256.Sum256(raw)
			if p.File.SHA256 != hex.EncodeToString(sum[:]) {
				t.Errorf("%s: entry %d sha256 is not the file's", desc, i)
			}
		}
		first, n := p.FirstRow, p.Rows
		if p.File.Rows != int64(len(src)) {
			t.Errorf("%s: entry %d file_rows %d, file has %d", desc, i, p.File.Rows, len(src))
		}
		if p.Sliced() {
			sliced = true
		} else if p.Rows != int64(len(src)) || p.FirstRow != 0 {
			t.Errorf("%s: unsliced entry %d rows %d first %d, file has %d", desc, i, p.Rows, p.FirstRow, len(src))
		}
		if n < 1 || first+n > int64(len(src)) {
			t.Errorf("%s: entry %d range %d+%d outside file of %d", desc, i, first, n, len(src))
			continue
		}
		sel := src[first : first+n]
		if pos+len(sel) > len(rows) || !slices.Equal(sel, rows[pos:pos+len(sel)]) {
			t.Errorf("%s: entry %d (%s rows %d+%d) does not select the model's rows at %d", desc, i, p.File.Path, first, n, pos)
		}
		pos += len(sel)
		if string(p.MinKey) != sel[0].Key || string(p.MaxKey) != sel[len(sel)-1].Key {
			t.Errorf("%s: entry %d bounds %q..%q, selected rows %q..%q", desc, i, p.MinKey, p.MaxKey, sel[0].Key, sel[len(sel)-1].Key)
		}
		// PART-8: the cut does not divide a group of the file.
		if first > 0 && src[first-1].Key >= sel[0].Key {
			t.Errorf("%s: entry %d starts inside a group", desc, i)
		}
		if end := first + n; end < int64(len(src)) && src[end].Key <= sel[len(sel)-1].Key {
			t.Errorf("%s: entry %d ends inside a group", desc, i)
		}
		if i > 0 && bytes.Compare(m.Parts[i-1].MaxKey, p.MinKey) >= 0 {
			t.Errorf("%s: entries %d and %d out of order", desc, i-1, i)
		}
		fs := files[p.File.Path]
		if fs == nil {
			fs = &fileState{bytes: p.File.Bytes, fileRows: p.File.Rows, sha: p.File.SHA256, lastEnd: -1, lastIndex: -10}
			files[p.File.Path] = fs
		} else {
			if fs.bytes != p.File.Bytes || fs.fileRows != p.File.Rows || fs.sha != p.File.SHA256 {
				t.Errorf("%s: entries of %s disagree on bytes, file_rows or sha256", desc, p.File.Path)
			}
			if first < fs.lastEnd {
				t.Errorf("%s: entries of %s overlap or descend", desc, p.File.Path)
			}
			if first == fs.lastEnd && fs.lastIndex == i-1 {
				t.Errorf("%s: entries %d and %d of %s are adjacent row ranges, not joined", desc, i-1, i, p.File.Path)
			}
		}
		if p.Sliced() {
			fs.sliced = true
		} else {
			fs.whole = true
		}
		fs.entries++
		fs.lastEnd = first + n
		fs.lastIndex = i
	}
	if pos != len(rows) || total != int64(len(rows)) {
		t.Errorf("%s: entries select %d rows (sum of rows %d), model has %d", desc, pos, total, len(rows))
	}
	for path, fs := range files {
		if fs.sliced && fs.whole {
			t.Errorf("%s: %s is both sliced and unsliced", desc, path)
		}
		if fs.entries == 1 && fs.sliced && fs.lastEnd == fs.fileRows {
			for _, p := range m.Parts {
				if p.File.Path == path && p.FirstRow == 0 {
					t.Errorf("%s: the only entry of %s selects the whole file but is sliced", desc, path)
				}
			}
		}
	}
	want := prev.Version
	if sliced {
		want = seekparquet.Version{FormatVersion: 0, DraftRevision: 2}
	}
	if m.Version != want {
		t.Errorf("%s: version %+v, want %+v", desc, m.Version, want)
	}
}

// bbScanAll is every row of d, with n, by a streaming scan.
func bbScanAll(t testing.TB, d *seekparquet.Dataset) []seekparquet.Row {
	t.Helper()
	var got []seekparquet.Row
	err := d.Scan(context.Background(), seekparquet.Query{Columns: []string{"n"}}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			got = append(got, b.Row(i))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	return got
}

// bbAll is the index of every model row.
func bbAll(rows []bbRow) []int {
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	return idx
}

// bbCompareRows compares result rows with model rows; idx
// names the model rows expected, in order.
func bbCompareRows(t testing.TB, desc string, got []seekparquet.Row, rows []bbRow, idx []int) {
	t.Helper()
	offs := bbOffsets(rows)
	if len(got) != len(idx) {
		t.Errorf("%s: %d rows, want %d", desc, len(got), len(idx))
	}
	for i := range min(len(got), len(idx)) {
		w := rows[idx[i]]
		g := got[i]
		n, _ := g.Value("n")
		if string(g.Key) != w.Key || g.Offset != offs[idx[i]] || (len(g.Values) > 0 && n.Int64() != w.N) {
			t.Errorf("%s: row %d is (%q, %d, %v), want (%q, %d, %d)", desc, i, g.Key, g.Offset, n, w.Key, offs[idx[i]], w.N)
			return
		}
	}
}

func (c *bbChain) checkReads(ctx context.Context, desc, name string, rows []bbRow) {
	t := c.t
	d := bbOpen(t, c.root, name)

	// Full scan.
	bbCompareRows(t, desc+": full scan", bbScanAll(t, d), rows, bbAll(rows))

	// Verify, then validation at every level.
	if err := d.Verify(ctx, nil); err != nil {
		t.Errorf("%s: Verify: %v", desc, err)
	}
	for _, level := range []seekparquet.ValidationLevel{seekparquet.LevelFull, seekparquet.LevelDigest} {
		rep, err := seekparquet.ValidateDir(ctx, c.root, seekparquet.ValidateOptions{Level: level, ManifestPath: name})
		if err != nil {
			t.Errorf("%s: Validate %s: %v", desc, level, err)
			continue
		}
		for _, l := range rep.Levels {
			if l.Result != seekparquet.ResultComplete {
				t.Errorf("%s: Validate %s: level %s %s %v %s", desc, level, l.Level, l.Result, l.Failure, l.Reason)
			}
		}
		if level == seekparquet.LevelFull {
			if l, ok := rep.Level(seekparquet.LevelProfile); !ok || l.Checked.Rows < int64(len(rows)) {
				t.Errorf("%s: profile checked %d keys, fewer than the dataset's %d rows", desc, l.Checked.Rows, len(rows))
			}
		}
	}

	// Ranges, paginated by cursor, with Rows and with Scan.
	for range 6 {
		s := c.randSpan()
		limit := 1 + c.rng.IntN(7)
		var cur *seekparquet.Cursor
		for page := 0; ; page++ {
			q := seekparquet.Query{Selection: seekparquet.Selection{Span: s, Cursor: cur}, Limit: int64(limit), Columns: []string{"n"}}
			var got []seekparquet.Row
			var err error
			if page%2 == 0 {
				got, err = d.Rows(ctx, q, nil)
			} else {
				err = d.Scan(ctx, q, nil, func(b *seekparquet.Batch) error {
					for i := range b.Len() {
						got = append(got, b.Row(i))
					}
					return nil
				})
			}
			if err != nil {
				t.Fatalf("%s: range %s page %d: %v", desc, bbSpansString([]seekparquet.Span{s}), page, err)
			}
			want := bbRange(rows, s, cur, limit)
			bbCompareRows(t, fmt.Sprintf("%s: range %s limit %d page %d", desc, bbSpansString([]seekparquet.Span{s}), limit, page), got, rows, want)
			if len(got) < limit || len(want) == 0 {
				break
			}
			cur = got[len(got)-1].Cursor()
		}
	}

	// Lookups.
	for range 6 {
		k := c.randKey()
		got, err := d.Get(ctx, []byte(k), nil, "n")
		if err != nil {
			t.Fatalf("%s: Get %q: %v", desc, k, err)
		}
		bbCompareRows(t, fmt.Sprintf("%s: Get %q", desc, k), got, rows, bbRange(rows, seekparquet.KeySpan([]byte(k)), nil, 0))
	}

	// Plans: counts and scans, then folds over their row spans.
	for range 4 {
		var sels []seekparquet.Selection
		for range 1 + c.rng.IntN(2) {
			sels = append(sels, seekparquet.Selection{Span: c.randSpan()})
		}
		plan, err := d.Plan(ctx, sels, []string{"n"}, nil)
		if err != nil {
			t.Fatalf("%s: Plan: %v", desc, err)
		}
		set := map[int]bool{}
		var each [][]int
		for _, s := range sels {
			idx := bbRange(rows, s.Span, nil, 0)
			each = append(each, idx)
			for _, i := range idx {
				set[i] = true
			}
		}
		var union []int
		for i := range rows {
			if set[i] {
				union = append(union, i)
			}
		}
		pdesc := fmt.Sprintf("%s: plan %s", desc, bbSelString(sels))
		if n, exact := plan.Count(); !exact || n != int64(len(union)) {
			t.Errorf("%s: count %d exact %t, want %d", pdesc, n, exact, len(union))
		}
		var got []seekparquet.Row
		if err := plan.Scan(ctx, nil, func(b *seekparquet.Batch) error {
			for i := range b.Len() {
				got = append(got, b.Row(i))
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: scan: %v", pdesc, err)
		}
		bbCompareRows(t, pdesc+" scan", got, rows, union)

		spans := plan.InputRowSpans()
		if len(spans) != len(sels) {
			t.Errorf("%s: %d input row spans for %d selections", pdesc, len(spans), len(sels))
			continue
		}
		for i, sp := range spans {
			a, aok := sp.Start.Ordinal()
			b, bok := sp.End.Ordinal()
			if len(each[i]) > 0 && aok && bok && (a != int64(each[i][0]) || b != int64(each[i][len(each[i])-1]+1)) {
				t.Errorf("%s: selection %d ordinals [%d,%d), want [%d,%d)", pdesc, i, a, b, each[i][0], each[i][len(each[i])-1]+1)
			}
		}
		res := bbFold(t, ctx, d, spans, rows)
		for i, r := range res {
			var sum int64
			for _, j := range each[i] {
				sum += rows[j].N
			}
			if r.Status != seekparquet.FoldExact || r.Value.count != int64(len(each[i])) || r.Value.sum != sum || r.Value.bad != 0 {
				t.Errorf("%s: fold %d: %v count %d sum %d bad %d, want count %d sum %d", pdesc, i, r.Status, r.Value.count, r.Value.sum, r.Value.bad, len(each[i]), sum)
			}
		}
	}

	// Listings, with and without the list index.
	c.checkLists(ctx, desc+": list", d, rows)
	di := bbOpen(t, c.root, name)
	if _, err := di.BuildListIndex(ctx, seekparquet.ListIndexOptions{}); err != nil {
		t.Fatalf("%s: BuildListIndex: %v", desc, err)
	}
	c.checkLists(ctx, desc+": indexed list", di, rows)
}

func bbSelString(sels []seekparquet.Selection) string {
	var spans []seekparquet.Span
	for _, s := range sels {
		spans = append(spans, s.Span)
	}
	return bbSpansString(spans)
}

type bbAcc struct {
	count, sum, bad int64
}

// bbFold counts and sums n over spans, and checks each row's ordinal
// against the model: the row at ordinal o is the model's row o.
func bbFold(t testing.TB, ctx context.Context, d *seekparquet.Dataset, spans []seekparquet.RowSpan, rows []bbRow) []seekparquet.FoldResult[bbAcc] {
	t.Helper()
	f := seekparquet.Fold[bbAcc]{
		Columns: []string{"n"},
		Add: func(acc *bbAcc, b *seekparquet.ValueBatch) error {
			start, ok := b.Start().Ordinal()
			col := b.Column(0)
			for i := range b.Len() {
				acc.count++
				acc.sum += col.Int64(i)
				if o := start + int64(i); !ok || o >= int64(len(rows)) || rows[o].N != col.Int64(i) {
					acc.bad++
				}
			}
			return nil
		},
		Merge: func(into, from *bbAcc) {
			into.count += from.count
			into.sum += from.sum
			into.bad += from.bad
		},
	}
	res, err := seekparquet.FoldRows(ctx, d, spans, f, seekparquet.FoldOptions{CheckKeys: true, Workers: 2}, nil)
	if err != nil {
		t.Fatalf("FoldRows: %v", err)
	}
	return res
}

func (c *bbChain) checkLists(ctx context.Context, desc string, d *seekparquet.Dataset, rows []bbRow) {
	t := c.t
	offs := bbOffsets(rows)
	for range 6 {
		q := seekparquet.ListQuery{Prefix: []byte(bbPrefixes[c.rng.IntN(len(bbPrefixes))]), Delimiter: '/', Limit: 1 + c.rng.IntN(6), Columns: []string{"n"}}
		if c.rng.IntN(3) == 0 {
			q.End = []byte(c.randKey())
		}
		for page := 0; ; page++ {
			got, err := d.List(ctx, q, nil)
			if err != nil {
				t.Fatalf("%s %q end %q page %d: %v", desc, q.Prefix, q.End, page, err)
			}
			want := bbList(rows, q)
			ldesc := fmt.Sprintf("%s prefix %q end %q limit %d page %d", desc, q.Prefix, q.End, q.Limit, page)
			if len(got) != len(want) {
				t.Errorf("%s: %d entries, want %d", ldesc, len(got), len(want))
			}
			for i := range min(len(got), len(want)) {
				g, w := got[i], want[i]
				if w.Prefix != "" {
					if string(g.CommonPrefix) != w.Prefix || g.Row != nil {
						t.Errorf("%s: entry %d is %q/%v, want prefix %q", ldesc, i, g.CommonPrefix, g.Row, w.Prefix)
						break
					}
					if (g.Exact == nil) != (w.Row < 0) || (g.Exact != nil && (string(g.Exact.Key) != rows[w.Row].Key || g.Exact.Offset != offs[w.Row] || bbN(g.Exact) != rows[w.Row].N)) {
						t.Errorf("%s: entry %d %q exact row %v, want model row %d", ldesc, i, w.Prefix, g.Exact, w.Row)
					}
				} else if g.Row == nil || string(g.Row.Key) != rows[w.Row].Key || g.Row.Offset != offs[w.Row] || bbN(g.Row) != rows[w.Row].N {
					t.Errorf("%s: entry %d is %q/%v, want row %q n %d", ldesc, i, g.CommonPrefix, g.Row, rows[w.Row].Key, rows[w.Row].N)
					break
				}
				c.checkEntryRows(ctx, fmt.Sprintf("%s entry %d", ldesc, i), d, g.Rows, w.Rows, rows)
			}
			if len(got) < q.Limit || len(got) == 0 {
				break
			}
			q.Cursor = got[len(got)-1].Cursor()
		}
	}
}

func bbN(r *seekparquet.Row) int64 {
	v, _ := r.Value("n")
	return v.Int64()
}

// checkEntryRows checks a listing entry's row span against the model's
// candidate rows, and plans and scans it when both ends are known.
func (c *bbChain) checkEntryRows(ctx context.Context, desc string, d *seekparquet.Dataset, span seekparquet.RowSpan, want []int, rows []bbRow) {
	t := c.t
	a, aok := span.Start.Ordinal()
	b, bok := span.End.Ordinal()
	if aok && a != int64(want[0]) {
		t.Errorf("%s: start ordinal %d, want %d", desc, a, want[0])
	}
	if bok && b != int64(want[len(want)-1]+1) {
		t.Errorf("%s: end ordinal %d, want %d", desc, b, want[len(want)-1]+1)
	}
	if !aok || !bok {
		return
	}
	plan, err := d.PlanRows(ctx, []seekparquet.RowSpan{span}, []string{"n"}, nil)
	if err != nil {
		t.Fatalf("%s: PlanRows: %v", desc, err)
	}
	if n, exact := plan.Count(); exact && n != int64(len(want)) {
		t.Errorf("%s: PlanRows count %d, want %d", desc, n, len(want))
	}
	var got []seekparquet.Row
	if err := plan.Scan(ctx, nil, func(bt *seekparquet.Batch) error {
		for i := range bt.Len() {
			got = append(got, bt.Row(i))
		}
		return nil
	}); err != nil {
		t.Fatalf("%s: PlanRows scan: %v", desc, err)
	}
	bbCompareRows(t, desc+": PlanRows scan", got, rows, want)
}

func bbRunChain(t *testing.T, seed uint64, unique bool, parts int, g bbGeometry, steps int) {
	c := &bbChain{
		t:        t,
		root:     t.TempDir(),
		unique:   unique,
		geom:     g,
		rng:      rand.New(rand.NewPCG(seed, 0xb1ac)),
		universe: bbUniverse(),
		files:    map[string][]bbRow{},
	}
	ctx := context.Background()
	c.base(parts)
	c.checkReads(ctx, "base", c.versions[0].name, c.versions[0].rows)
	for range steps {
		c.step(ctx)
		if t.Failed() {
			return
		}
	}
	// Say what the chain exercised, so that a run shows sliced entries,
	// files of several entries and revision 2 manifests were reached.
	var sliced, multi, rev2 int
	for _, v := range c.versions {
		per := map[string]int{}
		for _, p := range v.m.Parts {
			per[p.File.Path]++
			if p.Sliced() {
				sliced++
			}
		}
		for _, n := range per {
			if n > 1 {
				multi++
			}
		}
		if v.m.Version.DraftRevision == 2 {
			rev2++
		}
	}
	t.Logf("%d versions: %d sliced entries, %d files with several entries, %d revision 2 manifests", len(c.versions), sliced, multi, rev2)
}

func TestBlackboxReplaceChains(t *testing.T) {
	for _, tc := range []struct {
		unique bool
		parts  int
		geom   bbGeometry
	}{
		{true, 1, bbGeometry{PageRows: 3, RowGroupRows: 10}},
		{true, 3, bbGeometry{PageRows: 2, RowGroupRows: 7}},
		{false, 1, bbGeometry{PageRows: 3, RowGroupRows: 11}},
		{false, 4, bbGeometry{PageRows: 4, RowGroupRows: 9}},
	} {
		for seed := uint64(1); seed <= 4; seed++ {
			t.Run(fmt.Sprintf("unique=%t/parts=%d/seed=%d", tc.unique, tc.parts, seed), func(t *testing.T) {
				bbRunChain(t, seed, tc.unique, tc.parts, tc.geom, 8)
			})
		}
	}
}

var _ = errors.Is

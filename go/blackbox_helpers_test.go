// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet_test

// Black-box helpers for testing row-range entries (proposal 0002) through
// the public API only. The expected answers come from a plain model: the
// dataset's rows as a sorted slice, and the rows written to each file.
// The package seekparquet_test keeps them to the public API; they share
// must (iobudget_fixture_test.go) and the PAGE-1 cursor test after
// (browse_io_test.go) with the other tests of this package.

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/write"
)

// bbSchemaID is the schema id of the parts the black-box tests write.
const bbSchemaID = "blackbox/rows/v1"

// bbRow is one source row: a key and a value that identifies the row.
type bbRow struct {
	Key string
	N   int64
}

// bbObject is a bbRow as the parts store it.
type bbObject struct {
	Key []byte `parquet:"key"`
	N   int64  `parquet:"n"`
}

// bbGeometry is the page and row-group size of the parts a test writes.
type bbGeometry struct {
	PageRows     int
	RowGroupRows int64
}

// bbWritePart writes rows, already in key order, to root/path and returns
// its manifest entry, whole and unsliced.
func bbWritePart(t testing.TB, root, path string, rows []bbRow, unique bool, g bbGeometry) seekparquet.PartEntry {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(path))
	must(t, os.MkdirAll(filepath.Dir(full), 0o755))
	f, err := os.Create(full)
	must(t, err)
	schema := parquet.SchemaOf(new(bbObject))
	w, err := write.NewPart(f, schema, write.PartOptions{
		Key:          seekparquet.Key{Column: "key", Unique: unique},
		SchemaID:     bbSchemaID,
		PageRows:     g.PageRows,
		RowGroupRows: g.RowGroupRows,
	})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	for _, r := range rows {
		obj := bbObject{Key: []byte(r.Key), N: r.N}
		if _, err := w.WriteRows([]parquet.Row{schema.Deconstruct(nil, &obj)}); err != nil {
			w.Abort()
			t.Fatal(err)
		}
	}
	p, err := w.Seal()
	must(t, err)
	p.File.Path = path
	return p
}

// bbB64 is s in base64, as a hand-written manifest spells a key.
func bbB64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// bbWriteManifest marshals m and writes it under root at name.
func bbWriteManifest(t testing.TB, root, name string, m seekparquet.Manifest) {
	t.Helper()
	raw, err := seekparquet.MarshalManifest(m)
	if err != nil {
		t.Fatalf("MarshalManifest: %v", err)
	}
	bbWriteFile(t, root, name, raw)
}

// bbWriteFile writes raw under root at name, making its directories.
func bbWriteFile(t testing.TB, root, name string, raw []byte) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(name))
	must(t, os.MkdirAll(filepath.Dir(full), 0o755))
	must(t, os.WriteFile(full, raw, 0o644))
}

// bbOpen opens the dataset at root through the manifest at name, closed
// when the test ends.
func bbOpen(t testing.TB, root, name string) *seekparquet.Dataset {
	t.Helper()
	d, err := seekparquet.OpenDir(context.Background(), root, seekparquet.OpenOptions{ManifestPath: name})
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// bbOffsets returns each model row's offset in its group of equal keys.
func bbOffsets(rows []bbRow) []int64 {
	out := make([]int64, len(rows))
	for i := range rows {
		if i > 0 && rows[i].Key == rows[i-1].Key {
			out[i] = out[i-1] + 1
		}
	}
	return out
}

// bbInterval is a span as the half-open key interval [Lo, Hi); a nil Hi is
// unbounded above.
type bbInterval struct {
	Lo, Hi []byte
}

// contains reports whether key lies in the interval.
func (iv bbInterval) contains(key string) bool {
	k := []byte(key)
	return bytes.Compare(k, iv.Lo) >= 0 && (iv.Hi == nil || bytes.Compare(k, iv.Hi) < 0)
}

// bbSuccessor is successor(p) of §1, nil when p has none.
func bbSuccessor(p []byte) []byte {
	q := bytes.TrimRight(p, "\xff")
	if len(q) == 0 {
		return nil
	}
	q = slices.Clone(q)
	q[len(q)-1]++
	return q
}

// bbSpanInterval is the key interval a Span selects, computed from §6.2.
func bbSpanInterval(s seekparquet.Span) bbInterval {
	lo := []byte{}
	if s.Start != nil {
		lo = slices.Clone(s.Start)
		if s.StartExclusive {
			lo = append(lo, 0)
		}
	}
	var hi []byte
	if s.End != nil {
		hi = slices.Clone(s.End)
	}
	if len(s.Prefix) > 0 {
		if bytes.Compare(s.Prefix, lo) > 0 {
			lo = slices.Clone(s.Prefix)
		}
		if succ := bbSuccessor(s.Prefix); succ != nil && (hi == nil || bytes.Compare(succ, hi) < 0) {
			hi = succ
		}
	}
	return bbInterval{Lo: lo, Hi: hi}
}

// bbRange is the model's answer to a range request (RANGE-1). It returns
// the indexes of the selected model rows.
func bbRange(rows []bbRow, s seekparquet.Span, c *seekparquet.Cursor, limit int) []int {
	iv := bbSpanInterval(s)
	offs := bbOffsets(rows)
	var out []int
	for i, r := range rows {
		if limit > 0 && len(out) == limit {
			break
		}
		if iv.contains(r.Key) && after(c, []byte(r.Key), offs[i]) {
			out = append(out, i)
		}
	}
	return out
}

// bbListEntry is a listing entry of the model: a common prefix with its
// candidate rows (and exact row, -1 when none), or one row.
type bbListEntry struct {
	Prefix string // "" for a row entry
	Row    int    // model index of a row entry, or the exact row (-1)
	Rows   []int  // candidate rows represented by the entry
}

// bbList is the model's delimited listing (§6.3).
func bbList(rows []bbRow, q seekparquet.ListQuery) []bbListEntry {
	offs := bbOffsets(rows)
	var out []bbListEntry
	p := string(q.Prefix)
	for i, r := range rows {
		if len(r.Key) < len(p) || r.Key[:len(p)] != p {
			continue
		}
		if q.End != nil && r.Key >= string(q.End) {
			continue
		}
		if !after(q.Cursor, []byte(r.Key), offs[i]) {
			continue
		}
		if j := bytes.IndexByte([]byte(r.Key[len(p):]), q.Delimiter); j >= 0 {
			c := r.Key[:len(p)+j+1]
			if n := len(out); n > 0 && out[n-1].Prefix == c {
				out[n-1].Rows = append(out[n-1].Rows, i)
				continue
			}
			exact := -1
			if r.Key == c {
				exact = i
			}
			out = append(out, bbListEntry{Prefix: c, Row: exact, Rows: []int{i}})
			continue
		}
		out = append(out, bbListEntry{Row: i, Rows: []int{i}})
	}
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out
}

// bbSpansString describes spans in a failure.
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

// bbAcc is the accumulator of bbFold: rows, the sum of n, and rows whose
// ordinal names another model row.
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

// bbN returns the n value of r.
func bbN(r *seekparquet.Row) int64 {
	v, _ := r.Value("n")
	return v.Int64()
}

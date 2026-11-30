// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet_test

// Black-box helpers for testing row-range entries (proposal 0002) through
// the public API only. The expected answers come from a plain model: the
// dataset's rows as a sorted slice, and the rows written to each file.

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/write"
)

const bbSchemaID = "blackbox/rows/v1"

// bbRow is one source row: a key and a value that identifies the row.
type bbRow struct {
	Key string
	N   int64
}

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
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(full)
	if err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
	p.File.Path = path
	return p
}

// bbWriteManifest marshals m and writes it under root at name.
func bbWriteManifest(t testing.TB, root, name string, m seekparquet.Manifest) {
	t.Helper()
	raw, err := seekparquet.MarshalManifest(m)
	if err != nil {
		t.Fatalf("MarshalManifest: %v", err)
	}
	bbWriteFile(t, root, name, raw)
}

func bbWriteFile(t testing.TB, root, name string, raw []byte) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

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

// bbAfter reports whether a row of key and offset comes after cursor c
// (PAGE-1).
func bbAfter(key string, off int64, c *seekparquet.Cursor) bool {
	if c == nil {
		return true
	}
	if c.Prefix != nil {
		return key > string(c.Prefix) && !bytes.HasPrefix([]byte(key), c.Prefix)
	}
	return key > string(c.Key) || (key == string(c.Key) && off > c.Offset)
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
		if iv.contains(r.Key) && bbAfter(r.Key, offs[i], c) {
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
		if !bbAfter(r.Key, offs[i], q.Cursor) {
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

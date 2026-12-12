// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

var ctx = context.Background()

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func ptr[T any](v T) *T { return &v }

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// write writes d into a new temporary directory and returns it.
func write(t testing.TB, d testutil.Dataset) string {
	t.Helper()
	dir := t.TempDir()
	must(t, testutil.Write(dir, d))
	return dir
}

// open opens the dataset at dir, closed when the test ends.
func open(t testing.TB, dir string, opt OpenOptions) *Dataset {
	t.Helper()
	d, err := OpenDir(ctx, dir, opt)
	must(t, err)
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// dirOf returns the Source OpenDir opens dir through.
func dirOf(t testing.TB, dir string) Source {
	t.Helper()
	root, err := os.OpenRoot(dir)
	must(t, err)
	t.Cleanup(func() { _ = root.Close() })
	return dirSource{root}
}

// openErr opens the dataset at dir, checks every part as the first read
// to touch it would (CHECK-1), and returns the first error, closing the
// dataset.
func openErr(dir string, opt OpenOptions) error {
	d, err := OpenDir(ctx, dir, opt)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.r.checkParts(ctx, new(ReadStats))
}

// verifyErr opens the dataset at dir, verifies it (Dataset.Verify) and
// returns the first error, closing the dataset.
func verifyErr(dir string, opt OpenOptions) error {
	d, err := OpenDir(ctx, dir, opt)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Verify(ctx, nil)
}

// verified opens the dataset at dir and verifies it.
func verified(t testing.TB, dir string, opt OpenOptions) *Dataset {
	t.Helper()
	d := open(t, dir, opt)
	must(t, d.Verify(ctx, nil))
	return d
}

// openPartsOf opens the n parts of dir directly, without their manifest,
// with their manifest bounds when bounded.
func openPartsOf(t testing.TB, dir string, n int, key Key, bounded bool, opt OpenOptions) (*reader, error) {
	t.Helper()
	var bounds []PartEntry
	if bounded {
		d := open(t, dir, OpenOptions{})
		bounds = d.Metadata().Parts
	}
	var inputs []partInput
	for i := range n {
		raw, err := os.ReadFile(partFile(dir, i))
		must(t, err)
		in := partInput{name: testutil.PartPath(i), file: bytes.NewReader(raw), size: int64(len(raw))}
		if bounded {
			in.minKey, in.maxKey, in.rows = bounds[i].MinKey, bounds[i].MaxKey, bounds[i].Rows
		}
		inputs = append(inputs, in)
	}
	r, err := openParts(ctx, inputs, key, opt)
	if err == nil {
		t.Cleanup(func() { _ = r.close() })
	}
	return r, err
}

// unique is the default key: column "key", unique.
var unique = Key{Column: testutil.KeyColumn, Unique: true}

func partFile(dir string, i int) string {
	return filepath.Join(dir, filepath.FromSlash(testutil.PartPath(i)))
}

// rewrite applies change to part i's footer and fixes the manifest size.
func rewrite(t testing.TB, dir string, i int, change func(*format.FileMetaData)) {
	t.Helper()
	must(t, testutil.RewriteFooter(partFile(dir, i), func(m *format.FileMetaData) error { change(m); return nil }))
	must(t, testutil.SyncSizes(dir))
}

// editColumnIndexes applies edit to the key ColumnIndex of each row group
// of part i, writing the indexes after the part's data and pointing its
// footer at them, and fixes the manifest size.
func editColumnIndexes(t testing.TB, dir string, i int, edit func(group int, index *format.ColumnIndex)) {
	t.Helper()
	path := partFile(dir, i)
	raw, err := os.ReadFile(path)
	must(t, err)
	meta, err := testutil.ReadFooter(path)
	must(t, err)
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	body := append([]byte(nil), raw[:len(raw)-8-footerLen]...)
	for g := range meta.RowGroups {
		col := &meta.RowGroups[g].Columns[0]
		var index format.ColumnIndex
		must(t, thrift.Unmarshal(new(thrift.CompactProtocol), raw[col.ColumnIndexOffset:col.ColumnIndexOffset+int64(col.ColumnIndexLength)], &index))
		edit(g, &index)
		encoded, err := thrift.Marshal(new(thrift.CompactProtocol), &index)
		must(t, err)
		col.ColumnIndexOffset = int64(len(body))
		col.ColumnIndexLength = int32(len(encoded))
		body = append(body, encoded...)
	}
	footer, err := thrift.Marshal(new(thrift.CompactProtocol), meta)
	must(t, err)
	body = append(body, footer...)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(footer)))
	body = append(body, "PAR1"...)
	must(t, os.WriteFile(path, body, 0o644))
	must(t, testutil.SyncSizes(dir))
}

func editManifest(t testing.TB, dir string, edit func(m map[string]any)) {
	t.Helper()
	must(t, testutil.EditManifest(dir, edit))
}

// parts returns one dataset part per key slice, with the given geometry.
func parts(geometry testutil.Part, keys ...[]string) testutil.Dataset {
	var d testutil.Dataset
	for _, k := range keys {
		p := geometry
		p.Rows = testutil.Rows(k...)
		d.Parts = append(d.Parts, p)
	}
	return d
}

func keysOf(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = string(r.Key)
	}
	return out
}

// fixtureKeys returns n distinct sorted keys shaped like a folder tree, with
// keys equal to prefixes, long shared stems and non-ASCII bytes.
func fixtureKeys(n int) []string {
	keys := []string{"a", "b/", "d01/", "zz", "é/x", "é/y", "\xff", "\xff/\xff"}
	long := "long/" + strings.Repeat("x", 90) + "/"
	for i := 0; len(keys) < n; i++ {
		switch i % 5 {
		case 0:
			keys = append(keys, fmt.Sprintf("%s%05d", long, i))
		case 1:
			keys = append(keys, fmt.Sprintf("root%05d", i))
		default:
			keys = append(keys, fmt.Sprintf("d%02d/s%02d/obj%05d", i%13, i%7, i))
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)[:n]
}

// split splits keys into n parts of nearly equal size.
func split(keys []string, n int) [][]string {
	var out [][]string
	per := (len(keys) + n - 1) / n
	for i := 0; i < len(keys); i += per {
		out = append(out, keys[i:min(i+per, len(keys))])
	}
	return out
}

// afterCursor reports whether a row of key at offset comes after cur
// (PAGE-1): a row cursor admits the rest of its group and later keys, a
// prefix cursor the keys after every key that begins with it.
func afterCursor(cur *Cursor, key []byte, offset int64) bool {
	switch {
	case cur == nil:
		return true
	case cur.Prefix != nil:
		return bytes.Compare(key, cur.Prefix) > 0 && !bytes.HasPrefix(key, cur.Prefix)
	}
	cmp := bytes.Compare(key, cur.Key)
	return cmp > 0 || cmp == 0 && offset > cur.Offset
}

// rangeOracle answers a range request over sorted distinct keys by the
// definition (RANGE-1).
func rangeOracle(keys []string, rng Query) []string {
	var out []string
	for _, k := range keys {
		key := []byte(k)
		if !bytes.HasPrefix(key, rng.Prefix) || !afterCursor(rng.Cursor, key, 0) {
			continue
		}
		if rng.Start != nil {
			c := bytes.Compare(key, rng.Start)
			if c < 0 || c == 0 && rng.StartExclusive {
				continue
			}
		}
		if rng.End != nil && bytes.Compare(key, rng.End) >= 0 || int64(len(out)) == rng.Limit {
			break
		}
		out = append(out, k)
	}
	return out
}

// listOracle answers a list request over sorted distinct keys by the
// definition of §6.3: candidates, their entries, distinct, ascending, at
// most limit. Rows are spelled "r:" and prefixes "p:", or "P:" when the
// prefix's first candidate key is the prefix itself (its exact row, LIST-8).
func listOracle(keys []string, req ListQuery) []string {
	var out []string
	seen := map[string]bool{}
	for _, k := range keys {
		key := []byte(k)
		if !bytes.HasPrefix(key, req.Prefix) || !afterCursor(req.Cursor, key, 0) || req.End != nil && bytes.Compare(key, req.End) >= 0 {
			continue
		}
		entry, spelling := "r:"+k, ""
		if cp := commonPrefix(key, req.Prefix, req.Delimiter); cp != nil {
			entry, spelling = "p:"+string(cp), "p:"+string(cp)
			if k == string(cp) {
				spelling = "P:" + k
			}
		}
		if !seen[entry] {
			seen[entry] = true
			out = append(out, cmp.Or(spelling, entry))
		}
	}
	slices.SortFunc(out, func(a, b string) int { return strings.Compare(a[2:], b[2:]) })
	if len(out) > req.Limit {
		out = out[:req.Limit]
	}
	return out
}

func entriesOf(entries []ListEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		switch {
		case e.CommonPrefix != nil && e.Exact == nil:
			out[i] = "p:" + string(e.CommonPrefix)
		case e.CommonPrefix != nil && bytes.Equal(e.Exact.Key, e.CommonPrefix) && e.Exact.Offset == 0:
			out[i] = "P:" + string(e.CommonPrefix)
		case e.CommonPrefix != nil:
			out[i] = fmt.Sprintf("p:%s with exact row %q/%d", e.CommonPrefix, e.Exact.Key, e.Exact.Offset)
		default:
			out[i] = "r:" + string(e.Row.Key)
		}
	}
	return out
}

// probes returns interesting bounds for keys: every key, the bytes just
// before and after it, and its parent prefixes.
func probes(keys []string, every int) [][]byte {
	set := map[string]bool{"": true, "\x00": true, "\xff\xff\xff": true}
	for i, k := range keys {
		if i%every != 0 && i != len(keys)-1 {
			continue
		}
		set[k] = true
		set[k+"\x00"] = true
		set[k[:len(k)-1]] = true
		if j := strings.LastIndexByte(k, '/'); j >= 0 {
			set[k[:j+1]] = true
		}
	}
	out := make([][]byte, 0, len(set))
	for k := range set {
		out = append(out, []byte(k))
	}
	slices.SortFunc(out, bytes.Compare)
	return out
}

// short quotes b, eliding the middle of a long one.
func short(b []byte) string {
	if b == nil {
		return "nil"
	}
	if len(b) > 24 {
		return fmt.Sprintf("%q…(%d)", b[:24], len(b))
	}
	return fmt.Sprintf("%q", b)
}

func cursorString(c *Cursor) string {
	switch {
	case c == nil:
		return "nil"
	case c.Prefix != nil:
		return "prefix " + short(c.Prefix)
	}
	return fmt.Sprintf("row %s/%d", short(c.Key), c.Offset)
}

// describe names a request in failure messages.
func describe(req any) string {
	switch r := req.(type) {
	case Query:
		return fmt.Sprintf("Query{prefix %s start %s exclusive %v end %s cursor %s limit %d columns %q}",
			short(r.Prefix), short(r.Start), r.StartExclusive, short(r.End), cursorString(r.Cursor), r.Limit, r.Columns)
	case Selection:
		return fmt.Sprintf("Selection{prefix %s start %s exclusive %v end %s cursor %s}",
			short(r.Prefix), short(r.Start), r.StartExclusive, short(r.End), cursorString(r.Cursor))
	case ListQuery:
		return fmt.Sprintf("ListQuery{prefix %s delimiter %q end %s cursor %s limit %d columns %q}",
			short(r.Prefix), r.Delimiter, short(r.End), cursorString(r.Cursor), r.Limit, r.Columns)
	}
	return fmt.Sprint(req)
}

// rawColumn returns projection slot c's values as parquet-go values whose
// bytes are the batch's borrowed bytes, and whether the part has the
// column: for tests that inspect the decoded storage. An absent column's
// values are nil: it has no storage.
func rawColumn(b *Batch, c int) ([]parquet.Value, bool) {
	return boxed(b.values[c]), b.Column(c).Present()
}

// boxed returns v's values as parquet-go values, borrowing their bytes;
// nil for a column the part lacks.
func boxed(v columnValues) []parquet.Value {
	if v.kind == KindNone {
		return nil
	}
	out := make([]parquet.Value, v.len())
	for i := range out {
		value := v.value(i)
		switch {
		case value.IsNull():
		case value.Kind() == KindBoolean:
			out[i] = parquet.BooleanValue(value.Boolean())
		case value.Kind() == KindInt32:
			out[i] = parquet.Int32Value(value.Int32())
		case value.Kind() == KindInt64:
			out[i] = parquet.Int64Value(value.Int64())
		case value.Kind() == KindInt96:
			n := value.Int96()
			out[i] = parquet.Int96Value(deprecated.Int96{n[0], n[1], n[2]})
		case value.Kind() == KindFloat:
			out[i] = parquet.FloatValue(value.Float())
		case value.Kind() == KindDouble:
			out[i] = parquet.DoubleValue(value.Double())
		case value.Kind() == KindByteArray:
			out[i] = parquet.ByteArrayValue(value.Bytes())
		default:
			out[i] = parquet.FixedLenByteArrayValue(value.Bytes())
		}
	}
	return out
}

// testValues decodes n values as values does, boxed.
func (c *chunk) testValues(enc format.Encoding, data []byte, n int) ([]parquet.Value, error) {
	values, err := c.values(enc, data, make([]uint64, n))
	if err != nil {
		return nil, err
	}
	return boxed(values), nil
}

// equalValue reports whether two values are equal: kind, absence and
// value, floats by their bits.
func equalValue(a, b Value) bool {
	if a.Absent() != b.Absent() || a.Kind() != b.Kind() || a.IsNull() != b.IsNull() {
		return false
	}
	switch a.Kind() {
	case KindFloat:
		return math.Float32bits(a.Float()) == math.Float32bits(b.Float())
	case KindDouble:
		return math.Float64bits(a.Double()) == math.Float64bits(b.Double())
	case KindByteArray, KindFixedLenByteArray:
		return bytes.Equal(a.Bytes(), b.Bytes())
	case KindInt96:
		return a.Int96() == b.Int96()
	}
	return a.Boolean() == b.Boolean() && a.Int32() == b.Int32() && a.Int64() == b.Int64()
}

// scanRows scans plan, handing fn an owning copy of each row (Batch.Row):
// what the removed row-callback Plan.Scan did.
func scanRows(ctx context.Context, plan *Plan, st *ReadStats, fn func(Row) error) error {
	if fn == nil {
		return plan.Scan(ctx, st, nil)
	}
	return plan.Scan(ctx, st, func(b *Batch) error {
		for i := range b.Len() {
			if err := fn(b.Row(i)); err != nil {
				return err
			}
		}
		return nil
	})
}

// selectionOf returns the selection of a query, for planning it.
func selectionOf(q Query) Selection { return q.Selection }

// selectionsOf returns the selections of queries, for planning them.
func selectionsOf(qs []Query) []Selection {
	out := make([]Selection, len(qs))
	for i, q := range qs {
		out[i] = q.Selection
	}
	return out
}

// sameEntries reports whether two listings, possibly of different Dataset
// handles, have the same entries: equal but for the rows' positions, which
// belong to their handles, and whose knownness and ordinals must agree.
func sameEntries(want, got []ListEntry) bool {
	if len(want) != len(got) {
		return false
	}
	for i := range want {
		w, g := want[i], got[i]
		if !samePosition(w.Rows.Start, g.Rows.Start) || !samePosition(w.Rows.End, g.Rows.End) {
			return false
		}
		w.Rows, g.Rows = RowSpan{}, RowSpan{}
		if !reflect.DeepEqual(w, g) {
			return false
		}
	}
	return true
}

// samePosition compares knownness and, for known positions, ordinals.
func samePosition(a, b RowPosition) bool {
	x, okx := a.Ordinal()
	y, oky := b.Ordinal()
	return okx == oky && (!okx || x == y)
}

// sameResults is sameEntries for listings, and reflect.DeepEqual for
// anything else.
func sameResults(want, got any) bool {
	if w, ok := want.([]ListEntry); ok {
		g, ok := got.([]ListEntry)
		return ok && sameEntries(w, g)
	}
	return reflect.DeepEqual(want, got)
}

// listPage lists one page of q as a caller pages a listing: it lists one
// entry beyond q.Limit, keeps q.Limit entries, and returns the cursor of
// the last kept entry when another follows, nil at the end. The entry
// beyond the page lets List establish the end of the last kept common
// prefix's rows.
func listPage(ctx context.Context, d *Dataset, q ListQuery, st *ReadStats) ([]ListEntry, *Cursor, error) {
	q.Limit++
	entries, err := d.List(ctx, q, st)
	if err != nil {
		return nil, nil, err
	}
	if len(entries) < q.Limit {
		return entries, nil, nil
	}
	entries = entries[:len(entries)-1]
	return entries, entries[len(entries)-1].Cursor(), nil
}

// prefixCounts returns, for each entry, the count of a common prefix's
// rows, planned without columns, which reads nothing; -1 for a row entry,
// a common prefix with an unknown boundary, or a count that is not exact.
func prefixCounts(ctx context.Context, d *Dataset, entries []ListEntry) ([]int64, error) {
	counts := make([]int64, len(entries))
	for i, e := range entries {
		counts[i] = -1
		_, start := e.Rows.Start.Ordinal()
		_, end := e.Rows.End.Ordinal()
		if e.CommonPrefix == nil || !start || !end {
			continue
		}
		p, err := d.PlanRows(ctx, []RowSpan{e.Rows}, nil, nil)
		if err != nil {
			return nil, err
		}
		if n, exact := p.Count(); exact {
			counts[i] = n
		}
	}
	return counts, nil
}

// testDecode decodes a data page as decode does, boxed.
func (c *chunk) testDecode(h *format.PageHeader, payload []byte) ([]parquet.Value, error) {
	values, err := c.decode(h, payload)
	if err != nil {
		return nil, err
	}
	return boxed(values), nil
}

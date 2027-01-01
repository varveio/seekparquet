// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package write

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"math/rand"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/thrift"

	seekparquet "github.com/varveio/seekparquet/go"
)

// The parity test writes the parts of swath's TestFooterOnlyChange
// (swath go/internal/parquetout/footeronly_test.go, at a832c783) with
// swath's writer parameters, and compares them with the digests swath
// recorded: this writer must produce the bytes swath's did, so that swath
// can drop its own writer and keep its goldens.

// partDigests split a part's bytes as swath's test does: Data, every
// column chunk's pages; Meta, the footer without its key-value metadata,
// created_by and page index locations; Offsets, every OffsetIndex; Values,
// every ColumnIndex but the key column's; Keys, the key column's
// ColumnIndexes.
type partDigests struct{ Data, Meta, Offsets, Values, Keys string }

// swathGolden are the digests of the parts swath's writer (a832c783) gives
// when built with parquet-go v0.34.1 and klauspost/compress v1.21.0. They
// differ from its footerOnlyGolden (v0.32.0) in Meta and Offsets (bound
// exactness flags and unencoded byte sizes), in long's Values (a null page's
// bounds are empty) and Keys (exact bounds), and in grouped's Data (two pages
// of dictionary indexes, once split differently on amd64 with AVX2). Every
// platform writes these bytes.
var swathGolden = map[string][]partDigests{
	"unique": {
		{Data: "2626b20b48e07c6363f58dae1c974e0d82619aa63834c42467be875eb40bcaea", Meta: "3731fcd45b1b4c24d3c2883210ea15a9f3468dc446c7cbba46467504c51a9058", Offsets: "d4aaab89506eec56dfcbeef54c47b79216e2c3d53645719229a34a8ed0214356", Values: "0bf0f8858dc591df5a10068543f218217565156794dea437af2363ad1b2975d3", Keys: "ed8e65dd97f16aa43ed9210936b012a947a5ee861776d6d00e75d9de8de9e35c"},
		{Data: "5302c228ead3bfd86e7b82ae9a9c5b3ca0747ad904d3ed77383bf6c9b8524e8c", Meta: "78f22182572f725d9c8940c91f9db2dfbebc6a8eff623e876e4fbdb4ee456184", Offsets: "589224ca823f27572780460e363b83f0afdef3fb433629414986764090aa44d0", Values: "a497c6dd0e323ba87d947fdfc2548d6e453fef5c5106afb9d254106d866632ba", Keys: "7a33dbf04cc2655e548d1c50bf64b4bf17c7ea07fe6522b8965a0e504de70b47"},
	},
	"grouped": {{Data: "90eebb8a485c65eac46604a89805e4fa95c8ef844257463dfc7f56a274138235", Meta: "67d91bdcf0e9446bf0f42b2cb5a3d0d71939efeb552283e8a69982b23db4746e", Offsets: "e052ece98914e7e0905eae8fbfc63f83fd8a962b7f5cf5dee409ce461a3d7ec9", Values: "090823997d879c764370a4bf56853645ef4465d5eb279a76a1ce5d005a26e63e", Keys: "a33f329a55148003782ad9791913f4898943f88bb8bc143f1ee2756c47773353"}},
	"long":    {{Data: "fe7141fc6afc1b6346a876813a1d37d9505ce4c97bd12c5039ef95a52848af8a", Meta: "9fe54affbce08b97ac8dc1ba578b8df51d3fa1a9c25f442005a60700dabc3ce4", Offsets: "1aaa92aa5bf05077f9adb7e340aebd2384272a3c36850133205211ff82f253d6", Values: "fb76e66e78ca247b6d53c135cad14aa42f28fba0b9177bfd7e0174c83679ffdb", Keys: "5a5a467a2766efff6da1bd8e2a33639f3a1bdf6f9a4c50725aa68b480114a130"}},
}

// swathFiles are the SHA-256 digests of the same whole parts, written with
// created_by parityCreatedBy: pages, indexes and footer, stamps included.
var swathFiles = map[string][]string{
	"unique":  {"952136a2be2d4bb9e3d05ed87684d9f8c27ac2857c29063274ff8aa3059087d2", "86779775b6708786f12aa84ee798d87b9f5b8012f0d11fb26dd375cb0056a5b9"},
	"grouped": {"64db5d2a40854cc1f5112b28d94c1c3ace463f8326ced0bbf3a368a6312658c4"},
	"long":    {"07eab98cce3eb82cbd91f9113974ad27d99ae79a9214cf595ab6b0d712566d3b"},
}

const parityCreatedBy = "seekparquet parity"

// swathRow is swath's test row: a key and one column of each type its
// binding supports, optional ones present per bit of has.
type swathRow struct {
	key                string
	size, mtime, inode int64
	mode               uint32
	small              int32
	flag               bool
	kind, link, etag   string
	has                uint8 // 1: mode, inode, small, flag; 2: link
}

// swathSchema is the Parquet schema swath's nodeOf builds for its test
// schema: the key (DELTA_BYTE_ARRAY; a string, or bytes when binary),
// then its columns, etag DELTA_BYTE_ARRAY. The writer adds the key's
// ASCENDING ColumnIndex itself.
func swathSchema(binary bool) *parquet.Schema {
	key := reflect.TypeFor[string]()
	if binary {
		key = reflect.TypeFor[[]byte]()
	}
	fields := []reflect.StructField{
		{Name: "C0", Type: key, Tag: `parquet:"key,delta"`},
		{Name: "C1", Type: reflect.TypeFor[*int64](), Tag: `parquet:"size,optional"`},
		{Name: "C2", Type: reflect.TypeFor[*int64](), Tag: `parquet:"last_modified,optional,timestamp(microsecond:utc)"`},
		{Name: "C3", Type: reflect.TypeFor[string](), Tag: `parquet:"kind"`},
		{Name: "C4", Type: reflect.TypeFor[*uint32](), Tag: `parquet:"mode,optional"`},
		{Name: "C5", Type: reflect.TypeFor[*uint64](), Tag: `parquet:"inode,optional"`},
		{Name: "C6", Type: reflect.TypeFor[*int32](), Tag: `parquet:"small,optional"`},
		{Name: "C7", Type: reflect.TypeFor[*bool](), Tag: `parquet:"flag,optional"`},
		{Name: "C8", Type: reflect.TypeFor[*[]byte](), Tag: `parquet:"link_target,optional"`},
		{Name: "C9", Type: reflect.TypeFor[*string](), Tag: `parquet:"etag,optional"`},
	}
	node := parquet.SchemaOf(reflect.New(reflect.StructOf(fields)).Interface())
	return parquet.NewSchema("swath_listing", deltaETag{node})
}

type deltaETag struct{ parquet.Node }

func (r deltaETag) Fields() []parquet.Field {
	fields := append([]parquet.Field(nil), r.Node.Fields()...)
	fields[9] = encoded{fields[9], &parquet.DeltaByteArray}
	return fields
}

type encoded struct {
	parquet.Field
	enc encoding.Encoding
}

func (f encoded) Encoding() encoding.Encoding { return f.enc }

// value is swath's fill for column c of one row: the values point into the
// row's strings, as swath's do.
func (r *swathRow) value(c int) parquet.Value {
	opt := func(ok bool, v parquet.Value) parquet.Value {
		if !ok {
			return parquet.NullValue().Level(0, 0, c)
		}
		return v.Level(0, 1, c)
	}
	switch c {
	case 0:
		return parquet.ByteArrayValue(unsafeBytes(r.key)).Level(0, 0, 0)
	case 1:
		return opt(true, parquet.Int64Value(r.size))
	case 2:
		return opt(true, parquet.Int64Value(r.mtime))
	case 3:
		return parquet.ByteArrayValue(unsafeBytes(r.kind)).Level(0, 0, 3)
	case 4:
		return opt(r.has&1 != 0, parquet.Int32Value(int32(r.mode)))
	case 5:
		return opt(r.has&1 != 0, parquet.Int64Value(r.inode))
	case 6:
		return opt(r.has&1 != 0, parquet.Int32Value(r.small))
	case 7:
		return opt(r.has&1 != 0, parquet.BooleanValue(r.flag))
	case 8:
		return opt(r.has&2 != 0, parquet.ByteArrayValue(unsafeBytes(r.link)))
	default:
		return opt(r.etag != "", parquet.ByteArrayValue(unsafeBytes(r.etag)))
	}
}

// swathColumns is the number of leaf columns of swathSchema.
const swathColumns = 10

// parquetRow is the row of r's values, its byte values copies of its
// strings (the copying intake must not depend on them).
func (r *swathRow) parquetRow() parquet.Row {
	row := make(parquet.Row, swathColumns)
	for c := range row {
		row[c] = r.value(c).Clone()
	}
	return row
}

// swathColumn is one value column of swath's binding (schema.Column): an
// accessor per kind, and whether the column is INT32.
type swathColumn struct {
	required bool
	int32    bool
	str      func(*swathRow) (string, bool)
	int      func(*swathRow) (int64, bool)
	bool     func(*swathRow) (bool, bool)
}

// swathValueColumns are swathSchema's value columns, in order, as swath's test
// schema binds them.
var swathValueColumns = []swathColumn{
	{int: func(r *swathRow) (int64, bool) { return r.size, true }},
	{int: func(r *swathRow) (int64, bool) { return r.mtime, true }},
	{required: true, str: func(r *swathRow) (string, bool) { return r.kind, true }},
	{int32: true, int: func(r *swathRow) (int64, bool) { return int64(int32(r.mode)), r.has&1 != 0 }},
	{int: func(r *swathRow) (int64, bool) { return r.inode, r.has&1 != 0 }},
	{int32: true, int: func(r *swathRow) (int64, bool) { return int64(r.small), r.has&1 != 0 }},
	{bool: func(r *swathRow) (bool, bool) { return r.flag, r.has&1 != 0 }},
	{str: func(r *swathRow) (string, bool) { return r.link, r.has&2 != 0 }},
	{str: func(r *swathRow) (string, bool) { return r.etag, r.etag != "" }},
}

// fillPage is swath's page fill for WritePage: its binding's fillKey and
// fill (swath go/internal/parquetout/binding.go at a832c783), column c of
// rows.
func fillPage(rows []swathRow) func(c int, values []parquet.Value) {
	return func(c int, values []parquet.Value) { fillColumn(rows, c, values) }
}

// fillColumn is the fill itself, a plain function as swath's is: the
// closure's captured rows would be reloaded on every store.
func fillColumn(rows []swathRow, c int, values []parquet.Value) {
	if c == 0 {
		for i := range rows {
			values[i] = parquet.ByteArrayValue(unsafeBytes(rows[i].key)).Level(0, 0, 0)
		}
		return
	}
	col := &swathValueColumns[c-1]
	def := 1
	if col.required {
		def = 0
	}
	switch {
	case col.str != nil:
		for i := range rows {
			if v, ok := col.str(&rows[i]); ok {
				values[i] = parquet.ByteArrayValue(unsafeBytes(v)).Level(0, def, c)
			} else {
				values[i] = parquet.NullValue().Level(0, 0, c)
			}
		}
	case col.int32:
		for i := range rows {
			if v, ok := col.int(&rows[i]); ok {
				values[i] = parquet.Int32Value(int32(v)).Level(0, def, c)
			} else {
				values[i] = parquet.NullValue().Level(0, 0, c)
			}
		}
	case col.bool != nil:
		for i := range rows {
			if v, ok := col.bool(&rows[i]); ok {
				values[i] = parquet.BooleanValue(v).Level(0, def, c)
			} else {
				values[i] = parquet.NullValue().Level(0, 0, c)
			}
		}
	default:
		for i := range rows {
			if v, ok := col.int(&rows[i]); ok {
				values[i] = parquet.Int64Value(v).Level(0, def, c)
			} else {
				values[i] = parquet.NullValue().Level(0, 0, c)
			}
		}
	}
}

// unsafeBytes views an immutable string as bytes without copying, as
// swath's binding does.
func unsafeBytes(s string) []byte {
	if s == "" {
		return []byte{}
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// testRows is swath's testRows: n unique keys from a seeded generator,
// sorted.
func testRows(n int, seed int64) []swathRow {
	rng := rand.New(rand.NewSource(seed))
	alpha := []string{"a", "b", "z", "~", "/", ".", "-", "é", "ÿ", "日", "A", "0"}
	seen := map[string]bool{}
	rows := make([]swathRow, 0, n)
	for len(rows) < n {
		k := ""
		for range 1 + rng.Intn(14) {
			k += alpha[rng.Intn(len(alpha))]
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		r := swathRow{key: k, kind: "FILE", size: int64(len(rows)), mtime: 1_700_000_000_000_000 + int64(len(rows)), etag: strconv.Itoa(len(rows) * 7919)}
		if len(rows)%7 == 0 {
			r.kind, r.link, r.has = "SYMLINK", "t-"+k, 2
		}
		if len(rows)%11 == 0 {
			r.has |= 1
			r.mode, r.inode, r.small, r.flag = 1<<31+5, -1, -7, true
		}
		rows = append(rows, r)
	}
	slices.SortFunc(rows, func(a, b swathRow) int { return strings.Compare(a.key, b.key) })
	return rows
}

// groupedRows is swath's groupedRows: testRows' keys repeated, every
// seventh 40 times, the rest one to three times.
func groupedRows(n int) []swathRow {
	var out []swathRow
	for i, r := range testRows(n, 5) {
		reps := 1 + i%3
		if i%7 == 3 {
			reps = 40
		}
		for j := range reps {
			r.size = int64(j)
			out = append(out, r)
		}
	}
	return out
}

// longRows is the long scenario's rows: binary keys over 1,100 bytes,
// half of them beginning with 1,100 0xFF bytes.
func longRows() []swathRow {
	var long []swathRow
	for i := range 3000 {
		lead := strings.Repeat("a", 1100)
		if i >= 1500 {
			lead = strings.Repeat("\xff", 1100)
		}
		long = append(long, swathRow{key: lead + string(rune('A'+i/100%26)) + strings.Repeat("z", i%7) + string(rune('0'+i%10)) + strings.Repeat("\x00", i%100),
			kind: "FILE", size: int64(i), mtime: int64(i) << 20, etag: "e"})
	}
	slices.SortFunc(long, func(a, b swathRow) int { return strings.Compare(a.key, b.key) })
	return slices.CompactFunc(long, func(a, b swathRow) bool { return a.key == b.key })
}

// memFile is a PartFile in memory.
type memFile struct {
	bytes.Buffer
	synced, closed int
}

func (f *memFile) Sync() error  { f.synced++; return nil }
func (f *memFile) Close() error { f.closed++; return nil }

// writeSwathPart writes rows as swath's writer would, with the rows passed
// in batches of 1,500 and reused between batches, two column workers.
func writeSwathPart(t *testing.T, schema *parquet.Schema, schemaID string, unique bool, rows []swathRow, pages bool) ([]byte, seekparquet.PartEntry) {
	t.Helper()
	f := &memFile{}
	w, err := NewPart(f, schema, PartOptions{Key: seekparquet.Key{Column: "key", Unique: unique}, SchemaID: schemaID,
		CreatedBy: parityCreatedBy, ColumnWorkers: func() int { return 2 }})
	if err != nil {
		t.Fatal(err)
	}
	if pages {
		for i := 0; i < len(rows); i += defaultPageRows {
			page := rows[i:min(i+defaultPageRows, len(rows))]
			if err := w.WritePage(len(page), fillPage(page)); err != nil {
				t.Fatal(err)
			}
		}
		info, err := w.Seal()
		if err != nil {
			t.Fatal(err)
		}
		return f.Bytes(), info
	}
	batch := make([]parquet.Row, 0, 1500)
	for i := 0; i < len(rows); i += 1500 {
		batch = batch[:0]
		for j := i; j < min(i+1500, len(rows)); j++ {
			batch = append(batch, rows[j].parquetRow())
		}
		if n, err := w.WriteRows(batch); err != nil || n != len(batch) {
			t.Fatalf("WriteRows: %d of %d, %v", n, len(batch), err)
		}
		for _, row := range batch { // the caller reuses its buffers
			for k := range row {
				if row[k].Kind() == parquet.ByteArray && !row[k].IsNull() {
					clear(row[k].ByteArray())
				}
			}
		}
	}
	info, err := w.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if f.synced != 1 || f.closed != 1 {
		t.Errorf("Seal synced %d and closed %d times", f.synced, f.closed)
	}
	return f.Bytes(), info
}

// TestSwathParity: the three scenarios of swath's TestFooterOnlyChange,
// written through this package with swath's parameters, give swath's
// bytes, through WriteRows and through WritePage alike.
func TestSwathParity(t *testing.T) {
	unique := testRows(6000, 11)
	scenarios := []struct {
		name     string
		schemaID string
		binary   bool
		unique   bool
		parts    [][]swathRow
	}{
		{"unique", "test/all-types", false, true, [][]swathRow{unique[:4000], unique[4000:]}},
		{"grouped", "test/all-types-grouped", false, false, [][]swathRow{groupedRows(3000)}},
		{"long", "test/binary-key", true, true, [][]swathRow{longRows()}},
	}
	for _, sc := range scenarios {
		for i, rows := range sc.parts {
			raw, info := writeSwathPart(t, swathSchema(sc.binary), sc.schemaID, sc.unique, rows, false)
			if paged, _ := writeSwathPart(t, swathSchema(sc.binary), sc.schemaID, sc.unique, rows, true); !bytes.Equal(paged, raw) {
				t.Errorf("%s part %d: WritePage wrote other bytes than WriteRows", sc.name, i)
			}
			got, want := digestPart(t, raw), swathGolden[sc.name][i]
			if got != want {
				t.Errorf("%s part %d: %+v, swath %+v", sc.name, i, got, want)
			}
			sum := sha256.Sum256(raw)
			if file := hex.EncodeToString(sum[:]); file != swathFiles[sc.name][i] {
				t.Errorf("%s part %d: file %s, swath %s", sc.name, i, file, swathFiles[sc.name][i])
			}
			if info.File.SHA256 != hex.EncodeToString(sum[:]) || info.File.Bytes != int64(len(raw)) || info.Rows != int64(len(rows)) ||
				string(info.MinKey) != rows[0].key || string(info.MaxKey) != rows[len(rows)-1].key || info.File.Path != "" {
				t.Errorf("%s part %d: PartEntry %d rows %d bytes, digest %s", sc.name, i, info.Rows, info.File.Bytes, info.File.SHA256)
			}
		}
	}
}

func digestPart(t *testing.T, b []byte) partDigests {
	t.Helper()
	pf, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	md := *pf.Metadata()
	sum := func(h []byte) string { s := sha256.Sum256(h); return hex.EncodeToString(s[:]) }
	var data, offsets, values, keys []byte
	md.RowGroups = slices.Clone(md.RowGroups)
	for g := range md.RowGroups {
		rg := &md.RowGroups[g]
		rg.Columns = slices.Clone(rg.Columns)
		for c := range rg.Columns {
			cc := &rg.Columns[c]
			start := cc.MetaData.DataPageOffset
			if cc.MetaData.DictionaryPageOffset > 0 {
				start = min(start, cc.MetaData.DictionaryPageOffset)
			}
			data = append(data, b[start:start+cc.MetaData.TotalCompressedSize]...)
			offsets = append(offsets, b[cc.OffsetIndexOffset:cc.OffsetIndexOffset+int64(cc.OffsetIndexLength)]...)
			index := b[cc.ColumnIndexOffset : cc.ColumnIndexOffset+int64(cc.ColumnIndexLength)]
			if c == 0 {
				keys = append(keys, index...)
			} else {
				values = append(values, index...)
			}
			cc.OffsetIndexOffset, cc.ColumnIndexOffset, cc.ColumnIndexLength = 0, 0, 0
		}
	}
	md.KeyValueMetadata, md.CreatedBy = nil, ""
	meta, err := thrift.Marshal(new(thrift.CompactProtocol), &md)
	if err != nil {
		t.Fatal(err)
	}
	return partDigests{Data: sum(data), Meta: sum(meta), Offsets: sum(offsets), Values: sum(values), Keys: sum(keys)}
}

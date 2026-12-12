// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"testing"
	"unsafe"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// kindProbe reads every typed accessor of a value, so that a test can
// require the accessor of its kind to give the value and every other to
// give its zero value.
type kindProbe struct {
	Boolean bool
	Int32   int32
	Uint32  uint32
	Int64   int64
	Uint64  uint64
	Int96   Int96
	Float   uint32
	Double  uint64
	Bytes   []byte
}

func probeValue(v Value) kindProbe {
	return kindProbe{v.Boolean(), v.Int32(), v.Uint32(), v.Int64(), v.Uint64(), v.Int96(),
		math.Float32bits(v.Float()), math.Float64bits(v.Double()), v.Bytes()}
}

func probeView(c ColumnView, i int) kindProbe {
	return kindProbe{c.Boolean(i), c.Int32(i), c.Uint32(i), c.Int64(i), c.Uint64(i), c.Int96(i),
		math.Float32bits(c.Float(i)), math.Float64bits(c.Double(i)), c.Bytes(i)}
}

// TestValueConstructors: each constructor makes a value of its kind that
// only its own accessors read; every other accessor, and every accessor of
// a null or absent value, gives the zero value without panicking. Absent,
// null and a value are three disjoint states.
func TestValueConstructors(t *testing.T) {
	fixed := []byte{1, 2, 3, 4}
	cases := []struct {
		v    Value
		kind Kind
		want kindProbe
		str  string
	}{
		{NullValue(), KindNone, kindProbe{}, "null"},
		{Value{}, KindNone, kindProbe{}, "null"},
		{AbsentValue(), KindNone, kindProbe{}, "absent"},
		{BooleanValue(true), KindBoolean, kindProbe{Boolean: true}, "true"},
		{Int32Value(-7), KindInt32, kindProbe{Int32: -7, Uint32: math.MaxUint32 - 6}, "-7"},
		{Uint32Value(math.MaxUint32), KindInt32, kindProbe{Int32: -1, Uint32: math.MaxUint32}, "-1"},
		{Int64Value(math.MinInt64), KindInt64, kindProbe{Int64: math.MinInt64, Uint64: 1 << 63}, "-9223372036854775808"},
		{Uint64Value(math.MaxUint64), KindInt64, kindProbe{Int64: -1, Uint64: math.MaxUint64}, "-1"},
		{Int96Value(Int96{1, 2, 3}), KindInt96, kindProbe{Int96: Int96{1, 2, 3}}, "INT96(1,2,3)"},
		{FloatValue(float32(math.Copysign(0, -1))), KindFloat, kindProbe{Float: 0x80000000}, "-0"},
		{DoubleValue(math.Inf(1)), KindDouble, kindProbe{Double: 0x7ff0000000000000}, "+Inf"},
		{ByteArrayValue([]byte("abc")), KindByteArray, kindProbe{Bytes: []byte("abc")}, "abc"},
		{FixedLenByteArrayValue(fixed), KindFixedLenByteArray, kindProbe{Bytes: fixed}, "\x01\x02\x03\x04"},
	}
	for i, c := range cases {
		if c.v.Kind() != c.kind {
			t.Errorf("case %d: kind %s, want %s", i, c.v.Kind(), c.kind)
		}
		absent, null := i == 2, i < 2
		if c.v.Absent() != absent || c.v.IsNull() != null {
			t.Errorf("case %d: absent %v null %v", i, c.v.Absent(), c.v.IsNull())
		}
		if got := probeValue(c.v); !reflect.DeepEqual(got, c.want) {
			t.Errorf("case %d: %+v, want %+v", i, got, c.want)
		}
		if c.v.String() != c.str {
			t.Errorf("case %d: %q, want %q", i, c.v.String(), c.str)
		}
		clone := c.v.Clone()
		if !equalValue(clone, c.v) || clone.Absent() != c.v.Absent() {
			t.Errorf("case %d: clone %v differs", i, clone)
		}
	}
	// A clone owns its bytes; the constructor references them.
	b := []byte("xyz")
	v := ByteArrayValue(b)
	clone := v.Clone()
	b[0] = 'X'
	if string(v.Bytes()) != "Xyz" || string(clone.Bytes()) != "xyz" {
		t.Fatalf("constructor %q, clone %q", v.Bytes(), clone.Bytes())
	}
	if ByteArrayValue(nil).IsNull() || ByteArrayValue(nil).Kind() != KindByteArray {
		t.Fatal("an empty byte array is a value, not null")
	}
	for k := KindNone; k <= KindFixedLenByteArray; k++ {
		if s := k.String(); s == "" || s[0] == 'K' {
			t.Errorf("kind %d: %q", k, s)
		}
	}
	if Kind(42).String() != "Kind(42)" {
		t.Error(Kind(42).String())
	}
}

type everyKindRecord struct {
	Key     []byte           `parquet:"key"`
	Bool    bool             `parquet:"bool"`
	I32     int32            `parquet:"i32"`
	I64     int64            `parquet:"i64"`
	I96     deprecated.Int96 `parquet:"i96"`
	F32     float32          `parquet:"f32"`
	F64     float64          `parquet:"f64"`
	Bytes   []byte           `parquet:"bytes"`
	Fixed   [3]byte          `parquet:"fixed"`
	OptI64  *int64           `parquet:"opt_i64,optional"`
	OptText *string          `parquet:"opt_text,optional"`
}

type keyOnlyRecord struct {
	Key []byte `parquet:"key"`
}

// TestColumnViewEveryKind reads a column of every physical kind, a nullable
// column and a column the second part lacks through Batch.Column: each view
// reports its kind and presence, its typed accessor of the right kind gives
// the stored value and every other accessor its zero value, Value(i) gives
// the same borrowed value, nulls are null and not absent, and absent values
// are absent and not null.
func TestColumnViewEveryKind(t *testing.T) {
	var records []everyKindRecord
	for i := range 6 {
		r := everyKindRecord{Key: []byte{'a', byte('0' + i)}, Bool: i%2 == 1, I32: int32(-i), I64: int64(i) << 40,
			I96: deprecated.Int96{uint32(i), 7, math.MaxUint32}, F32: float32(i) + 0.5, F64: -float64(i),
			Bytes: bytes.Repeat([]byte{0xff}, i), Fixed: [3]byte{byte(i), 0, 0xff}}
		if i%3 != 0 {
			n, s := int64(i), "t"+string(rune('0'+i))
			r.OptI64, r.OptText = &n, &s
		}
		records = append(records, r)
	}
	d := open(t, write(t, testutil.Dataset{Parts: []testutil.Part{
		{Rows: records},
		{Rows: []keyOnlyRecord{{[]byte("b0")}, {[]byte("b1")}}},
	}}), OpenOptions{})
	columns := []string{"bool", "i32", "i64", "i96", "f32", "f64", "bytes", "fixed", "opt_i64", "opt_text"}
	kinds := []Kind{KindBoolean, KindInt32, KindInt64, KindInt96, KindFloat, KindDouble, KindByteArray, KindFixedLenByteArray, KindInt64, KindByteArray}
	want := func(r everyKindRecord, c int) kindProbe {
		switch c {
		case 0:
			return kindProbe{Boolean: r.Bool}
		case 1:
			return kindProbe{Int32: r.I32, Uint32: uint32(r.I32)}
		case 2:
			return kindProbe{Int64: r.I64, Uint64: uint64(r.I64)}
		case 3:
			return kindProbe{Int96: Int96(r.I96)}
		case 4:
			return kindProbe{Float: math.Float32bits(r.F32)}
		case 5:
			return kindProbe{Double: math.Float64bits(r.F64)}
		case 6:
			return kindProbe{Bytes: r.Bytes}
		case 7:
			return kindProbe{Bytes: r.Fixed[:]}
		case 8:
			if r.OptI64 == nil {
				return kindProbe{}
			}
			return kindProbe{Int64: *r.OptI64, Uint64: uint64(*r.OptI64)}
		default:
			if r.OptText == nil {
				return kindProbe{}
			}
			return kindProbe{Bytes: []byte(*r.OptText)}
		}
	}
	norm := func(p kindProbe) kindProbe { // nil and empty bytes are one value for the comparison
		if len(p.Bytes) == 0 {
			p.Bytes = nil
		}
		return p
	}
	n := 0
	err := d.Scan(ctx, Query{Limit: 100, Columns: columns}, nil, func(b *Batch) error {
		for c := range columns {
			col := b.Column(c)
			if col.Len() != b.Len() {
				t.Fatalf("column %d: %d values of %d", c, col.Len(), b.Len())
			}
			for i := range b.Len() {
				row := n + i
				v := col.Value(i)
				if row >= len(records) { // the second part lacks every column
					if col.Present() || col.Kind() != KindNone || !v.Absent() || v.IsNull() || col.IsNull(i) ||
						!reflect.DeepEqual(probeView(col, i), kindProbe{}) || v.Kind() != KindNone {
						t.Fatalf("row %d column %d: not absent", row, c)
					}
					continue
				}
				r := records[row]
				null := c == 8 && r.OptI64 == nil || c == 9 && r.OptText == nil
				if !col.Present() || col.Kind() != kinds[c] || v.Absent() || v.IsNull() != null || col.IsNull(i) != null {
					t.Fatalf("row %d column %d: present %v kind %s null %v", row, c, col.Present(), col.Kind(), col.IsNull(i))
				}
				if wantKind := kinds[c]; null && v.Kind() != KindNone || !null && v.Kind() != wantKind {
					t.Fatalf("row %d column %d: value kind %s", row, c, v.Kind())
				}
				w := norm(want(r, c))
				// The view's accessor of the column's kind gives the value;
				// the others do not panic (their bits are unspecified, but
				// Bytes is nil and Int96 zero).
				got := norm(probeView(col, i))
				if !viewAgrees(kinds[c], got, w) {
					t.Fatalf("row %d column %d: view %+v, want %+v", row, c, got, w)
				}
				if got := norm(probeValue(v)); !reflect.DeepEqual(got, w) {
					t.Fatalf("row %d column %d: value %+v, want %+v", row, c, got, w)
				}
				if owned := b.Row(i).Values[c]; !equalValue(owned, v) {
					t.Fatalf("row %d column %d: owning %v, borrowed %v", row, c, owned, v)
				}
			}
		}
		n += b.Len()
		return nil
	})
	must(t, err)
	if n != len(records)+2 {
		t.Fatalf("%d rows", n)
	}
	// Index panics, as a slice's.
	must(t, d.Scan(ctx, Query{Limit: 1, Columns: []string{"i64"}}, nil, func(b *Batch) error {
		for _, i := range []int{-1, b.Len()} {
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("index %d did not panic", i)
					}
				}()
				_ = b.Column(0).Int64(i)
			}()
		}
		return nil
	}))
	var zero ColumnView
	if zero.Present() || zero.Len() != 0 || zero.Kind() != KindNone {
		t.Fatal("zero ColumnView")
	}
}

// viewAgrees reports whether a ColumnView probe of a column of kind k
// agrees with the probe of the value: on the accessors of k, and on Bytes
// and Int96 for every kind.
func viewAgrees(k Kind, got, want kindProbe) bool {
	switch k {
	case KindBoolean:
		return got.Boolean == want.Boolean && got.Bytes == nil && got.Int96 == (Int96{})
	case KindInt32:
		return got.Int32 == want.Int32 && got.Uint32 == want.Uint32 && got.Bytes == nil && got.Int96 == (Int96{})
	case KindInt64:
		return got.Int64 == want.Int64 && got.Uint64 == want.Uint64 && got.Bytes == nil && got.Int96 == (Int96{})
	case KindFloat:
		return got.Float == want.Float && got.Bytes == nil && got.Int96 == (Int96{})
	case KindDouble:
		return got.Double == want.Double && got.Bytes == nil && got.Int96 == (Int96{})
	case KindInt96:
		return got.Int96 == want.Int96 && got.Bytes == nil
	}
	return bytes.Equal(got.Bytes, want.Bytes) && got.Int96 == (Int96{})
}

// TestLogicalRoundTrip: every logical annotation a footer can carry, with
// its parameters, converts to Logical and back unchanged, and prints as
// parquet-go prints it.
func TestLogicalRoundTrip(t *testing.T) {
	units := []format.TimeUnit{{Value: &format.MilliSeconds{}}, {Value: &format.MicroSeconds{}}, {Value: &format.NanoSeconds{}}}
	values := []format.LogicalTypeValue{
		&format.StringType{}, &format.MapType{}, &format.ListType{}, &format.EnumType{},
		&format.DecimalType{Precision: 38, Scale: 9}, &format.DateType{},
		&format.IntType{BitWidth: 8, IsSigned: true}, &format.IntType{BitWidth: 64},
		&format.NullType{}, &format.JsonType{}, &format.BsonType{}, &format.UUIDType{}, &format.Float16Type{},
		&format.VariantType{}, &format.VariantType{SpecificationVersion: 1},
		&format.GeometryType{}, &format.GeometryType{CRS: "EPSG:4326"},
		&format.GeographyType{}, &format.GeographyType{CRS: "OGC:CRS83", Algorithm: format.Karney},
	}
	for _, u := range units {
		for _, utc := range []bool{false, true} {
			values = append(values, &format.TimeType{IsAdjustedToUTC: utc, Unit: u}, &format.TimestampType{IsAdjustedToUTC: utc, Unit: u})
		}
	}
	seen := map[LogicalKind]bool{}
	for _, v := range values {
		l := logicalOf(v)
		seen[l.Kind] = true
		back := l.format()
		if back == nil || !reflect.DeepEqual(back.Value, v) {
			t.Errorf("%s: back %+v", v, back)
		}
		if l.String() != v.String() {
			t.Errorf("%s: printed %q", v, l.String())
		}
		if l.Kind.String() == "" {
			t.Errorf("%s: no kind name", v)
		}
	}
	for k := LogicalString; k <= LogicalGeography; k++ {
		if !seen[k] {
			t.Errorf("%s not covered", k)
		}
	}
	if (Logical{}).String() != "NONE" || (Logical{}).format() != nil || logicalOf(nil) != (Logical{}) {
		t.Error("no annotation")
	}
	for r, s := range map[Repetition]string{RepetitionRequired: "REQUIRED", RepetitionOptional: "OPTIONAL", RepetitionRepeated: "REPEATED"} {
		if r.String() != s || Repetition(r) != Repetition(format.FieldRepetitionType(r)) {
			t.Errorf("%d: %q", r, r.String())
		}
	}
}

// TestLogicalKindValues: each LogicalKind keeps its number and its Parquet
// name, so a kind added later goes after the last; a number past the last
// prints as a number.
func TestLogicalKindValues(t *testing.T) {
	kinds := []struct {
		kind  LogicalKind
		value int
		name  string
	}{
		{LogicalNone, 0, "NONE"},
		{LogicalString, 1, "STRING"},
		{LogicalMap, 2, "MAP"},
		{LogicalList, 3, "LIST"},
		{LogicalEnum, 4, "ENUM"},
		{LogicalDecimal, 5, "DECIMAL"},
		{LogicalDate, 6, "DATE"},
		{LogicalTime, 7, "TIME"},
		{LogicalTimestamp, 8, "TIMESTAMP"},
		{LogicalInt, 9, "INT"},
		{LogicalNull, 10, "NULL"},
		{LogicalJSON, 11, "JSON"},
		{LogicalBSON, 12, "BSON"},
		{LogicalUUID, 13, "UUID"},
		{LogicalFloat16, 14, "FLOAT16"},
		{LogicalVariant, 15, "VARIANT"},
		{LogicalGeometry, 16, "GEOMETRY"},
		{LogicalGeography, 17, "GEOGRAPHY"},
		{LogicalUnrecognized, 18, "UNRECOGNIZED"},
	}
	for _, k := range kinds {
		if int(k.kind) != k.value || k.kind.String() != k.name {
			t.Errorf("%s is %d, want %s %d", k.kind, int(k.kind), k.name, k.value)
		}
	}
	if len(logicalNames) != len(kinds) {
		t.Errorf("%d names, want %d", len(logicalNames), len(kinds))
	}
	if got := LogicalKind(len(kinds)).String(); got != "LogicalKind(19)" {
		t.Errorf("past the last: %q", got)
	}
}

// TestColumnsConvertedTypeExact: each legacy converted type normalizes to
// the exact Logical, parameters included, and a column's own types map
// one-for-one from the footer's physical type and repetition.
func TestColumnsConvertedTypeExact(t *testing.T) {
	cases := []struct {
		typ       format.Type
		converted deprecated.ConvertedType
		want      Logical
	}{
		{format.ByteArray, deprecated.UTF8, Logical{Kind: LogicalString}},
		{format.Int32, deprecated.TimeMillis, Logical{Kind: LogicalTime, Unit: TimeUnitMillis, AdjustedToUTC: true}},
		{format.Int64, deprecated.TimestampMicros, Logical{Kind: LogicalTimestamp, Unit: TimeUnitMicros, AdjustedToUTC: true}},
		{format.Int32, deprecated.Uint16, Logical{Kind: LogicalInt, BitWidth: 16}},
		{format.Int64, deprecated.Int64, Logical{Kind: LogicalInt, BitWidth: 64, Signed: true}},
		{format.FixedLenByteArray, deprecated.Decimal, Logical{Kind: LogicalDecimal, Precision: 18, Scale: 4}},
		{format.FixedLenByteArray, deprecated.Interval, Logical{Kind: LogicalUnrecognized}},
	}
	for _, c := range cases {
		se := format.SchemaElement{Name: "v", Type: thrift.New(c.typ), RepetitionType: thrift.New(format.Repeated),
			ConvertedType: thrift.New(c.converted), Precision: thrift.New[int32](18), Scale: thrift.New[int32](4)}
		if c.typ == format.FixedLenByteArray {
			se.TypeLength = thrift.New[int32](12)
		}
		col := columnOf(&se, "v")
		if col.Logical != c.want || col.Type.String() != c.typ.String() || col.Repetition != RepetitionRepeated || !col.Key {
			t.Errorf("converted %d: %+v, want %+v", c.converted, col, c.want)
		}
		if c.typ == format.FixedLenByteArray && col.Length != 12 {
			t.Errorf("length %d", col.Length)
		}
	}
	group := format.SchemaElement{Name: "g", NumChildren: thrift.New[int32](1), RepetitionType: thrift.New(format.Optional)}
	if col := columnOf(&group, "key"); !col.Group || col.Type != KindNone || col.Repetition != RepetitionOptional || col.String() != "g group OPTIONAL" {
		t.Errorf("group: %+v %q", col, col.String())
	}
}

// TestTypedValues pins what typedBits relies on in parquet-go: the layout
// of a page's encoding.Values for every physical type. Values decoded
// through it read back what parquet-go's own accessor for their kind
// returns, signaling NaNs, negative zeros, INT96 and empty bytes included,
// and a byte value borrows the page's bytes.
func TestTypedValues(t *testing.T) {
	snan32, snan64 := uint32(0x7f800001), uint64(0x7ff0000000000001)
	for _, test := range []struct {
		typ    parquet.Type
		values []parquet.Value
	}{
		{parquet.BooleanType, []parquet.Value{parquet.BooleanValue(false), parquet.BooleanValue(true), parquet.BooleanValue(true), parquet.BooleanValue(false),
			parquet.BooleanValue(true), parquet.BooleanValue(false), parquet.BooleanValue(false), parquet.BooleanValue(true), parquet.BooleanValue(true)}},
		{parquet.Int32Type, []parquet.Value{parquet.Int32Value(0), parquet.Int32Value(-1), parquet.Int32Value(math.MinInt32), parquet.Int32Value(math.MaxInt32)}},
		{parquet.Int64Type, []parquet.Value{parquet.Int64Value(math.MinInt64), parquet.Int64Value(-1), parquet.Int64Value(math.MaxInt64)}},
		{parquet.Int96Type, []parquet.Value{parquet.Int96Value(deprecated.Int96{1, 0xffffffff, 0x80000000}), parquet.Int96Value(deprecated.Int96{})}},
		{parquet.FloatType, []parquet.Value{parquet.FloatValue(math.Float32frombits(snan32)), parquet.FloatValue(float32(math.Copysign(0, -1))), parquet.FloatValue(float32(math.Inf(-1)))}},
		{parquet.DoubleType, []parquet.Value{parquet.DoubleValue(math.Float64frombits(snan64)), parquet.DoubleValue(math.Copysign(0, -1)), parquet.DoubleValue(math.NaN())}},
		{parquet.ByteArrayType, []parquet.Value{parquet.ByteArrayValue(nil), parquet.ByteArrayValue([]byte{0, 0xff}), parquet.ByteArrayValue([]byte{}), parquet.ByteArrayValue([]byte("abc"))}},
		{parquet.FixedLenByteArrayType(3), []parquet.Value{parquet.FixedLenByteArrayValue([]byte{1, 2, 3}), parquet.FixedLenByteArrayValue([]byte{0, 0, 0})}},
	} {
		buf := test.typ.NewColumnBuffer(0, len(test.values))
		if _, err := buf.WriteValues(test.values); err != nil {
			t.Fatal(err)
		}
		page := buf.Page().Data()
		raw, offsets := page.Data()
		kind := kindOf(test.typ.Kind())
		v := columnValues{bits: make([]uint64, len(test.values)), kind: kind}
		if !v.typedBits(test.typ.Length(), raw, offsets) {
			t.Fatalf("%s: typedBits refused %d values", test.typ, len(test.values))
		}
		col := view(&v)
		for i, pv := range test.values {
			got := col.Value(i)
			ok := got.Kind() == kind && !got.IsNull()
			switch pv.Kind() {
			case parquet.Boolean:
				ok = ok && got.Boolean() == pv.Boolean() && col.Boolean(i) == pv.Boolean()
			case parquet.Int32:
				ok = ok && got.Int32() == pv.Int32() && col.Int32(i) == pv.Int32() && col.Uint32(i) == pv.Uint32()
			case parquet.Int64:
				ok = ok && got.Int64() == pv.Int64() && col.Int64(i) == pv.Int64() && col.Uint64(i) == pv.Uint64()
			case parquet.Int96:
				ok = ok && got.Int96() == Int96(pv.Int96()) && col.Int96(i) == Int96(pv.Int96())
			case parquet.Float:
				ok = ok && math.Float32bits(got.Float()) == math.Float32bits(pv.Float()) && math.Float32bits(col.Float(i)) == math.Float32bits(pv.Float())
			case parquet.Double:
				ok = ok && math.Float64bits(got.Double()) == math.Float64bits(pv.Double()) && math.Float64bits(col.Double(i)) == math.Float64bits(pv.Double())
			case parquet.ByteArray, parquet.FixedLenByteArray:
				b := col.Bytes(i)
				ok = ok && bytes.Equal(got.Bytes(), pv.ByteArray()) && bytes.Equal(b, pv.ByteArray()) && b != nil &&
					(len(b) == 0 || &b[0] == &raw[offsetOf(raw, b)])
			}
			if !ok {
				t.Errorf("%s value %d (%v): read back %v", test.typ, i, pv, got)
			}
			if c := got.Clone(); !equalValue(c, got) {
				t.Errorf("%s value %d: clone %v", test.typ, i, c)
			}
		}
		if more := (columnValues{bits: make([]uint64, len(test.values)+9), kind: kind}); more.typedBits(test.typ.Length(), raw, offsets) {
			t.Errorf("%s: typedBits read more values than the page holds", test.typ)
		}
	}
}

// offsetOf returns the offset of b's first byte in raw, which holds it.
func offsetOf(raw, b []byte) int {
	return int(uintptr(unsafe.Pointer(&b[0])) - uintptr(unsafe.Pointer(&raw[0])))
}

// A null and an absent value read as such through a view, and their typed
// accessors return zero values.
func TestTypedNulls(t *testing.T) {
	compact := columnValues{bits: []uint64{2<<32 | 1}, data: []byte("xyz"), kind: KindByteArray}
	v := compact.expand([]byte{0, 1, 0}, make([]uint64, 3))
	col := view(&v)
	if !col.IsNull(0) || col.IsNull(1) || !col.IsNull(2) || col.Bytes(0) != nil || string(col.Bytes(1)) != "z" || !col.Value(2).IsNull() {
		t.Fatalf("byte nulls: %v %v %v", col.Value(0), col.Value(1), col.Value(2))
	}
	compact = columnValues{bits: []uint64{7}, kind: KindInt64}
	v = compact.expand([]byte{1, 0}, make([]uint64, 2))
	col = view(&v)
	if col.IsNull(0) || !col.IsNull(1) || col.Int64(0) != 7 || col.Int64(1) != 0 || !col.Value(1).IsNull() {
		t.Fatal("numeric nulls")
	}
	absent := absentValues(2)
	col = view(&absent)
	if col.Present() || col.IsNull(1) || !col.Value(1).Absent() || col.Int64(1) != 0 || col.Bytes(1) != nil || col.Len() != 2 {
		t.Fatal("absent values")
	}
	var zero ColumnView
	if zero.Present() || zero.Len() != 0 || zero.Kind() != KindNone {
		t.Fatal("zero view")
	}
}

// A chunk kept open holds its dictionary's typed values as well as the
// dictionary, and a dictionary-encoded page's bytes are the dictionary's.
func TestHeldCountsTypedDictionary(t *testing.T) {
	c := testChunk(parquet.ByteArrayType)
	c.dict = parquet.ByteArrayType.NewDictionary(0, 2, parquet.ByteArrayType.NewValues([]byte("abcd"), []uint32{0, 2, 4}))
	c.dictRead = true
	dict, err := c.typedDictionary(c.dict)
	must(t, err)
	page := columnValues{bits: []uint64{dict.bits[1], dict.bits[0], dict.bits[1]}, data: dict.data, kind: KindByteArray}
	cp := &columnPages{c: c, bytes: page.memory(c.dictValues)}
	if cp.bytes != 3*8 {
		t.Fatalf("a dictionary-encoded page holds %d bytes, want its bits alone", cp.bytes)
	}
	if want := 3*8 + c.dict.Page().Size() + 2*8; cp.held() != want {
		t.Fatalf("held %d, want %d", cp.held(), want)
	}
}

// FIXED_LEN_BYTE_ARRAY values are found by index, however many bytes a
// page decodes to.
func TestFixedWidthValuesByIndex(t *testing.T) {
	raw := []byte("aaaabbbbcccc")
	v := columnValues{bits: make([]uint64, 3), kind: KindFixedLenByteArray}
	if !v.typedBits(4, raw, nil) || v.width != 4 || v.bits[2] != 2 {
		t.Fatalf("typed %+v", v)
	}
	expanded := v.expand([]byte{1, 0, 1, 1}, make([]uint64, 4))
	col := view(&expanded)
	if string(col.Bytes(0)) != "aaaa" || col.Bytes(1) != nil || string(col.Bytes(3)) != "cccc" || col.Value(2).Kind() != KindFixedLenByteArray {
		t.Fatalf("fixed-width values %q %q %q", col.Bytes(0), col.Bytes(2), col.Bytes(3))
	}
}

// typedBits refuses values that do not hold exactly as many values as
// rows: a byte value past the bytes, offsets that go back, a length that
// is not that of n fixed-width values, and a kind it does not know. Sizes
// are compared in 64 bits: an offset of 2 GiB or more, or a width times n
// past 2^31, would wrap on a 32-bit platform.
func TestTypedBitsRefusesWrongSizes(t *testing.T) {
	refused := func(name string, kind Kind, n, size int, raw []byte, offsets []uint32) {
		t.Helper()
		v := columnValues{bits: make([]uint64, n), kind: kind}
		if v.typedBits(size, raw, offsets) {
			t.Errorf("%s: typedBits accepted %d %s values from %d bytes", name, n, kind, len(raw))
		}
	}
	refused("an offset past the bytes", KindByteArray, 1, 0, []byte("ab"), []uint32{0, 3})
	refused("an offset of 2 GiB", KindByteArray, 1, 0, []byte("ab"), []uint32{0, 1 << 31})
	refused("decreasing offsets", KindByteArray, 2, 0, []byte("ab"), []uint32{0, 2, 1})
	refused("too few offsets", KindByteArray, 2, 0, []byte("ab"), []uint32{0, 2})
	refused("short Booleans", KindBoolean, 9, 0, []byte{0xff}, nil)
	for _, test := range []struct {
		kind  Kind
		width int
	}{
		{KindInt32, 4}, {KindFloat, 4}, {KindInt64, 8}, {KindDouble, 8}, {KindInt96, 12}, {KindFixedLenByteArray, 5},
	} {
		for _, length := range []int{3*test.width - 1, 3*test.width + 1, 4 * test.width} {
			refused(fmt.Sprintf("%d bytes", length), test.kind, 3, test.width, make([]byte, length), nil)
		}
	}
	refused("a width of 0", KindFixedLenByteArray, 3, 0, nil, nil)
	refused("a width times n of 2^32", KindFixedLenByteArray, 1<<12, 1<<20, nil, nil)
	refused("an unknown kind", KindNone, 3, 4, make([]byte, 12), nil)
	refused("an unknown kind", Kind(99), 3, 4, make([]byte, 12), nil)
}

// int32Record has an INT32 column plain, dictionary-encoded and optional.
type int32Record struct {
	Key   []byte `parquet:"key"`
	Plain int32  `parquet:"plain"`
	Dict  int32  `parquet:"dict,dict"`
	Opt   *int32 `parquet:"opt,optional"`
}

// A negative INT32 reads as the same number through ColumnView.Int64 as
// through Int32, and Uint64 as its two's complement in 64 bits, whether
// the page is plain, dictionary-encoded or holds nulls: a sum of an INT32
// column through Int64 is the column's sum.
func TestInt32ThroughInt64(t *testing.T) {
	numbers := []int32{-5, 7, math.MinInt32, math.MaxInt32, -1}
	var records []int32Record
	for i, n := range numbers {
		r := int32Record{Key: []byte{'k', byte('0' + i)}, Plain: n, Dict: n}
		if i != 1 {
			r.Opt = &numbers[i]
		}
		records = append(records, r)
	}
	d := open(t, write(t, testutil.Dataset{Parts: []testutil.Part{{Rows: records}}}), OpenOptions{})
	must(t, d.Scan(ctx, Query{Limit: 100, Columns: []string{"plain", "dict", "opt"}}, nil, func(b *Batch) error {
		for c := range 3 {
			col := b.Column(c)
			for i := range b.Len() {
				n := numbers[i]
				if c == 2 && i == 1 {
					n = 0 // a null
				}
				if col.Int32(i) != n || col.Uint32(i) != uint32(n) || col.Int64(i) != int64(n) || col.Uint64(i) != uint64(int64(n)) {
					t.Errorf("column %d row %d: Int32 %d Uint32 %d Int64 %d Uint64 %d, want %d", c, i, col.Int32(i), col.Uint32(i), col.Int64(i), col.Uint64(i), n)
				}
				if v := col.Value(i); v.Int32() != n || v.Int64() != 0 {
					t.Errorf("column %d row %d: value %v", c, i, v)
				}
			}
		}
		return nil
	}))
}

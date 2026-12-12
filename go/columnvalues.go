// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"encoding/binary"
	"unsafe"
)

// columnValues are the decoded values of a column's rows, one per row, in
// storage that holds no pointer per value: decoding a page writes plain
// words, which the garbage collector neither scans nor guards with write
// barriers.
//
// A slice of columnValues is a window of rows: bits, and levels when not
// nil, have one element per row of the window, and data is shared.
type columnValues struct {
	// bits are row i's value: a BOOLEAN's 0 or 1; an INT32 sign-extended,
	// as parquet-go's values hold it, so that ColumnView.Int64 reads the
	// same number; a FLOAT's 32 bits, zero-extended; an INT64's or DOUBLE's
	// 64 bits. Of a BYTE_ARRAY they locate its bytes in data: their offset
	// in the high 32 bits, their length in the low 32 (parquet-go's offsets
	// are 32-bit). Of a FIXED_LEN_BYTE_ARRAY or INT96 they are its index j:
	// its bytes are data[j*width:][:width]. nullBytes for a null byte value;
	// a numeric null's bits are zero.
	bits []uint64
	// levels are the rows' definition levels, 0 for a null and 1 for a
	// value; nil when no row of the page is null.
	levels []byte
	// data holds the bytes byte values locate: the decoded page's, or the
	// chunk's dictionary's.
	data []byte
	// width is the size of a FIXED_LEN_BYTE_ARRAY's or INT96's values; 0
	// for any other kind.
	width int
	// kind is the column's physical type; KindNone for a column the
	// row's part lacks (COL-2), whose values are absent and take no storage.
	kind Kind
}

// nullBytes is the bits of a null byte value: no value's bytes have both
// that offset and that length.
const nullBytes = ^uint64(0)

// absentBits back every column that is not present: zero bits, never
// written. A batch projecting such a column holds at most this many rows
// (batcher.walk), so a column a part lacks takes no storage however long
// the batches of other columns are.
var absentBits [4096]uint64

// absentValues returns the values of n rows of a column the part lacks; n
// is at most len(absentBits).
func absentValues(n int) columnValues { return columnValues{bits: absentBits[:n:n]} }

// len returns the number of rows.
func (v *columnValues) len() int { return len(v.bits) }

// slice returns the values of rows [lo, hi).
func (v *columnValues) slice(lo, hi int) columnValues {
	s := *v
	s.bits = v.bits[lo:hi:hi]
	if v.levels != nil {
		s.levels = v.levels[lo:hi:hi]
	}
	return s
}

// isBytes reports whether the column's values are bytes.
func (v *columnValues) isBytes() bool {
	return v.kind == KindByteArray || v.kind == KindFixedLenByteArray || v.kind == KindInt96
}

// isNull reports whether row i is a null stored in the column.
func (v *columnValues) isNull(i int) bool { return v.levels != nil && v.levels[i] == 0 }

// nulls returns the number of null rows.
func (v *columnValues) nulls() int64 {
	n := int64(0)
	for _, level := range v.levels {
		n += int64(1 - level)
	}
	return n
}

// value returns row i's value, borrowed.
func (v *columnValues) value(i int) Value {
	bits := v.bits[i]
	switch {
	case v.kind == KindNone:
		return Value{absent: true}
	case v.isNull(i):
		return Value{}
	case !v.isBytes():
		return Value{u64: bits, kind: v.kind}
	}
	b := v.bytesAt(bits)
	return Value{ptr: unsafe.SliceData(b), u64: uint64(len(b)), kind: v.kind}
}

// bytesAt returns the bytes that bits locate in data, nil for nullBytes.
func (v *columnValues) bytesAt(bits uint64) []byte {
	switch {
	case bits == nullBytes:
		return nil
	case v.width > 0:
		at := int(bits) * v.width
		return v.data[at : at+v.width : at+v.width]
	}
	at, n := bits>>32, bits&0xffffffff
	return v.data[at : at+n : at+n]
}

// memory is the memory the values take, their bytes included unless they
// are dict's, the chunk's dictionary, which is counted with it.
func (v *columnValues) memory(dict *columnValues) int64 {
	size := int64(len(v.bits))*8 + int64(len(v.levels))
	if dict == nil || unsafe.SliceData(v.data) != unsafe.SliceData(dict.data) {
		size += int64(len(v.data))
	}
	return size
}

// expand returns, in out, which has a row for each level, the values of
// rows whose levels are given: those of compact, which holds one per
// level 1, in order, and null for each level 0.
func (compact *columnValues) expand(levels []byte, out []uint64) columnValues {
	null := uint64(0)
	if compact.isBytes() {
		null = nullBytes
	}
	for i, j := 0, 0; i < len(levels); i++ {
		if levels[i] == 0 {
			out[i] = null
			continue
		}
		out[i] = compact.bits[j]
		j++
	}
	return columnValues{bits: out, levels: levels, data: compact.data, width: compact.width, kind: compact.kind}
}

// typedBits sets v.bits, v.data and v.width to the len(v.bits) values that
// raw and offsets hold, in the layout of parquet-go's encoding.Values of
// v.kind (size bytes each for a FIXED_LEN_BYTE_ARRAY): numbers in the
// host's byte order, as Go slices of them hold them. It reports false when
// they do not hold exactly that many values, or for a kind it does not
// know. Sizes are compared in 64 bits, so that no product or offset wraps
// on a 32-bit platform.
func (v *columnValues) typedBits(size int, raw []byte, offsets []uint32) bool {
	bits := v.bits
	n := len(bits)
	switch v.kind {
	case KindBoolean:
		if int64(len(raw)) < (int64(n)+7)/8 {
			return false
		}
		for i := range bits {
			bits[i] = uint64(raw[i>>3] >> (i & 7) & 1)
		}
		return true
	case KindInt32:
		if int64(len(raw)) != 4*int64(n) {
			return false
		}
		for i := range bits {
			bits[i] = uint64(int64(int32(binary.NativeEndian.Uint32(raw[4*i:]))))
		}
		return true
	case KindFloat:
		if int64(len(raw)) != 4*int64(n) {
			return false
		}
		for i := range bits {
			bits[i] = uint64(binary.NativeEndian.Uint32(raw[4*i:]))
		}
		return true
	case KindInt64, KindDouble:
		if int64(len(raw)) != 8*int64(n) {
			return false
		}
		for i := range bits {
			bits[i] = binary.NativeEndian.Uint64(raw[8*i:])
		}
		return true
	case KindByteArray:
		if len(offsets) != n+1 || uint64(offsets[n]) > uint64(len(raw)) {
			return false
		}
		for i := range bits {
			if offsets[i] > offsets[i+1] {
				return false
			}
			bits[i] = uint64(offsets[i])<<32 | uint64(offsets[i+1]-offsets[i])
		}
		v.data = raw
		return true
	case KindInt96:
		size = 12
	case KindFixedLenByteArray:
		// size is the column's TypeLength.
	default:
		return false
	}
	// FIXED_LEN_BYTE_ARRAY and INT96: values of size bytes, end to end.
	if size <= 0 || int64(len(raw)) != int64(size)*int64(n) {
		return false
	}
	for i := range bits {
		bits[i] = uint64(i)
	}
	v.data, v.width = raw, size
	return true
}

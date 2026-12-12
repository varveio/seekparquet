// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"testing"
)

// pageKeys.ascii finds a byte at or above 0x80 wherever it lies among the
// keys, in a whole word or the bytes after the last, and looks at no byte
// outside them.
func TestPageKeysASCII(t *testing.T) {
	for n := range 25 {
		keys := bytes.Repeat([]byte{0x7f}, n)
		// Stale bytes around the keys, as reused scratch can hold.
		data := append(append([]byte{0xff, 0xff}, keys...), 0xff)
		page := pageKeys{data: data, offsets: []uint32{2, uint32(2 + n/2), uint32(2 + n)}}
		if !page.ascii() {
			t.Fatalf("%d ASCII bytes: not ASCII", n)
		}
		for at := range n {
			for _, b := range []byte{0x80, 0xff} {
				data[2+at] = b
				if page.ascii() {
					t.Fatalf("%d bytes, %#x at %d: ASCII", n, b, at)
				}
			}
			data[2+at] = 0x7f
		}
	}
	if !(&pageKeys{}).ascii() {
		t.Fatal("no keys: not ASCII")
	}
}

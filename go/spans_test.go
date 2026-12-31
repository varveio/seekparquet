// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
)

// selectsAny reports whether some span of spans selects key, by the
// definition.
func selectsAny(spans []Span, key []byte) bool {
	return slices.ContainsFunc(spans, func(sp Span) bool { return selects(sp, key) })
}

// spanKeys returns every key of one to three bytes of an alphabet with the
// least and greatest bytes.
func spanKeys() [][]byte {
	var out [][]byte
	last := [][]byte{{}}
	for range 3 {
		var next [][]byte
		for _, k := range last {
			for _, c := range []byte{0x00, 0x01, 'a', 'b', 0xff} {
				next = append(next, append(bytes.Clone(k), c))
			}
		}
		out, last = append(out, next...), next
	}
	return out
}

// keysAround returns keys with, for each bound of the span sets, the bound
// and the least key above it, and the least key past each prefix: with
// them, two canonical sets that differ differ on a key.
func keysAround(keys [][]byte, sets ...[]Span) [][]byte {
	keys = slices.Clone(keys)
	for _, set := range sets {
		for _, sp := range set {
			past := bytes.TrimRight(sp.Prefix, "\xff")
			if n := len(past); n > 0 {
				past = append(bytes.Clone(past[:n-1]), past[n-1]+1)
			}
			for _, b := range [][]byte{sp.Prefix, past, sp.Start, sp.End} {
				if len(b) > 0 {
					keys = append(keys, b)
				}
				keys = append(keys, append(bytes.Clone(b), 0))
			}
		}
	}
	return keys
}

// checkCanonical fails the test unless spans are in the canonical form
// UnionSpans documents.
func checkCanonical(t *testing.T, what string, spans []Span) {
	t.Helper()
	if spans != nil && len(spans) == 0 {
		t.Fatalf("%s: an empty result that is not nil", what)
	}
	for i, sp := range spans {
		switch {
		case sp.Prefix != nil || sp.StartExclusive:
			t.Fatalf("%s: span %d keeps a prefix or an exclusive start: %+v", what, i, spans)
		case sp.Start == nil && i > 0, sp.End == nil && i < len(spans)-1:
			t.Fatalf("%s: span %d is unbounded inside the result: %+v", what, i, spans)
		case sp.Start != nil && bytes.Compare(sp.Start, []byte{0}) <= 0:
			t.Fatalf("%s: span %d starts at %q, want nil", what, i, sp.Start)
		case sp.End != nil && (len(sp.End) == 0 || bytes.Compare(sp.Start, sp.End) >= 0):
			t.Fatalf("%s: span %d selects no key: %+v", what, i, spans)
		case i > 0 && bytes.Compare(spans[i-1].End, sp.Start) >= 0:
			t.Fatalf("%s: span %d overlaps or adjoins the one before: %+v", what, i, spans)
		}
	}
	if len(spans) > 0 {
		if _, err := checkReplaceSpans(spans); err != nil {
			t.Fatalf("%s: ReplaceSpans refuses the result: %v", what, err)
		}
	}
}

// checkSpanAlgebra checks the three operations on a and b against
// membership, key by key, and their results' form.
func checkSpanAlgebra(t *testing.T, keys [][]byte, a, b []Span) {
	t.Helper()
	union, both, minus := UnionSpans(a), IntersectSpans(a, b), SubtractSpans(a, b)
	joined := UnionSpans(slices.Concat(a, b))
	what := fmt.Sprintf("a=%+v b=%+v", a, b)
	for name, got := range map[string][]Span{"union": union, "intersection": both, "difference": minus, "joined union": joined} {
		checkCanonical(t, name+" of "+what, got)
	}
	for _, key := range keysAround(keys, a, b, union, both, minus, joined) {
		inA, inB := selectsAny(a, key), selectsAny(b, key)
		if got := selectsAny(union, key); got != inA {
			t.Fatalf("union of %s: %q selected %v, want %v: %+v", what, key, got, inA, union)
		}
		if got := selectsAny(both, key); got != (inA && inB) {
			t.Fatalf("intersection of %s: %q selected %v, want %v: %+v", what, key, got, inA && inB, both)
		}
		if got := selectsAny(minus, key); got != (inA && !inB) {
			t.Fatalf("difference of %s: %q selected %v, want %v: %+v", what, key, got, inA && !inB, minus)
		}
		if got := selectsAny(joined, key); got != (inA || inB) {
			t.Fatalf("joined union of %s: %q selected %v, want %v: %+v", what, key, got, inA || inB, joined)
		}
	}
}

// edgeSpans are spans at the ends of the key space and with bounds one key
// apart.
func edgeSpans() []Span {
	k, k0 := []byte("k"), []byte("k\x00")
	return []Span{
		{},
		{Start: []byte{}},
		{Start: []byte{}, StartExclusive: true},
		{StartExclusive: true},
		{Start: []byte{0}},
		{Start: []byte{0}, StartExclusive: true},
		{Start: []byte{0, 0}},
		{End: []byte{}},
		{End: []byte{0}},
		{End: []byte{0, 0}},
		KeySpan(nil),
		KeySpan([]byte{0}),
		KeySpan([]byte{0, 0}),
		KeySpan(k),
		KeySpan([]byte{0xff}),
		{Start: k, StartExclusive: true, End: k0},
		{Start: k, StartExclusive: true},
		{Start: k, End: k},
		{Start: k0, End: k},
		{End: k},
		{Start: k},
		{End: k0},
		PrefixSpan(nil),
		PrefixSpan([]byte{}),
		PrefixSpan([]byte{0}),
		PrefixSpan(k),
		PrefixSpan([]byte{0xff}),
		PrefixSpan([]byte{0xff, 0xff}),
		PrefixSpan([]byte{'k', 0xff}),
		{Prefix: k, Start: k, StartExclusive: true},
		{Prefix: k, Start: []byte("a"), StartExclusive: true, End: []byte("kz")},
		{Prefix: k, Start: []byte("l")},
		{Prefix: k, End: []byte("a")},
		{Prefix: []byte{0xff}, Start: []byte{0xff, 1}, End: []byte{0xff, 0xff}},
	}
}

// TestSpanAlgebraEdges checks every pair of the edge spans.
func TestSpanAlgebraEdges(t *testing.T) {
	keys := spanKeys()
	checkSpanAlgebra(t, keys, nil, nil)
	for _, a := range edgeSpans() {
		checkSpanAlgebra(t, keys, []Span{a}, nil)
		checkSpanAlgebra(t, keys, nil, []Span{a})
		for _, b := range edgeSpans() {
			checkSpanAlgebra(t, keys, []Span{a}, []Span{b})
		}
	}
}

// TestSpanAlgebraRandom checks random sets of spans, whose bounds are short
// strings of few bytes so that they meet often.
func TestSpanAlgebraRandom(t *testing.T) {
	keys := spanKeys()
	rng := rand.New(rand.NewSource(1))
	bound := func() []byte {
		if rng.Intn(6) == 0 {
			return nil
		}
		b := make([]byte, rng.Intn(4))
		for i := range b {
			b[i] = []byte{0x00, 0x01, 'a', 'b', 0xff}[rng.Intn(5)]
		}
		return b
	}
	set := func() []Span {
		out := make([]Span, rng.Intn(7))
		for i := range out {
			switch rng.Intn(5) {
			case 0:
				out[i] = KeySpan(bound())
			case 1:
				out[i] = PrefixSpan(bound())
			case 2:
				out[i] = Span{Prefix: bound(), Start: bound(), StartExclusive: rng.Intn(2) == 0, End: bound()}
			default:
				out[i] = Span{Start: bound(), StartExclusive: rng.Intn(2) == 0, End: bound()}
			}
		}
		return out
	}
	n := 3000
	if testing.Short() {
		n = 300
	}
	for range n {
		checkSpanAlgebra(t, keys, set(), set())
	}
}

// TestSpanAlgebraForms pins results as they are written, nil and empty
// bounds apart.
func TestSpanAlgebraForms(t *testing.T) {
	k, k0 := []byte("k"), []byte("k\x00")
	for _, c := range []struct {
		name      string
		got, want []Span
	}{
		{"every key", UnionSpans([]Span{{}}), []Span{{}}},
		{"no spans", UnionSpans(nil), nil},
		{"spans of no key", UnionSpans([]Span{{End: []byte{}}, {End: []byte{0}}, KeySpan(nil), {Start: k, StartExclusive: true, End: k0}}), nil},
		{"the least key", UnionSpans([]Span{{Start: []byte{0}, End: k}}), []Span{{End: k}}},
		{"the second key", UnionSpans([]Span{{Start: []byte{0}, StartExclusive: true}}), []Span{{Start: []byte{0, 0}}}},
		{"adjacent", UnionSpans([]Span{{Start: k}, {End: k}}), []Span{{}}},
		{"one key apart", UnionSpans([]Span{{Start: k, StartExclusive: true}, {End: k}}), []Span{{End: k}, {Start: k0}}},
		{"prefix", UnionSpans([]Span{PrefixSpan([]byte("b"))}), []Span{{Start: []byte("b"), End: []byte("c")}}},
		{"unbounded prefix", UnionSpans([]Span{PrefixSpan([]byte{0xff, 0xff})}), []Span{{Start: []byte{0xff, 0xff}}}},
		{"a key out of every key", SubtractSpans([]Span{{}}, []Span{KeySpan(k)}), []Span{{End: k}, {Start: k0}}},
		{"a prefix out of a prefix", SubtractSpans([]Span{PrefixSpan([]byte("a/"))}, []Span{PrefixSpan([]byte("a/b/"))}), []Span{{Start: []byte("a/"), End: []byte("a/b/")}, {Start: []byte("a/b0"), End: []byte("a0")}}},
		{"all out", SubtractSpans([]Span{KeySpan(k)}, []Span{{}}), nil},
		{"disjoint", IntersectSpans([]Span{{End: k}}, []Span{{Start: k}}), nil},
	} {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s: %#v, want %#v", c.name, c.got, c.want)
		}
	}
}

// TestSpanAlgebraOwnsBytes: the operations leave the slices they are given
// as they were, spare capacity included, and no bound of a result shares
// bytes with an input or another bound.
func TestSpanAlgebraOwnsBytes(t *testing.T) {
	// Every bound has room behind it, of bytes no operation writes.
	bound := func(s string) []byte { return []byte(s + "\xee\xee")[:len(s)] }
	inputs := func() [2][]Span {
		return [2][]Span{{
			{Start: bound("m"), StartExclusive: true, End: bound("t")},
			{Prefix: bound("c")},
			{Start: bound("a"), End: bound("b")},
			{Start: bound("s"), End: bound("w")},
		}, {
			{Start: bound("ce"), End: bound("cg")},
			{Prefix: bound("n")},
		}}
	}
	bounds := func(spans []Span) (out [][]byte) {
		for _, sp := range spans {
			for _, b := range [][]byte{sp.Prefix, sp.Start, sp.End} {
				out = append(out, b[:cap(b)])
			}
		}
		return out
	}
	copied := func(bounds [][]byte) (out [][]byte) {
		for _, b := range bounds {
			out = append(out, bytes.Clone(b))
		}
		return out
	}
	for name, op := range map[string]func(a, b []Span) []Span{
		"union":        func(a, _ []Span) []Span { return UnionSpans(a) },
		"intersection": IntersectSpans,
		"difference":   SubtractSpans,
	} {
		in, fresh := inputs(), inputs()
		got := op(in[0], in[1])
		if len(got) == 0 || !reflect.DeepEqual(in, fresh) {
			t.Fatalf("%s: %+v, its inputs then %+v", name, got, in)
		}
		all := slices.Concat(bounds(in[0]), bounds(in[1]), bounds(got))
		for i := range fresh {
			if !reflect.DeepEqual(bounds(in[i]), bounds(fresh[i])) {
				t.Fatalf("%s wrote behind its inputs' bounds: %q", name, bounds(in[i]))
			}
		}
		for i, b := range all {
			want := copied(all)
			for j := range b {
				b[j] ^= 0xff
				want[i][j] ^= 0xff
			}
			if !reflect.DeepEqual(all, want) {
				t.Fatalf("%s: bound %d shares bytes with another: %q, want %q", name, i, all, want)
			}
		}
	}
}

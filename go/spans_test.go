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

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// selectsAny reports whether some span of spans selects key, by the
// definition.
func selectsAny(spans []Span, key []byte) bool {
	return slices.ContainsFunc(spans, func(sp Span) bool { return selects(sp, key) })
}

// keysAround returns the least key and, for each bound of the span sets, the
// bound, the least key above it, and the least key past each prefix. Whether
// a set selects a key changes only at one of these.
func keysAround(sets ...[]Span) [][]byte {
	keys := [][]byte{{0}}
	for _, sp := range slices.Concat(sets...) {
		past := bytes.Clone(sp.Prefix)
		for len(past) > 0 && past[len(past)-1] == 0xff {
			past = past[:len(past)-1]
		}
		if n := len(past); n > 0 {
			past[n-1]++
		}
		for _, b := range [][]byte{sp.Prefix, past, sp.Start, sp.End} {
			if len(b) > 0 {
				keys = append(keys, b, append(bytes.Clone(b), 0))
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
func checkSpanAlgebra(t *testing.T, a, b []Span) {
	t.Helper()
	union, both, minus := UnionSpans(a), IntersectSpans(a, b), SubtractSpans(a, b)
	joined := UnionSpans(slices.Concat(a, b))
	what := fmt.Sprintf("a=%+v b=%+v", a, b)
	for name, got := range map[string][]Span{"union": union, "intersection": both, "difference": minus, "joined union": joined} {
		checkCanonical(t, name+" of "+what, got)
	}
	for _, key := range keysAround(a, b, union, both, minus, joined) {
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
	checkSpanAlgebra(t, nil, nil)
	for _, a := range edgeSpans() {
		checkSpanAlgebra(t, []Span{a}, nil)
		checkSpanAlgebra(t, nil, []Span{a})
		for _, b := range edgeSpans() {
			checkSpanAlgebra(t, []Span{a}, []Span{b})
		}
	}
}

// TestSpanAlgebraRandom checks random sets of spans, whose bounds are short
// strings of few bytes so that they meet often.
func TestSpanAlgebraRandom(t *testing.T) {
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
		checkSpanAlgebra(t, set(), set())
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

// TestSpanAlgebraOwnsBytes: a result shares no bytes with its inputs or
// between its bounds, and an exclusive start is not extended in place.
func TestSpanAlgebraOwnsBytes(t *testing.T) {
	for name, op := range map[string]func([]Span) []Span{
		"union":        UnionSpans,
		"intersection": func(a []Span) []Span { return IntersectSpans(a, []Span{{}}) },
		"difference":   func(a []Span) []Span { return SubtractSpans(a, nil) },
	} {
		buf := []byte("am")
		got := op([]Span{{Start: buf[:1], End: buf}})
		got[0].Start[0] = 'x'
		if string(buf) != "am" || string(got[0].End) != "am" {
			t.Errorf("%s shares bytes: input %q, end %q", name, buf, got[0].End)
		}
		got[0].End[0] = 'y'
		if string(buf) != "am" {
			t.Errorf("%s shares its end: input %q", name, buf)
		}
		op([]Span{{Start: buf[:1], StartExclusive: true}})
		if string(buf) != "am" {
			t.Errorf("%s wrote behind an exclusive start: %q", name, buf)
		}
	}
	hole := []byte("cd")
	got := SubtractSpans([]Span{{}}, []Span{{Start: hole[:1], End: hole[1:]}})
	got[0].End[0], got[1].Start[0] = 'x', 'y'
	if string(hole) != "cd" {
		t.Errorf("difference shares bytes with what it excludes: %q", hole)
	}
	other := []byte("cd")
	got = IntersectSpans([]Span{{}}, []Span{{Start: other[:1], End: other[1:]}})
	got[0].Start[0], got[0].End[0] = 'x', 'y'
	if string(other) != "cd" {
		t.Errorf("intersection shares bytes with its second operand: %q", other)
	}
}

// TestPlanSubtractedSpans scans what a subtraction leaves, on both sides of
// an excluded key and the least key above it.
func TestPlanSubtractedSpans(t *testing.T) {
	d := open(t, write(t, parts(testutil.Part{}, []string{"a/1", "a/b/1", "a/b/2", "a/c"}, []string{"a/c\x00", "a/d", "b"})), OpenOptions{})
	var selections []Selection
	for _, sp := range SubtractSpans([]Span{PrefixSpan([]byte("a/"))}, []Span{PrefixSpan([]byte("a/b/")), KeySpan([]byte("a/c"))}) {
		selections = append(selections, Selection{Span: sp})
	}
	plan, err := d.Plan(ctx, selections, nil, nil)
	must(t, err)
	var got []string
	must(t, scanRows(ctx, plan, nil, func(row Row) error { got = append(got, string(row.Key)); return nil }))
	if want := []string{"a/1", "a/c\x00", "a/d"}; !slices.Equal(got, want) {
		t.Fatalf("scanned %q, want %q", got, want)
	}
}

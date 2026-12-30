// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"slices"
)

// UnionSpans returns the keys that some span of spans selects, in canonical
// form: the fewest spans that select them, in ascending key order, no two
// overlapping or adjacent. Two sets of spans that select the same keys have
// the same canonical form, so UnionSpans also normalizes one set. spans may
// be in any order, overlap, and select nothing.
//
// The result owns its bytes: it shares none with spans, and the caller may
// change either.
//
// Nil or empty spans give nil, which selects no keys, as do spans that
// select none; []Span{{}} selects every key, and is the result when spans
// select every key. Dataset.Plan of no selections selects nothing too: do
// not replace a nil result with a zero Selection, which selects every key.
//
// Each span of the result has only Start, inclusive, and End: Prefix and
// StartExclusive are resolved into them. Start is nil, never empty or the
// single byte 0x00, when no key is below the span, and End is nil when the
// span is unbounded above. A result that is not empty meets what
// Dataset.ReplaceSpans requires of its spans.
//
// Spans select whole groups of equal keys, so a read resumed inside a group
// (Selection.Cursor) has no Span to pass here.
//
// Planning the result can cost more than planning spans: an exclusive Start
// k is resolved to an inclusive k+0x00, which selects the same keys, but
// Dataset.Plan can place an exclusive Start equal to a row group's first key
// without decoding a key page, and not the resolved one.
func UnionSpans(spans []Span) []Span { return spansOf(unionRanges(spans)) }

// IntersectSpans returns the keys that some span of a and some span of b
// both select, in the canonical form of UnionSpans: nil, which selects no
// keys, when there are none, as when a or b is nil or empty. The result owns
// its bytes: it shares none with a or b.
func IntersectSpans(a, b []Span) []Span {
	return spansOf(intersectRanges(unionRanges(a), unionRanges(b)))
}

// SubtractSpans returns the keys that some span of include selects and no
// span of exclude does, in the canonical form of UnionSpans: nil, which
// selects no keys, when there are none. Nil or empty include gives nil; nil
// or empty exclude gives UnionSpans(include). The result owns its bytes: it
// shares none with include or exclude.
func SubtractSpans(include, exclude []Span) []Span {
	return spansOf(intersectRanges(unionRanges(include), complementRanges(unionRanges(exclude))))
}

// The functions below work on canonical ranges: each selects some key, and
// each ends below the next one's low, so the key there lies between them.
// Their bytes may alias the spans they came from.

// unionRanges returns the canonical ranges of the keys spans select.
func unionRanges(spans []Span) []keyRange {
	ranges := make([]keyRange, 0, len(spans))
	for i := range spans {
		low, high := keyInterval(&spans[i])
		if (keyRange{low, high}).selects() {
			ranges = append(ranges, keyRange{low, high})
		}
	}
	slices.SortFunc(ranges, func(a, b keyRange) int { return bytes.Compare(a.low, b.low) })
	out := ranges[:0]
	for _, rng := range ranges {
		if n := len(out); n > 0 && (out[n-1].high == nil || bytes.Compare(rng.low, out[n-1].high) <= 0) {
			if compareHigh(rng.high, out[n-1].high) > 0 {
				out[n-1].high = rng.high
			}
			continue
		}
		out = append(out, rng)
	}
	return out
}

// intersectRanges returns the canonical ranges of the keys in both a and b,
// which are canonical. An edge of a result is an edge of a or b with a key
// outside that one beside it, so no two results are adjacent.
func intersectRanges(a, b []keyRange) []keyRange {
	var out []keyRange
	for len(a) > 0 && len(b) > 0 {
		both := keyRange{a[0].low, a[0].high}
		if bytes.Compare(b[0].low, both.low) > 0 {
			both.low = b[0].low
		}
		if compareHigh(b[0].high, both.high) < 0 {
			both.high = b[0].high
		}
		if both.selects() {
			out = append(out, both)
		}
		// The range that ends first meets nothing more of the other.
		if compareHigh(a[0].high, b[0].high) <= 0 {
			a = a[1:]
		} else {
			b = b[1:]
		}
	}
	return out
}

// complementRanges returns the canonical ranges of the keys outside ranges,
// which are canonical.
func complementRanges(ranges []keyRange) []keyRange {
	var out []keyRange
	low := []byte{0} // the least key
	for _, rng := range ranges {
		if gap := (keyRange{low, rng.low}); gap.selects() {
			out = append(out, gap)
		}
		if rng.high == nil {
			return out
		}
		low = rng.high
	}
	return append(out, keyRange{low, nil})
}

// spansOf returns canonical ranges as spans that own their bytes, nil when
// there are none.
func spansOf(ranges []keyRange) []Span {
	if len(ranges) == 0 {
		return nil
	}
	out := make([]Span, len(ranges))
	for i, rng := range ranges {
		out[i] = Span{Start: bytes.Clone(rng.low), End: bytes.Clone(rng.high)}
	}
	// Unbounded below is written one way, as Span writes it: nil. Only the
	// first range can begin at the least key.
	if bytes.Equal(out[0].Start, []byte{0}) {
		out[0].Start = nil
	}
	return out
}

// selects reports whether some key lies in the range. Its low is a key.
func (rng keyRange) selects() bool {
	return rng.high == nil || bytes.Compare(rng.low, rng.high) < 0
}

// compareHigh compares two exclusive upper bounds, nil being above all.
func compareHigh(a, b []byte) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	}
	return bytes.Compare(a, b)
}

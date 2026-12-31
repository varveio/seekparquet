// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"slices"
)

// UnionSpans returns the keys that some span of spans selects, in canonical
// form: the fewest spans that select them, in ascending key order, no two
// overlapping or adjacent. The result is nil when no key is selected, and
// shares no bytes with spans. Do not replace a nil result with a zero
// Selection, which selects every key.
//
// Each span of the result has only Start, inclusive and nil when no key is
// below the span, and End, nil when the span is unbounded above. An exclusive
// Start k becomes the inclusive k+0x00, for which Dataset.Plan may decode a
// key page that it need not for k. A result that is not empty meets what
// Dataset.ReplaceSpans requires of its spans.
func UnionSpans(spans []Span) []Span { return spansOf(unionRanges(spans)) }

// IntersectSpans returns the keys that some span of a and some span of b
// both select, in the canonical form of UnionSpans.
func IntersectSpans(a, b []Span) []Span {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	return spansOf(intersectRanges(unionRanges(a), unionRanges(b)))
}

// SubtractSpans returns the keys that some span of include selects and no
// span of exclude does, in the canonical form of UnionSpans.
func SubtractSpans(include, exclude []Span) []Span {
	if len(include) == 0 {
		return nil
	}
	return spansOf(intersectRanges(unionRanges(include), complementRanges(unionRanges(exclude))))
}

// The functions below work on ranges in that canonical form, whose bytes may
// alias the spans they came from.

// unionRanges returns the canonical ranges of the keys spans select.
func unionRanges(spans []Span) []keyRange {
	ranges := make([]keyRange, 0, len(spans))
	for i := range spans {
		if rng := keyInterval(&spans[i]); rng.selects() {
			ranges = append(ranges, rng)
		}
	}
	slices.SortFunc(ranges, func(a, b keyRange) int { return bytes.Compare(a.low, b.low) })
	out := ranges[:0]
	for _, rng := range ranges {
		if n := len(out); n > 0 && (out[n-1].high == nil || bytes.Compare(rng.low, out[n-1].high) <= 0) {
			if endsBefore(out[n-1].high, rng.high) {
				out[n-1].high = rng.high
			}
			continue
		}
		out = append(out, rng)
	}
	return out
}

// intersectRanges returns the canonical ranges of the keys in both a and b,
// which must be canonical.
func intersectRanges(a, b []keyRange) []keyRange {
	var out []keyRange
	for len(a) > 0 && len(b) > 0 {
		both := a[0]
		if bytes.Compare(b[0].low, both.low) > 0 {
			both.low = b[0].low
		}
		// The range that ends first meets nothing more of the other.
		if endsBefore(a[0].high, b[0].high) {
			a = a[1:]
		} else {
			both.high = b[0].high
			b = b[1:]
		}
		if both.selects() {
			out = append(out, both)
		}
	}
	return out
}

// complementRanges returns the canonical ranges of the keys outside ranges,
// which must be canonical.
func complementRanges(ranges []keyRange) []keyRange {
	var out []keyRange
	low := []byte{0} // the least key
	for _, rng := range ranges {
		gap := keyRange{low, rng.low}
		if gap.selects() {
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

// endsBefore reports whether the exclusive upper bound a is below b, nil
// being above all.
func endsBefore(a, b []byte) bool {
	return a != nil && (b == nil || bytes.Compare(a, b) < 0)
}

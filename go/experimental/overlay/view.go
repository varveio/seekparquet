// SPDX-License-Identifier: Apache-2.0

// Package overlay experiments with immutable range replacements over sorted
// datasets. An index contains source references and opaque evidence only.
// The caller owns source resolution, root publication and retention.
package overlay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	seekparquet "github.com/varveio/seekparquet/go"
)

// Store persists immutable index nodes under lowercase SHA-256 hex digests.
// Get must see successful Put calls in the same transaction. Repeated puts
// of the same bytes under the same digest must be safe. Before publishing
// a root, the caller must durably commit its new nodes, or commit them
// atomically with the root. A prepared root may refer to uncommitted nodes.
type Store interface {
	Get(ctx context.Context, id string) ([]byte, error)
	Put(ctx context.Context, id string, data []byte) error
}

// View identifies an immutable index. An empty Root has no bindings.
// Keep all reachable nodes and source generations for its entire lifetime.
type View struct {
	Store Store
	Root  string
}

// Range selects keys in [Start,End). An empty Start is the lowest key;
// nil End is unbounded above.
type Range struct {
	Start, End []byte
}

// Binding identifies the immutable dataset supplying every visible row in a
// range. Source is an opaque UTF-8 identifier. Empty Source means the range
// contains no rows. Evidence belongs to the caller and also survives deletion.
type Binding struct {
	Source   string
	Evidence []byte
}

// Replace prepares a new root binding every range to b. Ranges must be
// nonempty, disjoint and ascending. Sources outside the cuts retain their
// bindings. An error leaves the original root usable. A failed write can
// leave unreachable immutable nodes in the store.
func (v View) Replace(ctx context.Context, ranges []Range, b Binding) (View, error) {
	if v.Store == nil || !utf8.ValidString(b.Source) {
		return View{}, errors.New("invalid overlay store or source")
	}
	if err := ctx.Err(); err != nil {
		return View{}, err
	}
	for i, r := range ranges {
		if r.End != nil && bytes.Compare(r.Start, r.End) >= 0 {
			return View{}, fmt.Errorf("empty or reversed overlay range %d", i)
		}
		if i > 0 && (ranges[i-1].End == nil || bytes.Compare(ranges[i-1].End, r.Start) > 0) {
			return View{}, fmt.Errorf("unordered or overlapping overlay range %d", i)
		}
	}

	t := openTree(ctx, v.Store)
	id := v.Root
	for _, r := range ranges {
		next, err := t.replace(id, r, b)
		if err != nil {
			return View{}, err
		}
		id = next
	}
	if err := t.flush(id, 0); err != nil {
		return View{}, err
	}
	return View{Store: v.Store, Root: id}, nil
}

// Visit emits disjoint ascending physical selections clipped to the visible
// source. A tombstone is delivered with its evidence and an empty Source.
// Gaps with no binding are skipped. A callback error stops traversal.
// Bounds and evidence supplied to a callback are read-only.
func (v View) Visit(ctx context.Context, q seekparquet.Selection, fn func(Binding, seekparquet.Selection) error) error {
	if v.Store == nil || fn == nil {
		return errors.New("invalid overlay store or visitor")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c := q.Cursor; c != nil && (c.Key == nil || c.Prefix != nil || c.Offset < 0) {
		return fmt.Errorf("%w: invalid row cursor", seekparquet.ErrInvalidRequest)
	}

	lo, hi := q.Start, q.End
	if q.StartExclusive && lo != nil {
		lo = append(bytes.Clone(lo), 0)
	}
	if bytes.Compare(q.Prefix, lo) > 0 {
		lo = q.Prefix
	}
	if end := prefixEnd(q.Prefix); end != nil && (hi == nil || bytes.Compare(end, hi) < 0) {
		hi = end
	}
	if c := q.Cursor; c != nil && bytes.Compare(c.Key, lo) > 0 {
		lo = c.Key
	}
	if hi != nil && bytes.Compare(lo, hi) >= 0 {
		return nil
	}

	t := openTree(ctx, v.Store)
	active, err := t.floor(v.Root, lo)
	if err != nil {
		return err
	}
	start := lo
	emit := func(end []byte) error {
		if active == nil {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		sel := seekparquet.Selection{Span: seekparquet.Span{Start: start, End: end}}
		if c := q.Cursor; c != nil && bytes.Equal(c.Key, start) {
			sel.Cursor = c
		}
		return fn(*active, sel)
	}

	err = t.between(v.Root, lo, hi, 0, func(point boundary) error {
		if err := emit(point.Key); err != nil {
			return err
		}
		start, active = point.Key, point.Binding
		return nil
	})
	if err != nil {
		return err
	}
	return emit(hi)
}

func prefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := bytes.Clone(prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

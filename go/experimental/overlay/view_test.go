// SPDX-License-Identifier: Apache-2.0

package overlay_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	sq "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"
)

type store struct {
	data                                   map[string][]byte
	reads, writes, bytesRead, bytesWritten int
	failPut                                bool
}

func (s *store) Get(ctx context.Context, id string) ([]byte, error) {
	s.reads++
	data, ok := s.data[id]
	if !ok {
		return nil, errors.New("missing node")
	}
	s.bytesRead += len(data)
	return data, nil
}

func (s *store) Put(ctx context.Context, id string, data []byte) error {
	if s.failPut {
		return errors.New("injected node write failure")
	}
	s.writes++
	s.bytesWritten += len(data)
	s.data[id] = bytes.Clone(data)
	return nil
}

func full(t *testing.T, s *store) overlay.View {
	t.Helper()
	return replace(t, overlay.View{Store: s}, overlay.Binding{Source: "base", Evidence: []byte("0")}, overlay.Range{})
}

func replace(t *testing.T, v overlay.View, b overlay.Binding, r ...overlay.Range) overlay.View {
	t.Helper()
	v, err := v.Replace(t.Context(), r, b)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func cut(start, end string) overlay.Range {
	return overlay.Range{Start: []byte(start), End: []byte(end)}
}

func TestRangeReplacement(t *testing.T) {
	s := &store{data: make(map[string][]byte)}
	base := full(t, s)
	first := replace(t, base, overlay.Binding{Source: "layer", Evidence: []byte("1")}, cut("a", "a\x00"), cut("a/", "a0"))
	deleted := replace(t, first, overlay.Binding{Evidence: []byte("2")}, cut("a/x", "a/x\x00"), cut("a/x/", "a/x0"))
	wide := replace(t, deleted, overlay.Binding{Source: "new", Evidence: []byte("3")}, cut("a/", "a0"))
	keys := []string{"a", "a-", "a/", "a/w", "a/x", "a/x-", "a/x/1", "a/xx", "a0", "ab"}
	tests := []struct {
		v    overlay.View
		want []string
	}{
		{base, []string{"base0", "base0", "base0", "base0", "base0", "base0", "base0", "base0", "base0", "base0"}},
		{first, []string{"layer1", "base0", "layer1", "layer1", "layer1", "layer1", "layer1", "layer1", "base0", "base0"}},
		{deleted, []string{"layer1", "base0", "layer1", "layer1", "2", "layer1", "2", "layer1", "base0", "base0"}},
		{wide, []string{"layer1", "base0", "new3", "new3", "new3", "new3", "new3", "new3", "base0", "base0"}},
	}
	for _, tc := range tests {
		var got []string
		reopened := overlay.View{Root: tc.v.Root, Store: s}
		err := reopened.Visit(t.Context(), sq.Selection{}, func(b overlay.Binding, sel sq.Selection) error {
			for _, k := range keys {
				if bytes.Compare([]byte(k), sel.Start) >= 0 && (sel.End == nil || bytes.Compare([]byte(k), sel.End) < 0) {
					got = append(got, b.Source+string(b.Evidence))
				}
			}
			return nil
		})
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("visible bindings %q, want %q, err %v", got, tc.want, err)
		}
	}
}

func TestSelectionAndGaps(t *testing.T) {
	s := &store{data: make(map[string][]byte)}
	v := replace(t, overlay.View{Store: s}, overlay.Binding{Source: "a"}, cut("a", "b"), overlay.Range{Start: []byte{255}})
	v = replace(t, v, overlay.Binding{Source: "b"}, cut("ad", "af"))
	cursor := sq.RowCursor([]byte("ad"), 3)
	q := sq.Selection{Span: sq.Span{Start: []byte("ab"), StartExclusive: true, End: []byte("az"), Prefix: []byte("a")}, Cursor: cursor}
	var got []string
	err := v.Visit(t.Context(), q, func(b overlay.Binding, sel sq.Selection) error {
		got = append(got, fmt.Sprintf("%s %s %s %t", b.Source, sel.Start, sel.End, sel.Cursor != nil))
		if sel.Cursor != nil && sel.Cursor.Offset != 3 {
			t.Fatal(sel.Cursor)
		}
		return nil
	})
	if err != nil || !slices.Equal(got, []string{"b ad af true", "a af az false"}) {
		t.Fatalf("clipped selections %q, err %v", got, err)
	}

	for _, q := range []sq.Selection{{Span: sq.KeySpan([]byte("b"))}, {Span: sq.Span{Start: []byte("a"), End: []byte("a")}}} {
		err := v.Visit(t.Context(), q, func(overlay.Binding, sq.Selection) error { t.Fatal("visited gap"); return nil })
		if err != nil {
			t.Fatal(err)
		}
	}
	q = sq.Selection{Span: sq.Span{Prefix: []byte{255}, Start: []byte{255, 0}, StartExclusive: true}}
	calls := 0
	err = v.Visit(t.Context(), q, func(b overlay.Binding, sel sq.Selection) error {
		calls++
		if b.Source != "a" || !bytes.Equal(sel.Start, []byte{255, 0, 0}) || sel.End != nil {
			t.Fatalf("unexpected upper-tail selection %+v", sel)
		}
		return nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("upper tail calls %d, err %v", calls, err)
	}
}

func TestColdIndexCost(t *testing.T) {
	s := &store{data: make(map[string][]byte)}
	v := full(t, s)
	var maxReads, maxWrites, maxReadBytes, maxWriteBytes int
	for i := range 1000 {
		key := fmt.Sprintf("section/%04d", i)
		if i%2 != 0 {
			key = fmt.Sprintf("section/%04d/nested", i-1)
		}
		beforeReads, beforeWrites := s.reads, s.writes
		beforeReadBytes, beforeWriteBytes := s.bytesRead, s.bytesWritten
		v = replace(t, v, overlay.Binding{Source: key}, cut(key, key+"\x00"), cut(key+"/", key+"0"))
		maxReads = max(maxReads, s.reads-beforeReads)
		maxWrites = max(maxWrites, s.writes-beforeWrites)
		maxReadBytes = max(maxReadBytes, s.bytesRead-beforeReadBytes)
		maxWriteBytes = max(maxWriteBytes, s.bytesWritten-beforeWriteBytes)
	}
	// This new view has no shared cache or parent-generation chain.
	v = overlay.View{Store: s, Root: v.Root}
	s.reads, s.bytesRead = 0, 0
	var got []string
	err := v.Visit(t.Context(), sq.Selection{Span: sq.KeySpan([]byte("section/0200/nested/a"))}, func(b overlay.Binding, sel sq.Selection) error {
		got = append(got, b.Source)
		return nil
	})
	if err != nil || !slices.Equal(got, []string{"section/0200/nested"}) {
		t.Fatalf("cold point selection %q, err %v", got, err)
	}
	t.Logf("1000 updates: max reads %d (%d bytes), writes %d (%d bytes); cold point: %d reads (%d bytes); retained immutable nodes %d", maxReads, maxReadBytes, maxWrites, maxWriteBytes, s.reads, s.bytesRead, len(s.data))
	if maxReads > 120 || maxWrites > 120 || s.reads > 60 {
		t.Fatal("point access or edit read/wrote too many index nodes")
	}

	s.reads, s.writes = 0, 0
	v = replace(t, v, overlay.Binding{Evidence: []byte("empty")}, overlay.Range{})
	if s.reads != 0 || s.writes != 1 {
		t.Fatalf("whole-index replacement read %d and wrote %d nodes", s.reads, s.writes)
	}
	calls := 0
	err = v.Visit(t.Context(), sq.Selection{}, func(b overlay.Binding, sel sq.Selection) error {
		calls++
		if b.Source != "" || string(b.Evidence) != "empty" || len(sel.Start) != 0 || sel.End != nil {
			t.Fatalf("whole-index tombstone %+v, selection %+v", b, sel)
		}
		return nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("whole-index tombstone calls %d, err %v", calls, err)
	}
}

func TestNodeFailure(t *testing.T) {
	s := &store{data: make(map[string][]byte)}
	v := full(t, s)
	s.failPut = true
	if _, err := v.Replace(t.Context(), []overlay.Range{cut("a", "b")}, overlay.Binding{}); err == nil {
		t.Fatal("missing write failure")
	}
	got := 0
	err := v.Visit(t.Context(), sq.Selection{}, func(b overlay.Binding, sel sq.Selection) error {
		if b.Source != "base" {
			t.Fatal(b)
		}
		got++
		return nil
	})
	if err != nil || got != 1 {
		t.Fatalf("original root calls %d, err %v", got, err)
	}
	s.data[v.Root] = []byte("{}")
	if err := v.Visit(t.Context(), sq.Selection{}, func(overlay.Binding, sq.Selection) error { return nil }); err == nil {
		t.Fatal("accepted damaged node")
	}
}

// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// A fold checking keys over rows whose keys a read of the Dataset checked
// in full, in order across their row groups, decodes no key page and
// gives the same results (CHECK-2). A fold over rows reaching a row group
// no read checked in full decodes keys again.
func TestFoldRowsSkipsCheckedKeys(t *testing.T) {
	dir := foldFixture(t)
	for _, workers := range []int{1, 4} {
		d := open(t, dir, OpenOptions{})
		spans := foldSpans(d)
		fold := func() ([]FoldResult[sizeTotals], ReadStats) {
			t.Helper()
			var st ReadStats
			got, err := FoldRows(ctx, d, spans, sizeFold(spans, "size"), FoldOptions{Workers: workers, CheckKeys: true}, &st)
			must(t, err)
			for i, r := range got {
				if want := foldWant(spans[i].Start.ordinal, spans[i].End.ordinal); r.Status != FoldExact || r.Value != want {
					t.Fatalf("workers=%d span %d: %+v, want %+v", workers, i, r, want)
				}
			}
			return got, st
		}
		if _, st := fold(); st.KeyPagesDecoded == 0 {
			t.Fatalf("workers=%d: the first fold decoded no key page: %+v", workers, st)
		}
		if _, st := fold(); st.KeyPagesDecoded != 0 || st.ValuePagesDecoded == 0 {
			t.Fatalf("workers=%d: the second fold decoded %d key pages, %d value pages", workers, st.KeyPagesDecoded, st.ValuePagesDecoded)
		}
		// Forget that one row group was checked: a fold over it reads keys.
		d.r.parts[0].groups[0].checked.Store(0)
		if _, st := fold(); st.KeyPagesDecoded == 0 {
			t.Fatalf("workers=%d: a fold over an unchecked row group decoded no key page", workers)
		}
	}
}

// Row groups whose keys are each checked are not known to be in order
// with each other: a fold over two of them, each checked by an earlier
// fold, is refused when their keys are out of order. A read that refused
// a dataset keeps nothing of the fault it found, so a later read refuses
// it again.
func TestFoldRowsChecksOrderAcrossCheckedGroups(t *testing.T) {
	// Row group 0 runs from a to m and 1 from c, so their first keys are
	// in order but 0 ends above 1's start; 2 runs from n to z.
	var keys []string
	for _, run := range []struct {
		prefix string
		n      int
	}{{"a", 50}, {"m", 50}, {"c", 100}, {"n", 50}, {"z", 50}} {
		for i := range run.n {
			keys = append(keys, fmt.Sprintf("%s%03d", run.prefix, i))
		}
	}
	dir := write(t, testutil.Dataset{Parts: []testutil.Part{{Rows: testutil.Rows(keys...), GroupRows: 100, PageBytes: 256}}})
	d := open(t, dir, OpenOptions{})
	fold := func(spans ...RowSpan) error {
		_, err := FoldRows(ctx, d, spans, sizeFold(nil), FoldOptions{CheckKeys: true}, nil)
		return err
	}
	must(t, fold(d.r.rowSpan(0, 100)))
	must(t, fold(d.r.rowSpan(100, 200)))
	for _, g := range []int{0, 1} {
		if d.r.parts[0].groups[g].checked.Load()&groupKeysChecked == 0 {
			t.Fatalf("row group %d: keys not noted as checked", g)
		}
	}
	for range 2 {
		if err := fold(d.r.rowSpan(0, 200)); RefusalCodeOf(err) != CodeKeyOrder {
			t.Fatalf("a fold over row groups 0 and 1: %v, want %s", err, CodeKeyOrder)
		}
	}
	if d.r.parts[0].groups[0].checked.Load()&groupOrderedNext != 0 {
		t.Fatal("row group 0 noted in order with row group 1")
	}
	// The rows after the fault are in order, and checked once.
	must(t, fold(d.r.rowSpan(100, 300)))
	if d.r.parts[0].groups[1].checked.Load()&groupOrderedNext == 0 {
		t.Fatal("row group 1 not noted in order with row group 2")
	}
}

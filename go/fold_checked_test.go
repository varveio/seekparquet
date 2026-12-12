// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"math/rand"
	"reflect"
	"sync"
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

// A read of one key page of a row group checks that page alone: a fold
// over the group afterwards still reads the others, and refuses a fault
// among them.
func TestFoldRowsAfterReadingOnePage(t *testing.T) {
	var keys []string
	for i := range 300 {
		keys = append(keys, fmt.Sprintf("k%04d", i))
	}
	keys[100], keys[101] = keys[101], keys[100]
	dir := write(t, testutil.Dataset{Parts: []testutil.Part{{Rows: testutil.Rows(keys...), PageBytes: 256}}})
	d := open(t, dir, OpenOptions{})
	// Read the last key alone: its page, and no page before it.
	rows, err := d.Rows(ctx, Query{Selection: Selection{Span: KeySpan([]byte(keys[299]))}, Limit: 1}, nil)
	if err != nil || len(rows) != 1 {
		t.Fatalf("the last key: %d rows, %v", len(rows), err)
	}
	if groups := len(d.r.parts[0].groups); groups != 1 {
		t.Fatalf("%d row groups, want 1", groups)
	}
	if d.r.parts[0].groups[0].checked.Load()&groupKeysChecked != 0 {
		t.Fatal("a read of one key page noted the row group's keys as checked")
	}
	_, err = FoldRows(ctx, d, []RowSpan{d.r.rowSpan(0, 300)}, sizeFold(nil), FoldOptions{CheckKeys: true}, nil)
	if RefusalCodeOf(err) != CodeKeyOrder {
		t.Fatalf("a fold over the row group: %v, want %s", err, CodeKeyOrder)
	}
}

// A list index build decodes every key page but leaves the row groups'
// first keys unchecked against their neighbors', so it records no row
// group as checked.
func TestBuildListIndexRecordsNoCheckedKeys(t *testing.T) {
	d := open(t, foldFixture(t), OpenOptions{})
	if _, err := d.BuildListIndex(ctx, ListIndexOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, p := range d.r.parts {
		for i, g := range p.groups {
			if g.checked.Load() != 0 {
				t.Fatalf("part %s row group %d: %b noted by a list index build", p.name, i, g.checked.Load())
			}
		}
	}
}

// Entries that slice the row groups and key pages of files they share,
// beginning and ending inside them, are checked by a first fold and skip
// their keys in a second, which gives the same results. With keys that
// repeat, a group of equal keys may span key pages and row groups.
func TestFoldRowsSkipsCheckedKeysOfSlicedEntries(t *testing.T) {
	for _, unique := range []bool{true, false} {
		rng := rand.New(rand.NewSource(83))
		g := slicedGroups(rng, 600, unique, 0)
		var segments []slicedSegment
		for at, i := 0, 0; at < len(g); i++ {
			n := min(1+rng.Intn(60), len(g)-at)
			segments = append(segments, slicedSegment{groups: g[at : at+n], file: i % 3, selected: true})
			at += n
		}
		ds := buildSliced(t, rng, unique, segments)
		for _, workers := range []int{1, 4} {
			d := open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest})
			spans := []RowSpan{d.r.rowSpan(0, d.r.rows), d.r.rowSpan(d.r.rows/3, 2*d.r.rows/3)}
			fold := func() ([]FoldResult[sizeTotals], ReadStats) {
				t.Helper()
				var st ReadStats
				got, err := FoldRows(ctx, d, spans, sizeFold(spans, "size"), FoldOptions{Workers: workers, CheckKeys: true}, &st)
				must(t, err)
				return got, st
			}
			first, st := fold()
			if st.KeyPagesDecoded == 0 {
				t.Fatalf("unique=%t workers=%d: the first fold decoded no key page", unique, workers)
			}
			second, st := fold()
			if st.KeyPagesDecoded != 0 {
				t.Fatalf("unique=%t workers=%d: the second fold decoded %d key pages", unique, workers, st.KeyPagesDecoded)
			}
			if !reflect.DeepEqual(first, second) {
				t.Fatalf("unique=%t workers=%d: %+v, then %+v", unique, workers, first, second)
			}
		}
	}
}

// A parallel scan of a plan of key selections, whose spans are not row
// ordinals, notes the order across its shard boundaries from the rows its
// shards handed on: a fold over the rows afterwards reads no key.
func TestFoldRowsAfterParallelScanOfSelections(t *testing.T) {
	d := open(t, foldFixture(t), OpenOptions{})
	p, err := d.Plan(ctx, []Selection{{}}, nil, nil)
	must(t, err)
	must(t, p.ScanParallel(ctx, 4, nil, func(*Batch) error { return nil }))
	spans := []RowSpan{d.r.rowSpan(0, d.r.rows)}
	var st ReadStats
	_, err = FoldRows(ctx, d, spans, sizeFold(spans, "size"), FoldOptions{Workers: 4, CheckKeys: true}, &st)
	must(t, err)
	if st.KeyPagesDecoded != 0 {
		t.Fatalf("the fold after the scan decoded %d key pages", st.KeyPagesDecoded)
	}
}

// A fold whose value budget refuses every span still checks their keys
// (checkRefusedKeys), and decodes no key page when earlier reads checked
// them all; once a row group is no longer known to be checked, it decodes
// keys again.
func TestFoldRowsBudgetRefusalSkipsCheckedKeys(t *testing.T) {
	d := open(t, foldFixture(t), OpenOptions{})
	spans := foldSpans(d)
	refused := func() ReadStats {
		t.Helper()
		var st ReadStats
		got, err := FoldRows(ctx, d, spans, sizeFold(nil, "size"), FoldOptions{ValueBudgetBytes: 1, CheckKeys: true, Workers: 2}, &st)
		must(t, err)
		for i, r := range got {
			if r.Status == FoldExact && spans[i].End.ordinal > spans[i].Start.ordinal {
				t.Fatalf("span %d folded under a budget of 1 byte: %+v", i, r)
			}
		}
		if st.ValuePagesDecoded != 0 {
			t.Fatalf("a refused fold decoded %d value pages", st.ValuePagesDecoded)
		}
		return st
	}
	if st := refused(); st.KeyPagesDecoded == 0 {
		t.Fatal("a refused fold on a cold dataset checked no key")
	}
	if st := refused(); st.KeyPagesDecoded != 0 {
		t.Fatalf("a refused fold after a check decoded %d key pages", st.KeyPagesDecoded)
	}
	d.r.parts[2].groups[3].checked.Store(0)
	if st := refused(); st.KeyPagesDecoded == 0 {
		t.Fatal("a refused fold over an unchecked row group decoded no key page")
	}
}

// Reads of one Dataset at once record and consult what they checked of
// each row group's keys (under -race, without a data race), and every
// fold gives the dataset's sums, whether it checked keys or skipped them.
func TestFoldRowsConcurrentCheckedKeys(t *testing.T) {
	d := open(t, foldFixture(t), OpenOptions{})
	spans := foldSpans(d)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := range cap(errs) {
		wg.Go(func() {
			if g%2 == 1 { // a scan, which records checks a fold relies on
				p, err := d.Plan(ctx, []Selection{{}}, nil, nil)
				if err == nil {
					err = p.ScanParallel(ctx, 2, nil, func(*Batch) error { return nil })
				}
				errs <- err
				return
			}
			got, err := FoldRows(ctx, d, spans, sizeFold(spans, "size"), FoldOptions{Workers: 2, CheckKeys: true}, nil)
			for i, r := range got {
				if want := foldWant(spans[i].Start.ordinal, spans[i].End.ordinal); err == nil && (r.Status != FoldExact || r.Value != want) {
					err = fmt.Errorf("span %d: %+v, want %+v", i, r, want)
				}
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(t, err)
	}
}

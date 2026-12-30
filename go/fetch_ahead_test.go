// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// These tests hold planning over parts no read has checked, which fetches
// them ahead (partFetches), to what checking them one at a time gives: a
// reader of concurrency 1 fetches nothing ahead and is the reference.

const aheadParts = 12

var aheadPart = testutil.Part{GroupRows: 60, PageBytes: 400}

// aheadPlans are the requests: each opens several parts, through the
// plan's columns or through the ends of its selections, in and against
// dataset order.
func aheadPlans(keys []string) map[string]func(context.Context, *Dataset, *ReadStats) (*Plan, error) {
	split := split(keys, aheadParts)
	mid := func(i int) []byte { return []byte(split[i][len(split[i])/2]) }
	plan := func(columns []string, sels ...Selection) func(context.Context, *Dataset, *ReadStats) (*Plan, error) {
		return func(c context.Context, d *Dataset, st *ReadStats) (*Plan, error) { return d.Plan(c, sels, columns, st) }
	}
	var forward, backward []Selection
	for i := range aheadParts - 1 {
		// Each selection's ends are inside two parts; every third starts
		// after a cursor.
		sel := Selection{Span: Span{Start: mid(i), End: mid(i + 1)}}
		if i%3 == 2 {
			sel.Cursor = &Cursor{Key: mid(i)}
		}
		forward = append(forward, sel)
	}
	backward = slices.Clone(forward)
	slices.Reverse(backward)
	return map[string]func(context.Context, *Dataset, *ReadStats) (*Plan, error){
		"columns":           plan([]string{"size", "name"}, Selection{}),
		"keys":              plan(nil, forward...),
		"keys backward":     plan(nil, backward...),
		"ends then columns": plan([]string{"size"}, backward[0], Selection{Span: Span{Start: mid(1), End: mid(9)}}),
		"rows": func(c context.Context, d *Dataset, st *ReadStats) (*Plan, error) {
			return d.PlanRows(c, []RowSpan{d.r.rowSpan(0, d.r.rows)}, []string{"size", "name"}, st)
		},
	}
}

func aheadText(p *Plan, err error) string {
	if err != nil {
		return refusalOf(err)
	}
	n, exact := p.Count()
	b, bexact := p.ProjectedBytes()
	return fmt.Sprint(p.InputRowSpans(), n, exact, b, bexact)
}

// checkedOf lists the parts checked, and those refused.
func checkedOf(d *Dataset) string {
	var b strings.Builder
	for i, p := range d.r.parts {
		if p.ready.Load() {
			fmt.Fprintf(&b, "%d ", i)
		}
		if p.refused.Load() {
			fmt.Fprintf(&b, "!%d ", i)
		}
	}
	return b.String()
}

// damageIndex overwrites the OffsetIndex of a column of part i's first row
// group.
func damageIndex(t *testing.T, dir string, i int, column string) {
	t.Helper()
	meta, err := testutil.ReadFooter(partFile(dir, i))
	must(t, err)
	at := slices.IndexFunc(meta.RowGroups[0].Columns, func(c format.ColumnChunk) bool { return c.MetaData.PathInSchema[0] == column })
	oi := meta.RowGroups[0].Columns[at]
	f, err := os.OpenFile(partFile(dir, i), os.O_WRONLY, 0)
	must(t, err)
	_, err = f.WriteAt([]byte(strings.Repeat("\xF0", int(oi.OffsetIndexLength))), oi.OffsetIndexOffset)
	must(t, errors.Join(err, f.Close()))
}

// TestPlanAheadOutcome: a plan's result, or its first error, the parts it
// leaves checked and refused, and the page-index bytes it leaves retained
// are those of checking its parts one at a time, with any parts broken and
// any limit exceeded; every file it opened and did not keep is closed.
func TestPlanAheadOutcome(t *testing.T) {
	keys := fixtureKeys(3600)
	noStamps := func(m *format.FileMetaData) { m.KeyValueMetadata = nil }
	for _, tc := range []struct {
		name   string
		limits Limits
		read   ReadPolicy
		breaks func(t *testing.T, dir string)
	}{
		{name: "sound"},
		{name: "sound, no page index in the window", read: ReadPolicy{MetadataPrefetchBytes: 8}},
		{name: "sound, no speculation", read: ReadPolicy{DisableSpeculation: true}},
		{name: "retained bytes evicted", limits: Limits{PageIndexCacheMemory: 4 << 10}, read: ReadPolicy{MetadataPrefetchBytes: 8 << 10}},
		{name: "two parts refused", breaks: func(t *testing.T, dir string) {
			rewrite(t, dir, 7, noStamps)
			setHead(t, dir, 3, "XAR1")
		}},
		{name: "a missing part after a refused one", breaks: func(t *testing.T, dir string) {
			rewrite(t, dir, 4, noStamps)
			must(t, os.Remove(partFile(dir, 5)))
		}},
		// The fault in part 2 is met once part 2 is checked, before the
		// check of part 6.
		{name: "an index before a part", breaks: func(t *testing.T, dir string) {
			damageIndex(t, dir, 2, "size")
			rewrite(t, dir, 6, noStamps)
		}},
		{name: "a key index before a part", breaks: func(t *testing.T, dir string) {
			damageIndex(t, dir, 5, "key")
			rewrite(t, dir, 6, noStamps)
		}},
		{name: "a key index before a part, backward", breaks: func(t *testing.T, dir string) {
			damageIndex(t, dir, 5, "key")
			rewrite(t, dir, 4, noStamps)
		}},
		{name: "footer limit", limits: Limits{FooterBytes: 64}},
		{name: "page index limit", limits: Limits{PageIndexBytes: 8}},
		{name: "index memory", limits: Limits{IndexMemory: 700}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
			if tc.breaks != nil {
				tc.breaks(t, dir)
			}
			failed := false
			for name, run := range aheadPlans(keys) {
				outcome := func(concurrency int) (string, int64) {
					src := &countingSource{Source: dirOf(t, dir)}
					d := openWith(t, ctx, src, OpenOptions{Limits: tc.limits, Read: tc.read}, false)
					d.r.concurrency = concurrency
					var st ReadStats
					plan, err := run(ctx, d, &st)
					text := aheadText(plan, err)
					failed = failed || err != nil
					retained := int64(0)
					if c := d.r.meta.Load(); c != nil {
						retained = c.memory
					}
					text += fmt.Sprintf("; checked %s; retained %d; index memory %d", checkedOf(d), retained, d.r.indexMemory.Load())
					if st.PartsOpened > aheadParts {
						t.Errorf("%s: %d opens of %d parts", name, st.PartsOpened, aheadParts)
					}
					must(t, d.Close())
					if o, c := src.opened.Load(), src.closed.Load(); o != c {
						t.Errorf("%s: %d files opened, %d closed", name, o, c)
					}
					return strings.ReplaceAll(text, fmt.Sprintf("{%d ", d.r.id), "{"), st.SourceBytes
				}
				want, wantBytes := outcome(1)
				for _, concurrency := range []int{2, 5, readConcurrency} {
					got, gotBytes := outcome(concurrency)
					if got != want {
						t.Errorf("%s, concurrency %d:\n%s\none at a time:\n%s", name, concurrency, got, want)
					}
					if strings.HasPrefix(tc.name, "sound") && name != "keys" && name != "keys backward" && gotBytes != wantBytes {
						t.Errorf("%s, concurrency %d: %d bytes read, one at a time %d", name, concurrency, gotBytes, wantBytes)
					}
				}
				t.Logf("%s: %s", name, want)
			}
			if sound := tc.breaks == nil && tc.limits.FooterBytes+tc.limits.PageIndexBytes+tc.limits.IndexMemory == 0; failed == sound {
				t.Errorf("a plan failed: %v", failed)
			}
		})
	}
}

// TestPlanAheadColumnOrder: parts are checked in the order planning
// reaches them, not in manifest order, so the part refused for columns
// that differ (COL-5) is the later one reached.
func TestPlanAheadColumnOrder(t *testing.T) {
	type narrow struct {
		Key  []byte `parquet:"key"`
		Size int32  `parquet:"size"`
	}
	type wide struct {
		Key  []byte `parquet:"key"`
		Size int64  `parquet:"size"`
	}
	dir := write(t, testutil.Dataset{Parts: []testutil.Part{
		{Rows: []narrow{{[]byte("a1"), 1}, {[]byte("a3"), 1}}},
		{Rows: []wide{{[]byte("b1"), 2}, {[]byte("b3"), 2}}},
	}})
	a, b := Selection{Span: KeySpan([]byte("a2"))}, Selection{Span: KeySpan([]byte("b2"))}
	for _, tc := range []struct {
		sels    []Selection
		refused int
	}{{[]Selection{a, b}, 1}, {[]Selection{b, a}, 0}} {
		d := openWith(t, ctx, dirOf(t, dir), OpenOptions{}, false)
		_, err := d.Plan(ctx, tc.sels, nil, nil)
		if RefusalCodeOf(err) != CodeInconsistentColumn || err.(*RefusalError).Part != testutil.PartPath(tc.refused) {
			t.Errorf("%v, want part %d refused", err, tc.refused)
		}
	}
}

// TestPlanAheadWindow: planning has at most the internal limit's parts
// opened beyond the one it checks, and as many ranges in flight, and a
// local reader opens one part at a time.
func TestPlanAheadWindow(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	verified(t, dir, OpenOptions{})                 // decoders made outside the bubble
	for _, name := range []string{"rows", "keys"} { // nothing is checked before the first window
		run := aheadPlans(keys)[name]
		for _, tc := range []struct {
			slots, opened int
			local         bool
		}{{1, 1, false}, {3, 3, false}, {3, 1, true}} {
			synctest.Test(t, func(t *testing.T) {
				src := newVersionSource(t, dir)
				gate := make(chan struct{})
				var gated atomic.Bool
				src.read = func(string, int, []byte, int64) {
					if !gated.Load() {
						<-gate
					}
				}
				limited := &limitSource{Source: src, delay: time.Millisecond}
				d := openWith(t, ctx, limited, OpenOptions{}, tc.local)
				d.r.concurrency = tc.slots
				done := make(chan error, 1)
				go func() {
					_, err := run(ctx, d, nil)
					done <- err
				}()
				synctest.Wait()
				time.Sleep(time.Second)
				synctest.Wait()
				if got := src.opened.Load(); got != int64(tc.opened) {
					t.Errorf("%s, %+v: %d parts opened while the first waits", name, tc, got)
				}
				gated.Store(true)
				close(gate)
				must(t, <-done)
				if got := limited.most.Load(); got > int64(tc.slots) {
					t.Errorf("%s, %+v: %d reads at once", name, tc, got)
				}
				must(t, d.Close())
			})
		}
	}
}

// ctxSource is a Source whose part reads wait on the bubble's clock and
// end with their context.
type ctxSource struct{ *countingSource }

type ctxFile struct{ SourceFile }

func (s ctxSource) Open(c context.Context, name string) (SourceFile, error) {
	f, err := s.countingSource.Open(c, name)
	if err != nil || !strings.HasPrefix(name, "data/") {
		return f, err
	}
	return ctxFile{f}, nil
}

func (f ctxFile) WithContext(c context.Context) io.ReaderAt {
	return readerFunc(func(p []byte, off int64) (int, error) {
		select {
		case <-time.After(10 * time.Millisecond):
			return f.ReadAt(p, off)
		case <-c.Done():
			return 0, c.Err()
		}
	})
}

// TestPlanAheadCancel: a plan cancelled at any point, by its caller or by
// Close, returns at once with that error, leaves no goroutine (the bubble
// would not end) and no file it did not keep open, and refuses no part: a
// later plan over the same Dataset succeeds.
func TestPlanAheadCancel(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	verified(t, dir, OpenOptions{})
	for name, run := range aheadPlans(keys) {
		for _, closing := range []bool{false, true} {
			for step := range 8 {
				synctest.Test(t, func(t *testing.T) {
					src := &countingSource{Source: dirOf(t, dir)}
					d := openWith(t, ctx, ctxSource{src}, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: 1 << 10}}, false)
					d.r.concurrency = 4
					c, cancel := context.WithCancel(ctx)
					defer cancel()
					done := make(chan error, 1)
					go func() {
						_, err := run(c, d, nil)
						done <- err
					}()
					at := time.Duration(step)*10*time.Millisecond + 5*time.Millisecond
					time.Sleep(at)
					stopped := time.Now()
					want := context.Canceled
					if closing {
						want = ErrClosed
						must(t, d.Close())
					} else {
						cancel()
					}
					err := <-done
					if !errors.Is(err, want) && err != nil {
						t.Errorf("%s at %v: %v, want %v", name, at, err, want)
					}
					if wait := time.Since(stopped); wait != 0 {
						t.Errorf("%s at %v: returned %v after it was ended", name, at, wait)
					}
					if step == 0 && err == nil {
						t.Errorf("%s ended before it was cancelled", name)
					}
					if !closing {
						_, err = run(ctx, d, nil)
						must(t, err)
						must(t, d.Close())
					}
					if o, c := src.opened.Load(), src.closed.Load(); o != c {
						t.Errorf("%s at %v: %d files opened, %d closed", name, at, o, c)
					}
				})
			}
		}
	}
}

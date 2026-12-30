// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// sharedOps are requests that check every part of a dataset of keys, by
// the way each comes to them.
func sharedOps(keys []string) map[string]func(context.Context, *Dataset, *ReadStats) error {
	return map[string]func(context.Context, *Dataset, *ReadStats) error{
		"plan": func(c context.Context, d *Dataset, st *ReadStats) error {
			_, err := d.Plan(c, []Selection{{}}, []string{"size", "name"}, st)
			return err
		},
		"plan rows": func(c context.Context, d *Dataset, st *ReadStats) error {
			_, err := d.PlanRows(c, []RowSpan{d.r.rowSpan(0, d.r.rows)}, []string{"size"}, st)
			return err
		},
		"verify": func(c context.Context, d *Dataset, st *ReadStats) error { return d.Verify(c, st) },
		"rows": func(c context.Context, d *Dataset, st *ReadStats) error {
			rows, err := d.Rows(c, Query{Limit: int64(len(keys)) + 1}, st)
			if err == nil && len(rows) != len(keys) {
				return fmt.Errorf("%d rows, want %d", len(rows), len(keys))
			}
			return err
		},
	}
}

// TestSharedFetch: requests that come at once to parts no read has checked
// open and read each once between them, whichever way each reaches it, and
// their statistics together count the source's reads once.
func TestSharedFetch(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	ops := sharedOps(keys)
	must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil)) // decoders made outside the bubble
	run := func(ranged bool, names ...string) (opens, reads int64) {
		synctest.Test(t, func(t *testing.T) {
			src := &trackSource{Source: dirOf(t, dir), ranged: ranged, delay: func(string) time.Duration { return time.Millisecond }}
			d := openWith(t, ctx, src, OpenOptions{}, false)
			sts := make([]ReadStats, len(names))
			var wg sync.WaitGroup
			for i, name := range names {
				wg.Go(func() {
					if err := ops[name](ctx, d, &sts[i]); err != nil {
						t.Errorf("%s: %v", name, err)
					}
				})
			}
			wg.Wait()
			opens, reads = src.opens.Load(), src.reads.Load()
			src.check(t, d, sts...)
			src.closed(t, d)
		})
		return opens, reads
	}
	for _, ranged := range []bool{false, true} {
		// Plans read the parts' heads and ends alone: eight as one.
		_, want := run(ranged, "plan")
		if opens, reads := run(ranged, strings.Fields(strings.Repeat("plan ", 8))...); opens != aheadParts || reads != want {
			t.Errorf("ranged %v: 8 plans open %d parts and make %d reads, one plan %d and %d", ranged, opens, reads, aheadParts, want)
		}
		for _, names := range [][]string{{"plan", "plan rows", "plan"}, {"plan", "verify"}, {"verify", "plan"}, {"verify", "verify"}, {"plan", "rows", "rows", "verify"}} {
			if opens, _ := run(ranged, names...); opens != aheadParts {
				t.Errorf("ranged %v: %v open %d parts, want %d", ranged, names, opens, aheadParts)
			}
		}
	}
}

// TestSharedFetchCancel: a request cancelled while others wait for a fetch
// it started, or joined, returns at once, and theirs go on, with no part
// opened again; a fetch every request has left stops, and a later request
// makes its own.
func TestSharedFetchCancel(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil))
	for name, op := range sharedOps(keys) {
		for _, cancelled := range [][]bool{{true, false, false}, {false, true, false}, {true, true, false}, {true, true, true}} {
			for _, slots := range []int{2, readConcurrency} { // with fetches waiting for a slot, and without
				synctest.Test(t, func(t *testing.T) {
					src := &trackSource{Source: dirOf(t, dir), delay: func(string) time.Duration { return 10 * time.Millisecond }}
					d := openWith(t, ctx, src, OpenOptions{}, false)
					d.r.concurrency = slots
					sts := make([]ReadStats, len(cancelled), len(cancelled)+1)
					c, cancel := context.WithCancel(ctx)
					defer cancel()
					start := time.Now()
					var wg sync.WaitGroup
					for i, end := range cancelled {
						wg.Go(func() {
							if !end {
								if err := op(ctx, d, &sts[i]); err != nil {
									t.Errorf("%s, %v: operation %d: %v", name, cancelled, i, err)
								}
								return
							}
							if err := op(c, d, &sts[i]); !errors.Is(err, context.Canceled) || time.Since(start) != 5*time.Millisecond {
								t.Errorf("%s, %v: operation %d: %v after %v", name, cancelled, i, err, time.Since(start))
							}
						})
						synctest.Wait() // the first starts the fetches
					}
					time.Sleep(5 * time.Millisecond)
					cancel()
					wg.Wait()
					if cancelled[2] { // all of them
						if n := src.held.Load(); n != 0 {
							t.Errorf("%s: %d files open after every request ended", name, n)
						}
						sts = append(sts, ReadStats{})
						must(t, op(ctx, d, &sts[3]))
					} else if n := src.opens.Load(); n != aheadParts {
						t.Errorf("%s, %v: %d parts opened, want %d", name, cancelled, n, aheadParts)
					}
					src.check(t, d, sts...)
					src.closed(t, d)
				})
			}
		}
	}
}

// TestSharedFetchFails: a fetch that fails reports to every request that
// waits for it, once each and in errors of their own; the failure is not
// kept, and a later request fetches the part again.
func TestSharedFetchFails(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil))
	lost := errors.New("lost")
	for name, op := range sharedOps(keys) {
		for _, limited := range []bool{false, true} { // a limit's error, or the source's
			synctest.Test(t, func(t *testing.T) {
				var failing atomic.Bool
				failing.Store(true)
				src := &trackSource{Source: dirOf(t, dir), delay: func(string) time.Duration { return time.Millisecond }}
				src.fault = func(path string, _ int64, _ int) error {
					if failing.Load() && path == testutil.PartPath(0) && !limited {
						return lost
					}
					return nil
				}
				d := openWith(t, ctx, src, OpenOptions{}, false)
				if limited {
					d.r.limits.FooterBytes = 16
				}
				errs, sts := make([]error, 4), make([]ReadStats, 5)
				var wg sync.WaitGroup
				for i := range errs {
					wg.Go(func() { errs[i] = op(ctx, d, &sts[i]) })
				}
				wg.Wait()
				for i, err := range errs {
					var limit *LimitError
					switch {
					case !limited && !errors.Is(err, lost), limited && !errors.As(err, &limit):
						t.Errorf("%s: operation %d: %v", name, i, err)
					case limited && limit.Max != 16:
						t.Errorf("%s: operation %d: an error another request changed: %v", name, i, err)
					case limited:
						limit.Max = 0
					}
				}
				src.mu.Lock()
				held := len(src.handles)
				src.mu.Unlock()
				if n := src.opens.Load(); n != int64(held) {
					t.Errorf("%s: %d opens of %d parts", name, n, held)
				}
				failing.Store(false)
				d.r.limits.FooterBytes = (Limits{}).withDefaults().FooterBytes
				must(t, op(ctx, d, &sts[4]))
				src.check(t, d, sts...)
				src.closed(t, d)
			})
		}
	}
}

// TestSharedKeyIndex: requests that come at once to a row group whose key
// page index no read has loaded load it once between them; when the one
// loading it is cancelled, another does.
func TestSharedKeyIndex(t *testing.T) {
	keys := fixtureKeys(300)
	dir := write(t, parts(testutil.Part{PageBytes: 400}, keys))
	must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil))
	for _, cancelled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			src := &trackSource{Source: dirOf(t, dir), delay: func(string) time.Duration { return 10 * time.Millisecond }}
			d := openWith(t, ctx, src, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: 8}}, false)
			_, err := d.r.part(ctx, 0, new(ReadStats))
			must(t, err)
			before := src.reads.Load()
			c, cancel := context.WithCancel(ctx)
			defer cancel()
			sts := make([]ReadStats, 6)
			var wg sync.WaitGroup
			for i := range sts {
				wg.Go(func() {
					opCtx := ctx
					if i == 0 {
						opCtx = c
					}
					_, err := d.r.parts[0].keyIndex(opCtx, 0, &sts[i])
					if want := cancelled && i == 0; errors.Is(err, context.Canceled) != want || err != nil && !want {
						t.Errorf("cancelled %v: request %d: %v", cancelled, i, err)
					}
				})
				synctest.Wait()
			}
			want := int64(2) // the ColumnIndex and the OffsetIndex
			if cancelled {
				time.Sleep(5 * time.Millisecond)
				cancel()
				want = 4
			}
			wg.Wait()
			var sum ReadStats
			for _, st := range sts {
				sum.Add(st)
			}
			if reads := src.reads.Load() - before; sum.IndexLoads != 1 || reads != want || sum.SourceReads != want || len(d.r.indexLoads) != 0 {
				t.Errorf("cancelled %v: %d loads, %d reads, %d counted, %d left", cancelled, sum.IndexLoads, reads, sum.SourceReads, len(d.r.indexLoads))
			}
			src.closed(t, d)
		})
	}
}

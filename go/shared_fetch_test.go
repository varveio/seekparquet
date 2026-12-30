// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/parquet-go/parquet-go/format"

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

// TestSharedFetchRaces: plans, Verify and reads that fetch and check the same
// files at once, in windows smaller than the dataset, with later parts'
// reads ending first, each return what they return alone; each file is
// opened once, whichever way each request reaches it, and the operations'
// statistics together count every open and read of the source; also when
// one operation is cancelled mid-window.
func TestSharedFetchRaces(t *testing.T) {
	keys := fixtureKeys(3600)
	whole := write(t, parts(aheadPart, split(keys, aheadParts)...))
	sliced := slicedAhead(t)
	for _, ds := range []struct{ name, dir, manifest string }{
		{"parts", whole, ""}, {"sliced", sliced.dir, sliced.manifest},
	} {
		opt := OpenOptions{ManifestPath: ds.manifest, Read: ReadPolicy{MetadataPrefetchBytes: 2 << 10}}
		verified(t, ds.dir, OpenOptions{ManifestPath: ds.manifest}) // decoders made outside the bubble
		plan := func(c context.Context, d *Dataset, st *ReadStats) error {
			p, err := d.Plan(c, []Selection{{}}, []string{"size", "name"}, st)
			if err == nil {
				if n, exact := p.Count(); n != d.r.rows || !exact {
					return fmt.Errorf("planned %d rows, exact %v", n, exact)
				}
			}
			return err
		}
		verify := func(c context.Context, d *Dataset, st *ReadStats) error { return d.Verify(c, st) }
		// ends reaches the parts last first, each by its first and last keys.
		ends := func(c context.Context, d *Dataset, st *ReadStats) error {
			var sels []Selection
			for i := len(d.r.parts) - 1; i >= 0; i-- {
				p := d.r.parts[i]
				sels = append(sels, Selection{Span: Span{Start: p.minKey, StartExclusive: true, End: p.maxKey}})
			}
			_, err := d.Plan(c, sels, nil, st)
			return err
		}
		ops := map[string][]func(context.Context, *Dataset, *ReadStats) error{
			"plans":           {plan, plan},
			"plan and verify": {plan, verify},
			"opposite orders": {plan, ends, verify},
		}
		for name, run := range ops {
			for _, ranged := range []bool{false, true} {
				for _, slots := range []int{2, 5} {
					for _, cancelAt := range []time.Duration{0, 7, 25, 60} {
						label := fmt.Sprintf("%s, %s, ranged %v, %d slots, cancelled at %d", ds.name, name, ranged, slots, cancelAt)
						synctest.Test(t, func(t *testing.T) {
							src := &trackSource{Source: dirOf(t, ds.dir), ranged: ranged}
							src.delay = func(name string, _ int64, _ int) time.Duration {
								var i int
								_, _ = fmt.Sscanf(name, "data/part-%d.parquet", &i)
								return time.Duration(20-i) * time.Millisecond // later parts end first
							}
							d := openWith(t, ctx, src, opt, false)
							d.r.concurrency = slots
							errs, sts := make([]error, len(run)), make([]ReadStats, len(run))
							c, cancel := context.WithCancel(ctx)
							defer cancel()
							var wg sync.WaitGroup
							for i, op := range run {
								opCtx := ctx
								if i == 0 {
									opCtx = c
								}
								wg.Go(func() { errs[i] = op(opCtx, d, &sts[i]) })
							}
							if cancelAt > 0 {
								time.Sleep(cancelAt * time.Millisecond)
								cancel()
							}
							wg.Wait()
							for i, err := range errs {
								if err != nil && !(i == 0 && cancelAt > 0 && errors.Is(err, context.Canceled)) {
									t.Errorf("%s: operation %d: %v", label, i, err)
								}
							}
							if n := src.opens.Load(); cancelAt == 0 && n != int64(len(d.r.files)) {
								t.Errorf("%s: %d files opened of %d", label, n, len(d.r.files))
							}
							src.check(t, d, sts...)
							for _, p := range d.r.parts {
								if !p.ready.Load() {
									t.Errorf("%s: part %s left unchecked", label, p.name)
									break
								}
							}
							src.closed(t, d)
						})
					}
				}
			}
		}
	}
}

// TestSharedFetchReads: plans that come at once to parts no read has
// checked make one plan's reads between them.
func TestSharedFetchReads(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	verified(t, dir, OpenOptions{})
	plan := sharedOps(keys)["plan"]
	for _, ranged := range []bool{false, true} {
		reads := func(plans int) (n int64) {
			synctest.Test(t, func(t *testing.T) {
				src := &trackSource{Source: dirOf(t, dir), ranged: ranged, delay: func(string, int64, int) time.Duration { return time.Millisecond }}
				d := openWith(t, ctx, src, OpenOptions{}, false)
				var wg sync.WaitGroup
				for range plans {
					wg.Go(func() {
						if err := plan(ctx, d, nil); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				n = src.reads.Load()
				src.closed(t, d)
			})
			return n
		}
		if one, eight := reads(1), reads(8); one != eight {
			t.Errorf("ranged %v: 8 plans make %d reads, one %d", ranged, eight, one)
		}
	}
}

// TestSharedFetchAlone: a request that needs a part's footer alone does not
// wait for the key pages a Verify it shares the fetch with reads, and checks
// the part's head itself.
func TestSharedFetchAlone(t *testing.T) {
	dir := write(t, parts(testutil.Part{PageBytes: 400}, fixtureKeys(2400)))
	verified(t, dir, OpenOptions{})
	info, err := os.Stat(partFile(dir, 0))
	must(t, err)
	check := func(t *testing.T, code RefusalCode) {
		const tail = 8 << 10
		src := &trackSource{Source: dirOf(t, dir), delay: func(_ string, off int64, n int) time.Duration {
			if n > 4 && off < info.Size()-tail { // a key page
				return time.Hour
			}
			return time.Millisecond
		}}
		d := openWith(t, ctx, src, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: tail}}, false)
		c, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- d.Verify(c, nil) }()
		synctest.Wait()
		began := time.Now()
		if _, err := d.Columns(ctx, 0, nil); RefusalCodeOf(err) != code || code == "" && err != nil {
			t.Errorf("Columns: %v, want %q", err, code)
		}
		if wait := time.Since(began); wait > time.Second {
			t.Errorf("Columns waited %v", wait)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Verify: %v", err)
		}
		src.closed(t, d)
	}
	synctest.Test(t, func(t *testing.T) { check(t, "") })
	setHead(t, dir, 0, "XAR1")
	synctest.Test(t, func(t *testing.T) { check(t, CodeInvalidFooter) })
}

// TestSharedFetchCancel: a request cancelled while others wait for a fetch
// it started, or joined, returns at once, and theirs go on, with no part
// opened again; a fetch every request has left stops, and a later request
// makes its own.
func TestSharedFetchCancel(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	verified(t, dir, OpenOptions{})
	for name, op := range sharedOps(keys) {
		for _, cancelled := range [][]bool{{true, false, false}, {false, true, false}, {true, true, false}, {true, true, true}} {
			for _, slots := range []int{2, readConcurrency} { // with fetches waiting for a slot, and without
				synctest.Test(t, func(t *testing.T) {
					src := &trackSource{Source: dirOf(t, dir), delay: func(string, int64, int) time.Duration { return 10 * time.Millisecond }}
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
	verified(t, dir, OpenOptions{})
	lost := errors.New("lost")
	for name, op := range sharedOps(keys) {
		for _, limits := range []Limits{{}, {FooterBytes: 16}, {MetadataMemory: 16}} { // the source's error, or a limit's
			limited := limits != Limits{}
			synctest.Test(t, func(t *testing.T) {
				var failing atomic.Bool
				failing.Store(true)
				src := &trackSource{Source: dirOf(t, dir), delay: func(string, int64, int) time.Duration { return time.Millisecond }}
				src.fault = func(path string, _ int64, _ int) error {
					if failing.Load() && path == testutil.PartPath(0) && !limited {
						return lost
					}
					return nil
				}
				d := openWith(t, ctx, src, OpenOptions{}, false)
				sound := d.r.limits
				if limited {
					d.r.limits = limits.withDefaults()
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
				d.r.limits = sound
				must(t, op(ctx, d, &sts[4]))
				src.check(t, d, sts...)
				src.closed(t, d)
			})
		}
	}
}

// TestSharedFetchFaultOrder: of several faults in a part's head, end and
// footer, every request reports the same first one: a failed read of the
// head, then of the end, a bad magic, a limit, the footer, its stamps.
func TestSharedFetchFaultOrder(t *testing.T) {
	keys := fixtureKeys(1200)
	head, end := errors.New("head"), errors.New("end")
	faults := []struct {
		name  string
		edit  func(raw []byte)
		reads error
		limit Limits
		want  func(error) bool
	}{
		{name: "head read", reads: head, want: func(err error) bool { return errors.Is(err, head) }},
		{name: "end read", reads: end, want: func(err error) bool { return errors.Is(err, end) }},
		{name: "magic", edit: func(raw []byte) { copy(raw, "XAR1") }, want: func(err error) bool { return RefusalCodeOf(err) == CodeInvalidFooter }},
		{name: "limit", limit: Limits{FooterBytes: 64}, want: func(err error) bool { return errors.Is(err, ErrLimitExceeded) }},
		{name: "stamps", want: func(err error) bool { return RefusalCodeOf(err) == CodeStampMismatch }},
	}
	for first := range faults { // the fault, and every one after it
		dir := write(t, parts(aheadPart, split(keys, 2)...))
		rewrite(t, dir, 0, func(m *format.FileMetaData) { m.KeyValueMetadata = nil })
		raw, err := os.ReadFile(partFile(dir, 0))
		must(t, err)
		var limits Limits
		failing := map[error]bool{}
		for _, f := range faults[first:] {
			if f.edit != nil {
				f.edit(raw)
			}
			if f.reads != nil {
				failing[f.reads] = true
			}
			if f.limit != (Limits{}) {
				limits = f.limit
			}
		}
		must(t, os.WriteFile(partFile(dir, 0), raw, 0o644))
		for name, op := range sharedOps(keys) {
			src := &trackSource{Source: dirOf(t, dir), fault: func(path string, off int64, n int) error {
				switch {
				case path != testutil.PartPath(0):
				case off == 0 && failing[head]:
					return head
				case off > 0 && failing[end]:
					return end
				}
				return nil
			}}
			d := openWith(t, ctx, src, OpenOptions{Limits: limits, Read: ReadPolicy{MetadataPrefetchBytes: 512}}, false)
			var st ReadStats
			if err := op(ctx, d, &st); !faults[first].want(err) {
				t.Errorf("%s, %s: %v", faults[first].name, name, err)
			}
			src.check(t, d, st)
			src.closed(t, d)
		}
	}
}

// TestVerifyReadsPageOnce: Verify of entries of a checked file that share a
// key page reads the page once.
func TestVerifyReadsPageOnce(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(7)), 60, true, 0)
	var segments []slicedSegment
	for i := range g {
		segments = append(segments, slicedSegment{groups: g[i : i+1], file: 0, selected: true})
	}
	ds := buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 4 << 10} })
	src := &trackSource{Source: dirOf(t, ds.dir)}
	d := openWith(t, ctx, src, OpenOptions{ManifestPath: ds.manifest}, false)
	d.r.concurrency = 1
	_, err := d.r.part(ctx, 0, new(ReadStats))
	must(t, err)
	_, err = d.r.parts[0].keyIndex(ctx, 0, new(ReadStats))
	must(t, err)
	read := map[int64]int{}
	src.fault = func(_ string, off int64, _ int) error {
		read[off]++
		return nil
	}
	must(t, d.Verify(ctx, nil))
	for off, n := range read {
		if n > 1 {
			t.Errorf("the page at %d read %d times", off, n)
		}
	}
	if len(read) == 0 {
		t.Error("Verify read no page")
	}
}

// TestSharedKeyIndex: requests that come at once to a row group whose key
// page index no read has loaded load it once between them; when the one
// loading it is cancelled, another does.
func TestSharedKeyIndex(t *testing.T) {
	keys := fixtureKeys(300)
	dir := write(t, parts(testutil.Part{PageBytes: 400}, keys))
	verified(t, dir, OpenOptions{})
	for _, cancelled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			src := &trackSource{Source: dirOf(t, dir), delay: func(string, int64, int) time.Duration { return 10 * time.Millisecond }}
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
			if reads := src.reads.Load() - before; sum.IndexLoads != 1 || reads != want || sum.SourceReads != want {
				t.Errorf("cancelled %v: %d loads, %d reads, %d counted", cancelled, sum.IndexLoads, reads, sum.SourceReads)
			}
			src.closed(t, d)
		})
	}
}

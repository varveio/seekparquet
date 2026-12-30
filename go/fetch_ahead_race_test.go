// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// trackSource is a Source that records what a reader does with its part
// files: the handles opened, closed, closed twice and held at once, and the
// reads made of them, each taking delay on the bubble's clock and ending
// with its context. fault, when set, fails a read.
type trackSource struct {
	Source
	ranged bool // files are RangeReaders
	delay  func(name string) time.Duration
	fault  func(name string, off int64, n int) error

	opens, reads, bytes, again, held, peak atomic.Int64
	mu                                     sync.Mutex
	handles                                map[string]int // open handles by path
}

type trackFile struct {
	SourceFile
	s      *trackSource
	name   string
	closed atomic.Bool
}

type trackRangeFile struct{ *trackFile }

func (s *trackSource) Open(c context.Context, name string) (SourceFile, error) {
	f, err := s.Source.Open(c, name)
	if err != nil || !strings.HasPrefix(name, "data/") {
		return f, err
	}
	s.opens.Add(1)
	n := s.held.Add(1)
	for m := s.peak.Load(); n > m && !s.peak.CompareAndSwap(m, n); m = s.peak.Load() {
	}
	s.count(name, 1)
	a := &trackFile{SourceFile: f, s: s, name: name}
	if s.ranged {
		return trackRangeFile{a}, nil
	}
	return a, nil
}

func (s *trackSource) count(name string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handles == nil {
		s.handles = map[string]int{}
	}
	s.handles[name] += n
}

func (f *trackFile) Close() error {
	if f.closed.Swap(true) {
		f.s.again.Add(1)
		return nil
	}
	f.s.held.Add(-1)
	f.s.count(f.name, -1)
	return f.SourceFile.Close()
}

func (f *trackFile) read(c context.Context, p []byte, off int64) (int, error) {
	f.s.reads.Add(1)
	f.s.bytes.Add(int64(len(p)))
	if f.s.delay != nil {
		select {
		case <-time.After(f.s.delay(f.name)):
		case <-c.Done():
			return 0, c.Err()
		}
	}
	if f.closed.Load() {
		return 0, os.ErrClosed
	}
	if f.s.fault != nil {
		if err := f.s.fault(f.name, off, len(p)); err != nil {
			return 0, err
		}
	}
	return f.SourceFile.ReadAt(p, off)
}

func (f *trackFile) ReadAt(p []byte, off int64) (int, error) {
	return f.read(context.Background(), p, off)
}

func (f *trackFile) WithContext(c context.Context) io.ReaderAt {
	return readerFunc(func(p []byte, off int64) (int, error) { return f.read(c, p, off) })
}

func (f trackRangeFile) ReadRanges(c context.Context, ranges []ReadRange) error {
	errs := make([]error, len(ranges))
	failed := false
	for i, rg := range ranges {
		_, errs[i] = f.read(c, rg.Buf, rg.Off)
		failed = failed || errs[i] != nil
	}
	if failed {
		return &BatchError{Errs: errs}
	}
	return nil
}

// check asserts, with no read running, that d holds one open handle of each
// file it checked and none of any other, that none was closed twice, and
// that sts, every operation's, count the opens and reads the source saw.
func (s *trackSource) check(t *testing.T, d *Dataset, sts ...ReadStats) {
	t.Helper()
	s.mu.Lock()
	for _, f := range d.r.files {
		want := 0
		if f.ready.Load() {
			want = 1
		}
		if got := s.handles[f.name]; got != want {
			t.Errorf("%s: %d open handles, checked %v", f.name, got, f.ready.Load())
		}
	}
	s.mu.Unlock()
	if n := s.again.Load(); n != 0 {
		t.Errorf("%d handles closed twice", n)
	}
	var sum ReadStats
	for _, st := range sts {
		sum.Add(st)
	}
	if o, r, b := s.opens.Load(), s.reads.Load(), s.bytes.Load(); int64(sum.PartsOpened) != o || sum.SourceReads != r || sum.SourceBytes != b {
		t.Errorf("stats count %d opens, %d reads, %d bytes; the source %d, %d, %d", sum.PartsOpened, sum.SourceReads, sum.SourceBytes, o, r, b)
	}
}

// closed closes d and asserts that no handle is left open.
func (s *trackSource) closed(t *testing.T, d *Dataset) {
	t.Helper()
	must(t, d.Close())
	if held, again := s.held.Load(), s.again.Load(); held != 0 || again != 0 {
		t.Errorf("after Close: %d handles open, %d closed twice", held, again)
	}
}

// slicedAhead is sliced entries, six of each of four files, in turn, so
// that a window holds several entries of one file.
func slicedAhead(t *testing.T) *slicedDataset {
	g := slicedGroups(rand.New(rand.NewSource(5)), 480, true, 0)
	var segments []slicedSegment
	for i := range 24 {
		segments = append(segments, slicedSegment{groups: g[20*i : 20*(i+1)], file: i % 4, selected: true})
	}
	return buildSlicedWith(t, true, segments, func(int) testutil.Part { return testutil.Part{PageBytes: 128, GroupRows: 32} })
}

// TestPlanAheadRaces: plans, Verify and reads that fetch and check the same
// files at once, in windows smaller than the dataset, with later parts'
// reads ending first, each return what they return alone; each file is kept
// open by one handle, every other is closed once, and the operations'
// statistics together count every open and read of the source; also when
// one operation is cancelled mid-window.
func TestPlanAheadRaces(t *testing.T) {
	keys := fixtureKeys(3600)
	whole := write(t, parts(aheadPart, split(keys, aheadParts)...))
	sliced := slicedAhead(t)
	for _, ds := range []struct{ name, dir, manifest string }{
		{"parts", whole, ""}, {"sliced", sliced.dir, sliced.manifest},
	} {
		opt := OpenOptions{ManifestPath: ds.manifest, Read: ReadPolicy{MetadataPrefetchBytes: 2 << 10}}
		must(t, open(t, ds.dir, OpenOptions{ManifestPath: ds.manifest}).Verify(ctx, nil)) // decoders made outside the bubble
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
							src.delay = func(name string) time.Duration {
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

// TestPlanAheadClose: a Dataset closed during plans ends them with
// ErrClosed, after which no handle is open and none was closed twice.
func TestPlanAheadClose(t *testing.T) {
	sliced := slicedAhead(t)
	must(t, open(t, sliced.dir, OpenOptions{ManifestPath: sliced.manifest}).Verify(ctx, nil))
	for at := range 12 {
		synctest.Test(t, func(t *testing.T) {
			src := &trackSource{Source: dirOf(t, sliced.dir), delay: func(string) time.Duration { return 2 * time.Millisecond }}
			d := openWith(t, ctx, src, OpenOptions{ManifestPath: sliced.manifest, Read: ReadPolicy{MetadataPrefetchBytes: 8}}, false)
			d.r.concurrency = 3
			errs := make([]error, 3)
			var wg sync.WaitGroup
			for i := range errs {
				wg.Go(func() { _, errs[i] = d.Plan(ctx, []Selection{{}}, []string{"size", "name"}, nil) })
			}
			time.Sleep(time.Duration(at) * time.Millisecond)
			src.closed(t, d)
			wg.Wait()
			for _, err := range errs {
				if !errors.Is(err, ErrClosed) && (err != nil || at == 0) {
					t.Errorf("closed at %d: %v", at, err)
				}
			}
			if n := src.held.Load(); n != 0 {
				t.Errorf("closed at %d: %d handles open after the plans", at, n)
			}
		})
	}
}

// TestPlanAheadBound: each concurrent operation holds at most its window of
// parts fetched and unchecked, so of their ends' bytes and open files, and
// operations over the same parts hold one window between them; a failed
// plan leaves open the files of the parts it checked alone.
func TestPlanAheadBound(t *testing.T) {
	const n, slots, plans, tail = 39, 4, 3, 1 << 10
	keys := fixtureKeys(3900)
	for _, tc := range []struct{ broken, apart bool }{{false, false}, {true, false}, {false, true}} {
		broken, windows, share := tc.broken, 1, int64(0) // share is the parts between two plans' first
		if tc.apart {
			windows, share = plans, n/plans
		}
		dir := write(t, parts(testutil.Part{GroupRows: 50, PageBytes: 200}, split(keys, n)...))
		must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil))
		if broken {
			setHead(t, dir, 3, "XAR1")
		}
		synctest.Test(t, func(t *testing.T) {
			// The reads of each plan's first part end last: the windows fill
			// behind it.
			slow := map[string]bool{}
			for i := range plans {
				slow[testutil.PartPath(i*int(share))] = true
			}
			src := &trackSource{Source: dirOf(t, dir), delay: func(name string) time.Duration {
				if slow[name] {
					return time.Hour
				}
				return time.Millisecond
			}}
			d := openWith(t, ctx, src, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: tail}}, false)
			d.r.concurrency = slots
			errs, sts := make([]error, plans), make([]ReadStats, plans)
			var wg sync.WaitGroup
			for i := range plans {
				wg.Go(func() {
					rows := d.r.rowSpan(int64(i)*share*d.r.parts[0].rows, d.r.rows)
					if tc.apart {
						rows = d.r.rowSpan(rows.Start.ordinal, rows.Start.ordinal+share*d.r.parts[0].rows)
					}
					_, errs[i] = d.PlanRows(ctx, []RowSpan{rows}, []string{"size"}, &sts[i])
				})
			}
			time.Sleep(time.Minute)
			want := int64(windows * slots)
			if broken {
				want-- // the fetch of the broken part closed it
			}
			if held := src.held.Load(); held != want {
				t.Errorf("broken %v: %d files open while the first part's checks wait, want %d", broken, held, want)
			}
			if b := src.bytes.Load(); b > int64(windows*slots*(tail+4+4<<10)) { // the end, the head, the rest of the footer
				t.Errorf("%d bytes read ahead in %d windows of %d parts", b, windows, slots)
			}
			wg.Wait()
			for _, err := range errs {
				if (RefusalCodeOf(err) == CodeInvalidFooter) != broken || err != nil && !broken {
					t.Errorf("broken %v: %v", broken, err)
				}
			}
			// The files kept, and those of the windows at the end.
			if peak := src.peak.Load(); peak > n+(plans-1)*slots {
				t.Errorf("%d files open at once", peak)
			}
			src.check(t, d, sts...)
			if held := src.held.Load(); broken && held != 3 || !broken && held != n {
				t.Errorf("broken %v: %d files kept open", broken, held)
			}
			src.closed(t, d)
		})
	}
}

// TestPlanAheadDifferential: random plans over random faults return what
// checking the parts one at a time returns: the resolved rows and prices or
// the first error, the parts checked and refused, the retained page-index
// bytes, and the pages decoded.
func TestPlanAheadDifferential(t *testing.T) {
	const n = 8
	noStamps := func(m *format.FileMetaData) { m.KeyValueMetadata = nil }
	failed, planned := 0, 0
	for seed := range int64(60) {
		rng := rand.New(rand.NewSource(seed))
		repeated := seed%2 == 1
		var keys [][]string // each part's, equal keys in runs of up to 40 when repeated
		for p := range n {
			var ks []string
			for i := 0; len(ks) < 150; i++ {
				run := 1
				if repeated && rng.Intn(6) == 0 {
					run = 1 + rng.Intn(40)
				}
				for range run {
					ks = append(ks, fmt.Sprintf("%d/%04d", p, 2*i+1))
				}
			}
			keys = append(keys, ks)
		}
		spec := parts(testutil.Part{GroupRows: 40, PageBytes: 128}, keys...)
		spec.RepeatedKeys = repeated
		dir := write(t, spec)
		// Two independent faults, in most datasets.
		unreadable := map[string]int64{} // the offset from which a part's reads fail
		for range rng.Intn(3) {
			i := rng.Intn(n)
			switch rng.Intn(5) {
			case 0:
				setHead(t, dir, i, "XAR1")
			case 1, 2:
				if _, err := testutil.ReadFooter(partFile(dir, i)); err == nil {
					damageIndex(t, dir, i, []string{"key", "size"}[rng.Intn(2)])
				}
			case 3:
				rewrite(t, dir, i, noStamps)
			case 4:
				unreadable[testutil.PartPath(i)] = int64(rng.Intn(2) * 4)
			}
		}
		// The key of a part, one between its keys, or one outside them all.
		key := func() []byte {
			p := rng.Intn(n)
			ks := keys[p]
			switch rng.Intn(6) {
			case 0:
				return []byte(ks[0])
			case 1:
				return []byte(ks[len(ks)-1])
			case 2:
				return fmt.Appendf(nil, "%d/%04d", p, 2*rng.Intn(80))
			case 3:
				return fmt.Appendf(nil, "%d", rng.Intn(n+1)) // between two parts
			}
			return []byte(ks[rng.Intn(len(ks))])
		}
		for trial := range 6 {
			var sels []Selection
			for range 1 + rng.Intn(7) {
				a, b := key(), key()
				if bytes.Compare(a, b) > 0 && rng.Intn(6) > 0 { // one in six reversed: empty
					a, b = b, a
				}
				sel := Selection{Span: Span{Start: a, StartExclusive: rng.Intn(3) == 0, End: b}}
				switch rng.Intn(5) {
				case 0:
					sel.End = nil
				case 1:
					sel.Span = Span{End: b}
				}
				if rng.Intn(3) == 0 {
					sel.Cursor = &Cursor{Key: key(), Offset: int64(rng.Intn(45))}
				}
				sels = append(sels, sel)
			}
			columns := [][]string{nil, {"size"}, {"name", "size"}}[rng.Intn(3)]
			read := []ReadPolicy{{}, {MetadataPrefetchBytes: 600}, {DisableSpeculation: true}}[rng.Intn(3)]
			outcome := func(concurrency int) (string, error) {
				src := &trackSource{Source: dirOf(t, dir), ranged: trial%2 == 0, fault: func(name string, off int64, n int) error {
					if from, ok := unreadable[name]; ok && off+int64(n) > from {
						return errors.New("unreadable " + name)
					}
					return nil
				}}
				d := openWith(t, ctx, src, OpenOptions{Read: read}, false)
				d.r.concurrency = concurrency
				var st ReadStats
				p, err := d.Plan(ctx, sels, columns, &st)
				src.check(t, d, st)
				retained := int64(0)
				if c := d.r.meta.Load(); c != nil {
					retained = c.memory
				}
				text := strings.ReplaceAll(aheadText(p, err), fmt.Sprintf("{%d ", d.r.id), "{")
				text = fmt.Sprintf("%s; checked %s; retained %d; index memory %d; decoded %d key pages, %d index loads", text, checkedOf(d), retained,
					d.r.indexMemory.Load(), st.KeyPagesDecoded, st.IndexLoads)
				src.closed(t, d)
				return text, err
			}
			want, err := outcome(1)
			if err != nil {
				failed++
			} else {
				planned++
			}
			for _, concurrency := range []int{2, 3, readConcurrency} {
				if got, _ := outcome(concurrency); got != want {
					t.Fatalf("seed %d trial %d, concurrency %d, %s %v:\n%s\none at a time:\n%s", seed, trial, concurrency, selectionsText(sels), columns, got, want)
				}
			}
		}
	}
	if failed < 50 || planned < 50 {
		t.Fatalf("%d plans failed and %d succeeded: the faults do not cover both", failed, planned)
	}
}

// TestPlanAheadUntouchedPart: a selection that ends before the part its
// cursor's key routes to touches no part, though a later selection does: a
// fault there is not reported before one planning reaches first.
func TestPlanAheadUntouchedPart(t *testing.T) {
	dir := write(t, parts(testutil.Part{GroupRows: 2}, []string{"a1", "a3", "a5"}, []string{"c1", "c3", "c5"}, []string{"e1", "e3", "e5"}))
	for i := range 2 {
		rewrite(t, dir, i, func(m *format.FileMetaData) { m.KeyValueMetadata = nil })
	}
	sels := []Selection{
		{Span: Span{End: []byte("b9")}, Cursor: &Cursor{Key: []byte("b1")}}, // routes to c1, past b9
		{Span: KeySpan([]byte("a3"))},
		{Span: KeySpan([]byte("c3"))},
	}
	for _, concurrency := range []int{1, 3} {
		d := openWith(t, ctx, dirOf(t, dir), OpenOptions{}, false)
		d.r.concurrency = concurrency
		_, err := d.Plan(ctx, sels, nil, nil)
		var refusal *RefusalError
		if !errors.As(err, &refusal) || refusal.Part != testutil.PartPath(0) {
			t.Errorf("concurrency %d: %v, want part 0 refused", concurrency, err)
		}
	}
}

// TestPartFetchesPrediction: a part predicted and passed over is dropped,
// not checked, so its fault does not reach the request; its file is closed,
// and reached after all, it is checked by the read that touches it.
func TestPartFetchesPrediction(t *testing.T) {
	keys := fixtureKeys(1200)
	dir := write(t, parts(aheadPart, split(keys, 6)...))
	rewrite(t, dir, 1, func(m *format.FileMetaData) { m.KeyValueMetadata = nil })
	src := &trackSource{Source: dirOf(t, dir)}
	d := openWith(t, ctx, src, OpenOptions{}, false)
	d.r.concurrency = 3
	var st ReadStats
	op, err := d.r.begin(ctx)
	must(t, err)
	f := d.r.fetchUnchecked(op, &st, []int{0, 1, 2, 3, 4})
	must(t, f.reach(0))
	must(t, f.reach(5)) // not predicted
	must(t, f.reach(3)) // past 1 and 2
	if got := checkedOf(d); got != "0 3 " {
		t.Errorf("checked %s", got)
	}
	must(t, f.reach(1)) // passed over
	if _, err := d.r.part(op, 1, &st); RefusalCodeOf(err) != CodeStampMismatch {
		t.Errorf("part 1: %v", err)
	}
	must(t, f.reach(4))
	f.close()
	op.end(&st)
	src.check(t, d, st)
	src.closed(t, d)
}

// TestPlanAheadProjectionFirst: the refusal of a projected column in one
// part comes before a read failure of a later part, though that failure
// ends first.
func TestPlanAheadProjectionFirst(t *testing.T) {
	type plain struct {
		Key []byte `parquet:"key"`
	}
	type nested struct {
		Key   []byte  `parquet:"key"`
		Extra []int64 `parquet:"extra,list"`
	}
	var spec testutil.Dataset
	for i := range 8 {
		k := []byte{byte('a' + i)}
		if i == 2 {
			spec.Parts = append(spec.Parts, testutil.Part{Rows: []nested{{Key: k, Extra: []int64{1, 2}}}})
			continue
		}
		spec.Parts = append(spec.Parts, testutil.Part{Rows: []plain{{k}}})
	}
	dir := write(t, spec)
	must(t, open(t, dir, OpenOptions{}).Verify(ctx, nil))
	for _, concurrency := range []int{1, 4, readConcurrency} {
		synctest.Test(t, func(t *testing.T) {
			src := &trackSource{Source: dirOf(t, dir)}
			src.delay = func(name string) time.Duration {
				if name == testutil.PartPath(3) {
					return 0
				}
				return time.Second
			}
			src.fault = func(name string, _ int64, _ int) error {
				if name == testutil.PartPath(3) {
					return errors.New("unreadable")
				}
				return nil
			}
			d := openWith(t, ctx, src, OpenOptions{}, false)
			d.r.concurrency = concurrency
			var st ReadStats
			_, err := d.Plan(ctx, []Selection{{}}, []string{"extra"}, &st)
			var unsupported *UnsupportedError
			if !errors.As(err, &unsupported) {
				t.Errorf("concurrency %d: %v, want the unsupported column", concurrency, err)
			}
			src.check(t, d, st)
			src.closed(t, d)
		})
	}
}

// TestPrefetchHead: a part fetched ahead without key pages is judged as a
// part read on its own, and as Verify, which reads the head after the end,
// judges it: with the head, the trailer, the footer, the stamps and the
// footer limit bad in any combination; and it makes the same reads as the
// part read on its own.
func TestPrefetchHead(t *testing.T) {
	for faults := range 1 << 5 {
		has := func(bit int) bool { return faults&(1<<bit) != 0 }
		dir := write(t, parts(aheadPart, split(fixtureKeys(1200), 3)...))
		if has(0) {
			rewrite(t, dir, 1, func(m *format.FileMetaData) { m.KeyValueMetadata = nil })
		}
		raw, err := os.ReadFile(partFile(dir, 1))
		must(t, err)
		if has(1) { // a footer that does not decode
			footer := int(raw[len(raw)-8]) | int(raw[len(raw)-7])<<8
			copy(raw[len(raw)-8-footer:], strings.Repeat("\xff", 16))
		}
		if has(2) {
			copy(raw, "XAR1")
		}
		if has(3) {
			copy(raw[len(raw)-4:], "PARE")
		}
		must(t, os.WriteFile(filepath.Clean(partFile(dir, 1)), raw, 0o644))
		var limits Limits
		if has(4) {
			limits.FooterBytes = 64
		}
		for _, tail := range []int64{8, 512, 4 << 10} { // the trailer, part of the footer, all of it
			judge := func(run func(r *reader, st *ReadStats) error) (string, ReadStats) {
				src := &trackSource{Source: dirOf(t, dir)}
				d := openWith(t, ctx, src, OpenOptions{Limits: limits, Read: ReadPolicy{MetadataPrefetchBytes: tail}}, false)
				var st ReadStats
				err := run(d.r, &st)
				src.check(t, d, st)
				src.closed(t, d)
				return refusalOf(err), st
			}
			want, wantStats := judge(func(r *reader, st *ReadStats) error { _, err := r.part(ctx, 1, st); return err })
			got, gotStats := judge(func(r *reader, st *ReadStats) error {
				return r.verifyPartRange(ctx, new(pageMemo), st, probeNone, 1, 2)
			})
			verified, _ := judge(func(r *reader, st *ReadStats) error {
				return r.verifyPartRange(ctx, new(pageMemo), st, probeVerify, 1, 2)
			})
			if got != want || verified != want {
				t.Errorf("faults %05b, tail %d: fetched ahead %s; by Verify %s; alone %s", faults, tail, got, verified, want)
			}
			if gotStats != wantStats {
				t.Errorf("faults %05b, tail %d: fetched ahead %+v; alone %+v", faults, tail, gotStats, wantStats)
			}
			if (want == "<nil>") != (faults == 0) {
				t.Errorf("faults %05b: %s", faults, want)
			}
		}
	}
}

// TestPlanOffsetIndexFetch: the OffsetIndexes read together are only a
// source of bytes: a plan of one part returns what it returns when each is
// read as it is loaded (testNoIndexFetch), whatever part of them the
// retained end holds, with extents outside the file, overlapping, or
// beyond the limit, with a read of any of them failing or short, and with
// no room in the windows.
func TestPlanOffsetIndexFetch(t *testing.T) {
	keys := fixtureKeys(1200)
	base := write(t, parts(aheadPart, split(keys, 2)...))
	meta, err := testutil.ReadFooter(partFile(base, 0))
	must(t, err)
	info, err := os.Stat(partFile(base, 0))
	must(t, err)
	var indexes []format.ColumnChunk // the projected chunks'
	for _, rg := range meta.RowGroups {
		indexes = append(indexes, rg.Columns[1:]...)
	}
	column := func(m *format.FileMetaData, k int) *format.ColumnChunk {
		return &m.RowGroups[k/2].Columns[1+k%2]
	}
	type variant struct {
		name   string
		tail   int64
		limits Limits
		edit   func(m *format.FileMetaData)
		fail   int64 // the offset whose reads fail, 0 for none
		short  bool
		full   bool // the windows have no room
	}
	variants := []variant{{name: "sound", tail: 8}, {name: "no room", tail: 8, full: true}}
	for k, c := range indexes {
		// An end that holds the indexes after this one, and part of it.
		variants = append(variants, variant{name: fmt.Sprintf("tail from inside index %d", k), tail: info.Size() - c.OffsetIndexOffset - int64(c.OffsetIndexLength)/2})
	}
	for _, k := range []int{0, len(indexes) / 2, len(indexes) - 1} {
		at := indexes[k].OffsetIndexOffset
		for name, edit := range map[string]func(c *format.ColumnChunk){
			"outside the file": func(c *format.ColumnChunk) { c.OffsetIndexOffset = 1 << 40 },
			"overflowing":      func(c *format.ColumnChunk) { c.OffsetIndexOffset = 1<<63 - 1 },
			"of no length":     func(c *format.ColumnChunk) { c.OffsetIndexLength = 0 },
			"past its end":     func(c *format.ColumnChunk) { c.OffsetIndexLength *= 3 },
			"over another": func(c *format.ColumnChunk) {
				c.OffsetIndexOffset = indexes[(k+1)%len(indexes)].OffsetIndexOffset
			},
			"mid another": func(c *format.ColumnChunk) { c.OffsetIndexOffset -= 3 },
		} {
			variants = append(variants, variant{name: fmt.Sprintf("index %d %s", k, name), tail: 8,
				edit: func(m *format.FileMetaData) { edit(column(m, k)) }})
		}
		variants = append(variants,
			variant{name: fmt.Sprintf("index %d unreadable", k), tail: 8, fail: at},
			variant{name: fmt.Sprintf("index %d short", k), tail: 8, fail: at, short: true},
			// The failure of index k is not reported before the fault of the
			// index before it.
			variant{name: fmt.Sprintf("index %d unreadable after a malformed one", k), tail: 8, fail: at,
				edit: func(m *format.FileMetaData) { column(m, max(k-1, 0)).OffsetIndexLength = 2 }})
	}
	variants = append(variants, variant{name: "beyond the limit", tail: 8, limits: Limits{PageIndexBytes: 16}})
	fetched := 0
	for _, v := range variants {
		dir := base
		if v.edit != nil {
			dir = write(t, parts(aheadPart, split(keys, 2)...))
			rewrite(t, dir, 0, v.edit)
		}
		for _, ranged := range []bool{false, true} {
			outcome := func(together bool) (string, ReadStats) {
				testNoIndexFetch = !together
				defer func() { testNoIndexFetch = false }()
				src := &trackSource{Source: dirOf(t, dir), ranged: ranged}
				src.fault = func(_ string, off int64, n int) error {
					switch {
					case v.fail == 0 || v.fail < off || v.fail >= off+int64(n):
						return nil
					case v.short:
						return io.ErrUnexpectedEOF
					}
					return errors.New("unreadable")
				}
				d := openWith(t, ctx, src, OpenOptions{Limits: v.limits, Read: ReadPolicy{MetadataPrefetchBytes: v.tail}}, false)
				var st ReadStats
				op, err := d.r.begin(ctx)
				must(t, err)
				if v.full {
					w := op.windows()
					w.held = readWaveBytes
					defer func() { w.held = 0 }()
				}
				plan := &Plan{r: d.r, columns: []string{"size", "name"}}
				plan.union(d.r.ordinalSpans([]rowRange{{0, d.r.parts[0].rows}}))
				err = plan.planColumns(op, &st)
				op.end(&st)
				text := fmt.Sprintf("%s; %d bytes, partial %v; checked %s", refusalOf(err), plan.bytes, plan.partial, checkedOf(d))
				src.check(t, d, st)
				src.closed(t, d)
				return text, st
			}
			want, wantStats := outcome(false)
			got, gotStats := outcome(true)
			if v.fail != 0 && !v.short { // which bytes a failed read asked for is not compared
				want, got = strings.Split(want, " bytes at")[0], strings.Split(got, " bytes at")[0]
			}
			if got != want {
				t.Errorf("%s, ranged %v: %s\nread one at a time: %s", v.name, ranged, got, want)
			}
			if v.fail == 0 && !v.full && gotStats.SourceReads < wantStats.SourceReads {
				fetched++
			}
			if v.full && gotStats != wantStats {
				t.Errorf("%s, ranged %v: %+v, read one at a time %+v", v.name, ranged, gotStats, wantStats)
			}
		}
	}
	if fetched < 4 {
		t.Errorf("%d variants read indexes together", fetched)
	}
}

// BenchmarkPlanColumnsInterleaved plans a column over many parts, every
// other of which a read has checked: finding each part's fetch must not
// cost the parts left (partFetches.reach).
func BenchmarkPlanColumnsInterleaved(b *testing.B) {
	for _, n := range []int{10_000, 40_000, 160_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := &reader{concurrency: readConcurrency}
			var unchecked []int
			for i := range n {
				p := &part{dataFile: &dataFile{r: r}}
				p.entries = []*part{p}
				if r.parts = append(r.parts, p); i%2 == 0 {
					unchecked = append(unchecked, i)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				for i, p := range r.parts {
					p.ready.Store(i%2 == 1)
				}
				b.StartTimer()
				f := r.fetchUnchecked(ctx, new(ReadStats), unchecked)
				for i := range n {
					if i%2 == 0 {
						r.parts[i].ready.Store(true) // the check, without its reads
						f.next++
						f.launched++
						continue
					}
					must(b, f.reach(i))
				}
				f.close()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/part")
		})
	}
}

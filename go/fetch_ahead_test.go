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
	"slices"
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
// with its context. fault, when set, sees each read and can fail it.
type trackSource struct {
	Source
	ranged bool // files are RangeReaders
	delay  func(name string, off int64, n int) time.Duration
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
		case <-time.After(f.s.delay(f.name, off, len(p))):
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

// These tests hold planning over parts no read has checked, which fetches
// them ahead (partWindow), to what checking them one at a time gives: a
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
		var removed []string
		// Two independent faults, in most datasets.
		unreadable := map[string]int64{} // the offset from which a part's reads fail
		for range rng.Intn(3) {
			i := rng.Intn(n)
			switch rng.Intn(6) {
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
			case 5:
				removed = append(removed, partFile(dir, i))
			}
		}
		for _, name := range removed { // last: the other faults rewrite files
			_ = os.Remove(name)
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
			var limits Limits
			switch rng.Intn(12) {
			case 0:
				limits.FooterBytes = 64
			case 1:
				limits.PageIndexBytes = 8
			case 2:
				limits.IndexMemory = 700
			case 3, 4, 5:
				limits.PageIndexCacheMemory = 4 << 10 // evicts
			}
			outcome := func(concurrency int) (string, error) {
				src := &trackSource{Source: dirOf(t, dir), ranged: trial%2 == 0, fault: func(name string, off int64, n int) error {
					if from, ok := unreadable[name]; ok && off+int64(n) > from {
						return errors.New("unreadable " + name)
					}
					return nil
				}}
				d := openWith(t, ctx, src, OpenOptions{Limits: limits, Read: read}, false)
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

// TestPlanAheadFirstError: the error of a plan is the first in the order
// planning reaches the parts, which is not the manifest's, nor that of the
// reads, nor that of parts it only predicted.
func TestPlanAheadFirstError(t *testing.T) {
	type narrow struct {
		Key  []byte `parquet:"key"`
		Size int32  `parquet:"size"`
	}
	type wide struct {
		Key  []byte `parquet:"key"`
		Size int64  `parquet:"size"`
	}
	type nested struct {
		Key  []byte  `parquet:"key"`
		Size int64   `parquet:"size"`
		Tags []int64 `parquet:"tags,list"`
	}
	row := func(key string) testutil.Part { return testutil.Part{Rows: []wide{{Key: []byte(key)}}} }
	columns := write(t, testutil.Dataset{Parts: []testutil.Part{{Rows: []narrow{{Key: []byte("a")}}}, row("b"), row("c")}})
	refused := write(t, testutil.Dataset{Parts: []testutil.Part{row("a"), row("c"), row("e")}})
	for i := range 2 {
		rewrite(t, refused, i, func(m *format.FileMetaData) { m.KeyValueMetadata = nil })
	}
	tags := write(t, testutil.Dataset{Parts: []testutil.Part{row("a"), {Rows: []nested{{Key: []byte("b")}}}, row("c")}})
	key := func(k string) Selection {
		return Selection{Span: Span{Start: []byte(k), End: []byte(k + "~")}}
	}
	refusedPart := func(code RefusalCode, i int) func(error) bool {
		return func(err error) bool {
			var refusal *RefusalError
			return errors.As(err, &refusal) && refusal.Code == code && refusal.Part == testutil.PartPath(i)
		}
	}
	for _, tc := range []struct {
		name, dir string
		sels      []Selection
		columns   []string
		lost      string // the part whose reads fail, at once
		want      func(error) bool
	}{
		{"columns that differ, forward", columns, []Selection{key("a"), key("b")}, nil, "", refusedPart(CodeInconsistentColumn, 1)},
		{"columns that differ, backward", columns, []Selection{key("b"), key("a")}, nil, "", refusedPart(CodeInconsistentColumn, 0)},
		// The first selection's cursor routes to part 1, past its end.
		{"a part not touched", refused, []Selection{{Span: Span{End: []byte("b9")}, Cursor: &Cursor{Key: []byte("b")}}, key("a"), key("c")}, nil, "",
			refusedPart(CodeStampMismatch, 0)},
		{"a projection, then a failed read", tags, []Selection{{}}, []string{"tags"}, testutil.PartPath(2), func(err error) bool {
			var unsupported *UnsupportedError
			return errors.As(err, &unsupported)
		}},
	} {
		for _, concurrency := range []int{1, 2, readConcurrency} {
			src := &trackSource{Source: dirOf(t, tc.dir), fault: func(name string, _ int64, _ int) error {
				if name == tc.lost {
					return errors.New("lost")
				}
				return nil
			}}
			d := openWith(t, ctx, src, OpenOptions{}, false)
			d.r.concurrency = concurrency
			var st ReadStats
			if _, err := d.Plan(ctx, tc.sels, tc.columns, &st); !tc.want(err) {
				t.Errorf("%s, concurrency %d: %v", tc.name, concurrency, err)
			}
			src.check(t, d, st)
			src.closed(t, d)
		}
	}
}

// TestPlanAheadCancel: a plan ended while a read is in flight, by its
// caller or by Close, returns at once with that error, leaves no goroutine
// (the bubble would not end) and no file it did not keep open, and refuses
// no part: a later plan over the same Dataset succeeds.
func TestPlanAheadCancel(t *testing.T) {
	keys := fixtureKeys(3600)
	sliced := slicedAhead(t)
	whole := write(t, parts(aheadPart, split(keys, aheadParts)...))
	runs := aheadPlans(keys)
	runs["sliced"] = runs["columns"]
	for name, run := range runs {
		dir, opt := whole, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: 1 << 10}}
		if name == "sliced" {
			dir, opt.ManifestPath = sliced.dir, sliced.manifest
		}
		verified(t, dir, OpenOptions{ManifestPath: opt.ManifestPath}) // decoders made outside the bubble
		const read = 10 * time.Millisecond
		start := func(t *testing.T, c context.Context) (*trackSource, *Dataset, chan error) {
			src := &trackSource{Source: dirOf(t, dir), delay: func(string, int64, int) time.Duration { return read }}
			d := openWith(t, ctx, src, opt, false)
			d.r.concurrency = 4
			done := make(chan error, 1)
			go func() {
				_, err := run(c, d, nil)
				done <- err
			}()
			return src, d, done
		}
		rounds := 0
		synctest.Test(t, func(t *testing.T) {
			began := time.Now()
			_, d, done := start(t, ctx)
			must(t, <-done)
			rounds = int(time.Since(began) / read)
			must(t, d.Close())
		})
		if rounds < 2 {
			t.Fatalf("%s: %d rounds of reads", name, rounds)
		}
		for round := range min(rounds, 12) {
			for _, want := range []error{context.Canceled, ErrClosed} {
				synctest.Test(t, func(t *testing.T) {
					c, cancel := context.WithCancel(ctx)
					defer cancel()
					src, d, done := start(t, c)
					time.Sleep(time.Duration(round)*read + read/2)
					ended := time.Now()
					if want == ErrClosed {
						must(t, d.Close())
					} else {
						cancel()
					}
					if err := <-done; !errors.Is(err, want) || !time.Now().Equal(ended) {
						t.Errorf("%s, round %d: %v after %v, want %v at once", name, round, err, time.Since(ended), want)
					}
					if want != ErrClosed {
						_, err := run(ctx, d, nil)
						must(t, err)
					}
					src.closed(t, d)
				})
			}
		}
	}
}

// TestPlanAheadBound: a plan holds at most its window of parts fetched, so
// of their ends' bytes and open files, beside those it checked, and plans
// over the same parts one window between them; a local reader opens one
// part at a time.
func TestPlanAheadBound(t *testing.T) {
	const n, slots, plans, tail = 39, 4, 3, 1 << 10
	dir := write(t, parts(testutil.Part{GroupRows: 50, PageBytes: 200}, split(fixtureKeys(3900), n)...))
	verified(t, dir, OpenOptions{})
	for _, tc := range []struct {
		name  string
		apart int // the parts between two plans' first
		local bool
		want  int64
	}{{"the same parts", 0, false, slots}, {"different parts", n / plans, false, plans * slots}, {"local", 0, true, 1}} {
		synctest.Test(t, func(t *testing.T) {
			// The reads of each plan's first part end last: the windows
			// fill behind it.
			slow := map[string]bool{}
			for i := range plans {
				slow[testutil.PartPath(i*tc.apart)] = true
			}
			src := &trackSource{Source: dirOf(t, dir), delay: func(name string, _ int64, _ int) time.Duration {
				if slow[name] {
					return time.Hour
				}
				return time.Millisecond
			}}
			d := openWith(t, ctx, src, OpenOptions{Read: ReadPolicy{MetadataPrefetchBytes: tail}}, tc.local)
			d.r.concurrency = slots
			sts := make([]ReadStats, plans)
			var wg sync.WaitGroup
			for i := range plans {
				wg.Go(func() {
					rows := d.r.rowSpan(d.r.parts[i*tc.apart].start, d.r.rows)
					if tc.apart > 0 {
						rows = d.r.rowSpan(rows.Start.ordinal, rows.Start.ordinal+int64(tc.apart)*d.r.parts[0].rows)
					}
					if _, err := d.PlanRows(ctx, []RowSpan{rows}, []string{"size"}, &sts[i]); err != nil {
						t.Errorf("%s: %v", tc.name, err)
					}
				})
			}
			time.Sleep(time.Minute)
			if held := src.held.Load(); held != tc.want {
				t.Errorf("%s: %d files open while the first part's checks wait, want %d", tc.name, held, tc.want)
			}
			if b := src.bytes.Load(); b > tc.want*(tail+4+4<<10) { // the end, the head, the rest of the footer
				t.Errorf("%s: %d bytes read ahead for %d parts", tc.name, b, tc.want)
			}
			wg.Wait()
			src.check(t, d, sts...)
			src.closed(t, d)
		})
	}
}

// TestPlanAheadHolds: the parts a plan fetched to place its selections' ends
// are released before it fetches those its columns need, also when other
// requests checked them meanwhile.
func TestPlanAheadHolds(t *testing.T) {
	const slots = 4
	keys := split(fixtureKeys(3600), aheadParts)
	dir := write(t, parts(aheadPart, keys...))
	verified(t, dir, OpenOptions{})
	synctest.Test(t, func(t *testing.T) {
		src := &trackSource{Source: dirOf(t, dir), delay: func(name string, _ int64, _ int) time.Duration {
			if name == testutil.PartPath(0) {
				return time.Second
			}
			return time.Millisecond
		}}
		d := openWith(t, ctx, src, OpenOptions{}, false)
		d.r.concurrency = slots
		var most atomic.Int64
		src.fault = func(string, int64, int) error {
			d.r.fetchMu.Lock()
			defer d.r.fetchMu.Unlock()
			held := int64(0)
			for _, f := range d.r.files {
				if f.fetch != nil {
					held++
				}
			}
			most.Store(max(most.Load(), held))
			return nil
		}
		sels := []Selection{{}}
		for _, ks := range keys[1:slots] {
			sels = append(sels, Selection{Span: Span{Start: []byte(ks[1])}})
		}
		done := make(chan error, 1)
		go func() {
			_, err := d.Plan(ctx, sels, []string{"size"}, nil)
			done <- err
		}()
		time.Sleep(500 * time.Millisecond)
		for i := 1; i < slots; i++ {
			_, err := d.Columns(ctx, i, nil)
			must(t, err)
		}
		must(t, <-done)
		if n := most.Load(); n != slots {
			t.Errorf("%d fetches held at once, want %d", n, slots)
		}
		src.closed(t, d)
	})
}

// TestPlanAheadNoSpeculation: with DisableSpeculation a plan opens no part
// before it comes to it, so none when the first is known to be refused.
func TestPlanAheadNoSpeculation(t *testing.T) {
	keys := fixtureKeys(3600)
	dir := write(t, parts(aheadPart, split(keys, aheadParts)...))
	setHead(t, dir, 0, "XAR1")
	src := &trackSource{Source: dirOf(t, dir)}
	d := openWith(t, ctx, src, OpenOptions{Read: ReadPolicy{DisableSpeculation: true}}, false)
	for range 2 {
		if _, err := d.PlanRows(ctx, []RowSpan{d.r.rowSpan(0, d.r.rows)}, []string{"size"}, nil); RefusalCodeOf(err) != CodeInvalidFooter {
			t.Fatal(err)
		}
		if n := src.opens.Load(); n != 1 {
			t.Fatalf("%d parts opened, want 1", n)
		}
	}
	src.closed(t, d)
}

// TestPlanOffsetIndexFetch: the OffsetIndexes read together are only a
// source of bytes: a plan of one part returns what it returns when each is
// read as it is loaded, the windows having no room, whatever part of them the
// retained end holds, with extents outside the file, overlapping, or
// beyond the limit, with a read of any of them failing or short.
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
	}
	variants := []variant{{name: "sound", tail: 8}, {name: "beyond the limit", tail: 8, limits: Limits{PageIndexBytes: 16}}}
	for k, c := range indexes {
		// An end that holds the indexes after this one, and part of it.
		variants = append(variants, variant{name: fmt.Sprintf("tail from inside index %d", k), tail: info.Size() - c.OffsetIndexOffset - int64(c.OffsetIndexLength)/2})
	}
	k := len(indexes) / 2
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
			edit: func(m *format.FileMetaData) { column(m, k-1).OffsetIndexLength = 2 }})
	fetched := 0
	for _, v := range variants {
		dir := base
		if v.edit != nil {
			dir = write(t, parts(aheadPart, split(keys, 2)...))
			rewrite(t, dir, 0, v.edit)
		}
		for _, ranged := range []bool{false, true} {
			outcome := func(together bool) (string, ReadStats) {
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
				if !together {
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
			if v.fail == 0 && gotStats.SourceReads < wantStats.SourceReads {
				fetched++
			}
		}
	}
	if fetched < 4 {
		t.Errorf("%d variants read indexes together", fetched)
	}
}

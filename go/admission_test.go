// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// BenchmarkAdmitRowsCountOnly admits a fold without columns of one span in
// each of many checked parts: the time a span takes must not grow with the
// parts.
func BenchmarkAdmitRowsCountOnly(b *testing.B) {
	for _, n := range []int{1_000, 4_000, 16_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := &reader{id: 1, rows: 10 * int64(n), concurrency: readConcurrency}
			r.closing, r.closeNow = context.WithCancelCause(ctx)
			spans := make([]RowSpan, n)
			for i := range n {
				p := &part{dataFile: &dataFile{r: r}, start: 10 * int64(i), rows: 10}
				p.ready.Store(true)
				r.parts = append(r.parts, p)
				spans[i] = r.rowSpan(p.start+1, p.start+5)
			}
			d := &Dataset{r: r}
			b.ReportAllocs()
			for b.Loop() {
				a, err := d.admitRows(ctx, spans, rowWork{}, new(ReadStats))
				must(b, err)
				if len(a.selected) != n {
					b.Fatal(len(a.selected))
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/span")
		})
	}
}

// TestAdmitRows: spans admitted together, out of order, overlapping, empty
// and over parts checked or not, get the count that a plan of each alone
// gives, and are admitted when it is exact or the keys are checked.
func TestAdmitRows(t *testing.T) {
	keys := fixtureKeys(300)
	d := open(t, write(t, parts(testutil.Part{GroupRows: 25}, split(keys, 6)...)), OpenOptions{}) // 50 rows each
	for _, i := range []int{1, 2, 4} {
		_, err := d.Columns(ctx, i, nil)
		must(t, err)
	}
	var spans []RowSpan
	for start := int64(0); start <= 300; start += 25 {
		for _, rows := range []int64{0, 10, 60, 120} {
			spans = append(spans, d.r.rowSpan(start, min(start+rows, 300)))
		}
	}
	slices.Reverse(spans)
	exact := 0
	for _, w := range []rowWork{{}, {checkKeys: true}} {
		all, err := d.admitRows(ctx, spans, w, new(ReadStats))
		must(t, err)
		for i, sp := range spans {
			plan, err := d.PlanRows(ctx, []RowSpan{sp}, nil, nil)
			must(t, err)
			n, sure := plan.Count()
			want := FoldUnknown
			if sure || w.checkKeys {
				want = FoldExact
			}
			if all.status[i] != want || all.counts[i] != n {
				t.Errorf("rows [%d, %d), keys %v: status %v of %d rows, want %v of %d", sp.Start.ordinal, sp.End.ordinal, w.checkKeys,
					all.status[i], all.counts[i], want, n)
			}
			if sure && !w.checkKeys {
				exact++
			}
		}
	}
	if exact == 0 || exact == len(spans) {
		t.Errorf("%d of %d spans exact", exact, len(spans))
	}
}

// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkAdmitRows admits a fold of one span in each of many checked
// parts, one of which has a column that cannot be projected: the time a
// span takes must not grow with the parts.
func BenchmarkAdmitRows(b *testing.B) {
	for _, n := range []int{1_000, 4_000, 16_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := &reader{id: 1, rows: 10 * int64(n), concurrency: readConcurrency}
			r.closing, r.closeNow = context.WithCancelCause(ctx)
			r.nested.Store(true)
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

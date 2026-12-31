// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"fmt"
	"slices"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// BenchmarkAdmitRowsCountOnly: ns/span must not grow with the checked parts.
func BenchmarkAdmitRowsCountOnly(b *testing.B) {
	for _, n := range []int{1_000, 4_000, 16_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := &reader{id: 1, rows: 10 * int64(n), concurrency: readConcurrency, closing: b.Context()}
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

// TestAdmitRows: spans admitted together, out of order, are admitted when
// empty, when their parts are all checked, or when the keys are checked.
func TestAdmitRows(t *testing.T) {
	d := open(t, write(t, parts(testutil.Part{}, split(fixtureKeys(200), 4)...)), OpenOptions{}) // 50 rows each
	for _, i := range []int{0, 1, 3} {
		_, err := d.Columns(ctx, i, nil)
		must(t, err)
	}
	spans := []RowSpan{
		d.r.rowSpan(110, 120), // unchecked
		d.r.rowSpan(40, 90),   // checked
		d.r.rowSpan(120, 120), // empty, in an unchecked part
		d.r.rowSpan(60, 120),  // from a checked part into an unchecked one
		d.r.rowSpan(90, 160),  // between checked parts, around an unchecked one
	}
	counts := []int64{10, 50, 0, 60, 70}
	for _, c := range []struct {
		checkKeys bool
		status    []FoldStatus
		selected  []int
	}{
		{false, []FoldStatus{FoldUnknown, FoldExact, FoldExact, FoldUnknown, FoldUnknown}, []int{1}},
		{true, []FoldStatus{FoldExact, FoldExact, FoldExact, FoldExact, FoldExact}, []int{1, 3, 4, 0}},
	} {
		a, err := d.admitRows(ctx, spans, rowWork{checkKeys: c.checkKeys}, new(ReadStats))
		must(t, err)
		if !slices.Equal(a.status, c.status) || !slices.Equal(a.selected, c.selected) || !slices.Equal(a.counts, counts) {
			t.Errorf("keys %v: status %v, selected %v, counts %v, want %v, %v, %v", c.checkKeys, a.status, a.selected, a.counts, c.status, c.selected, counts)
		}
	}
}

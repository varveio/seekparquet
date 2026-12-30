// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet_test

import (
	"context"
	"fmt"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// TestReadBudgetsManyParts: the budgets of a request over a prefix that spans many parts no read has
// checked: planning it with columns, and placing it and folding a column
// with its keys checked; and, once a plan has checked the parts, folding
// the values alone. The same rows are written in 8 and in 16 parts,
// so that a round spent per part shows as a difference in rounds: the
// parts are opened together (reader.fetchUnchecked), so rounds stay the
// same while requests follow the parts.
//
// The parts' ends are read in 32 KiB windows, which hold their page
// indexes but not their data; in the tail8 rows the window is the trailer
// alone, so that the footer, and then the page indexes, take reads of
// their own: a part's OffsetIndexes together (Plan.fetchOffsetIndexes), but
// one part's after another's, so rounds follow the parts there.
func TestReadBudgetsManyParts(t *testing.T) {
	seekparquet.NoTestReadAhead(t)
	fold := func(d *seekparquet.Dataset, checkKeys bool) string {
		ctx := context.Background()
		listed, err := d.Plan(ctx, []seekparquet.Selection{{Span: seekparquet.PrefixSpan([]byte("acct-"))}}, nil, nil)
		if err != nil {
			return errResult(err)
		}
		sum := seekparquet.Fold[int64]{
			Columns: []string{"size"},
			Add: func(acc *int64, rows *seekparquet.ValueBatch) error {
				for i := range rows.Len() {
					*acc += rows.Column(0).Int64(i)
				}
				return nil
			},
			Merge: func(into, from *int64) { *into += *from },
		}
		out, err := seekparquet.FoldRows(ctx, d, listed.InputRowSpans(), sum, seekparquet.FoldOptions{CheckKeys: checkKeys}, nil)
		if err != nil {
			return errResult(err)
		}
		return withErr(fmt.Sprintf("status %d sum %d", out[0].Status, out[0].Value), nil)
	}
	plan := func(d *seekparquet.Dataset) string {
		return withErr(planText(d.Plan(context.Background(), []seekparquet.Selection{{Span: seekparquet.PrefixSpan([]byte("acct-"))}}, []string{"size", "last_modified"}, nil)))
	}
	scenarios := []ioScenario{
		{"plan", func(e *ioEnv) {
			d := e.open()
			e.step("plan/cold", func() string { return plan(d) })
			e.step("fold/warm", func() string { return fold(d, false) })
		}},
		{"fold-keys", func(e *ioEnv) {
			d := e.open()
			e.step("fold-keys/cold", func() string { return fold(d, true) })
		}},
	}
	store := func(base ioStore, name string, window int64) ioStore {
		base.name = name
		base.opt.Read.MetadataPrefetchBytes = window
		return base
	}
	stores := []ioStore{store(plainStore, "plain", 32<<10), store(capableStore, "capable", 32<<10), store(capableStore, "tail8", 8)}
	for _, tc := range []struct {
		parts  int
		tables map[string][]ioBudget
	}{
		{8, map[string][]ioBudget{
			"plain": {
				{"plan/cold", ioMetrics{24, 4, 262176, 0, 14}, none, current},
				{"fold/warm", ioMetrics{16, 1, 243042, 0, 16}, none, current},
				{"fold-keys/cold", ioMetrics{40, 5, 1019400, 0, 16}, none, current},
			},
			"capable": {
				{"plan/cold", ioMetrics{16, 4, 262176, 0, 7}, none, current},
				{"fold/warm", ioMetrics{16, 1, 243042, 0, 16}, none, current},
				{"fold-keys/cold", ioMetrics{32, 5, 1019400, 0, 16}, none, current},
			},
			"tail8": {
				{"plan/cold", ioMetrics{40, 14, 14466, 0, 7}, none, current},
				{"fold/warm", ioMetrics{16, 1, 243042, 0, 16}, none, current},
				{"fold-keys/cold", ioMetrics{88, 31, 779242, 0, 16}, none, current},
			},
		}},
		{16, map[string][]ioBudget{
			"plain": {
				{"plan/cold", ioMetrics{48, 4, 524352, 0, 30}, none, current},
				{"fold/warm", ioMetrics{32, 1, 242938, 0, 32}, none, current},
				{"fold-keys/cold", ioMetrics{80, 5, 1281590, 0, 32}, none, current},
			},
			"capable": {
				{"plan/cold", ioMetrics{32, 4, 524352, 0, 15}, none, current},
				{"fold/warm", ioMetrics{32, 1, 242938, 0, 32}, none, current},
				{"fold-keys/cold", ioMetrics{64, 5, 1281590, 0, 32}, none, current},
			},
			"tail8": {
				{"plan/cold", ioMetrics{80, 22, 27083, 0, 15}, none, current},
				{"fold/warm", ioMetrics{32, 1, 242938, 0, 32}, none, current},
				{"fold-keys/cold", ioMetrics{176, 55, 792053, 0, 32}, none, current},
			},
		}},
	} {
		t.Run(fmt.Sprintf("%d-parts", tc.parts), func(t *testing.T) {
			fx := ioFixtureOf(t, ioFixtureSpec{rows: 80_000, parts: tc.parts, groups: 2, perFolder: 100})
			reports := runIOScenarios(t, fx, scenarios, stores)
			for _, s := range stores {
				checkBudgets(t, s.name, tc.tables[s.name], reports[s.name])
			}
		})
	}
}

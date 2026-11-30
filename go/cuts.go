// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"slices"
)

// checkCuts applies PART-8 to a checked sliced part where the page of its
// first or last row does not decide it: the row before its first row, when
// the file has one, must have a key below the part's minimum key, and the
// row after its last row a key above its maximum key, so that the part
// does not divide a group of equal keys. A row in the key page of the
// part's first or last row is checked when that page is decoded
// (keyPages.checkPartBounds). A row in another page is decided by that
// page's ColumnIndex bound when it is strict (RG-5), and otherwise by
// decoding the page.
func (r *reader) checkCuts(ctx context.Context, p *part, st *ReadStats) error {
	if !p.sliced || len(p.groups) == 0 {
		return nil
	}
	f := p.dataFile
	rowGroups := f.footer.Metadata().RowGroups

	if g := p.groups[0]; p.firstRow > 0 && p.minKey != nil {
		physical, row := g.physical, g.lo-1
		if g.lo == 0 { // the last row of the row group before
			physical = f.physicals[slices.Index(f.physicals, g.physical)-1]
			row = rowGroups[physical].NumRows - 1
		}
		index, err := f.keyIndex(ctx, physical, st)
		if err != nil {
			return err
		}
		page := index.pageAt(row)
		if (g.lo == 0 || page != index.pageAt(g.lo)) && bytes.Compare(index.pages[page].hi, p.minKey) >= 0 {
			key, err := f.keyAt(ctx, physical, index, page, row, st)
			if err != nil {
				return err
			}
			if bytes.Compare(key, p.minKey) >= 0 {
				return refusePart(CodeBoundsMismatch, p.name, physical, "the row before the part's first row has its minimum key")
			}
		}
	}

	if g := p.groups[len(p.groups)-1]; p.firstRow+p.rows < f.footer.NumRows() && p.maxKey != nil {
		physical, row := g.physical, g.hi
		if g.hi == rowGroups[physical].NumRows { // the first row of the row group after
			physical, row = f.physicals[slices.Index(f.physicals, g.physical)+1], 0
		}
		index, err := f.keyIndex(ctx, physical, st)
		if err != nil {
			return err
		}
		page := index.pageAt(row)
		if (row == 0 || page != index.pageAt(g.hi-1)) && bytes.Compare(index.pages[page].lo, p.maxKey) <= 0 {
			key, err := f.keyAt(ctx, physical, index, page, row, st)
			if err != nil {
				return err
			}
			if bytes.Compare(key, p.maxKey) <= 0 {
				return refusePart(CodeBoundsMismatch, p.name, physical, "the row after the part's last row has its maximum key")
			}
		}
	}
	return nil
}

// keyAt decodes key page i of a physical row group, which holds row, and
// returns the row's key, owned by the caller. Only the page's header and
// encoding are checked: its keys are not rows of any part being read.
func (p *dataFile) keyAt(ctx context.Context, physical int, index *groupIndex, i int, row int64, st *ReadStats) ([]byte, error) {
	c, err := p.openChunk(ctx, physical, p.key, st, &st.KeyPagesDecoded)
	if err != nil {
		return nil, err
	}
	page, err := c.indexedKeys(i, index.pages[i].pageLoc)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(page.key(int(row - index.pages[i].first))), nil
}

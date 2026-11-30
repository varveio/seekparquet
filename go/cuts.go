// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"sort"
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
			physical = f.physicals[sort.SearchInts(f.physicals, g.physical)-1]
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
			physical, row = f.physicals[sort.SearchInts(f.physicals, g.physical)+1], 0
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
// returns the row's key, owned by the caller. The page is checked as every
// key page a read decodes is (chunk.checkKeyPage, CHECK-2), and so are the
// ends of the sliced parts that fall on it (checkPageEnds), though its
// keys need not be rows of the part being verified.
func (p *dataFile) keyAt(ctx context.Context, physical int, index *groupIndex, i int, row int64, st *ReadStats) ([]byte, error) {
	c, err := p.openChunk(ctx, physical, p.key, st, &st.KeyPagesDecoded)
	if err != nil {
		return nil, err
	}
	meta := &index.pages[i]
	page, err := c.indexedKeys(i, meta.pageLoc)
	if err != nil {
		return nil, err
	}
	st.KeysDecoded += int64(page.len())
	if err := c.checkKeyPage(i, meta, page); err != nil {
		return nil, err
	}
	if err := p.checkPageEnds(physical, i, meta.first, page.len(), page.key); err != nil {
		return nil, err
	}
	return bytes.Clone(page.key(int(row - meta.first))), nil
}

// checkEnds checks whichever ends of a sliced part fall on a decoded key
// page, key page i of a physical row group of its file, holding the n keys
// of the file's rows from first on: the key of the part's first row
// equals its minimum key and the key of the row before it is below it; the
// key of its last row equals its maximum key and the key of the row after
// it is above it (PART-8). A row that is not on the page is not checked.
// It is the one statement of a sliced part's bounds at its ends, applied
// to every decoded key page through checkPageEnds.
func (p *part) checkEnds(physical, i int, first int64, n int, key func(int) []byte) error {
	bad := func(what string) error {
		return refusePart(CodeBoundsMismatch, p.name, physical, "key page %d: %s", i, what)
	}
	if at := p.firstRow - first; p.minKey != nil && at >= 0 && at <= int64(n) {
		if at < int64(n) && !bytes.Equal(key(int(at)), p.minKey) {
			return bad("a part's first key differs from its minimum key")
		}
		if at > 0 && bytes.Compare(key(int(at)-1), p.minKey) >= 0 {
			return bad("the row before a part's first row has its minimum key")
		}
	}
	if end := p.firstRow + p.rows - first; p.maxKey != nil && end >= 0 && end <= int64(n) {
		if end > 0 && !bytes.Equal(key(int(end)-1), p.maxKey) {
			return bad("a part's last key differs from its maximum key")
		}
		if end < int64(n) && bytes.Compare(key(int(end)), p.maxKey) <= 0 {
			return bad("the row after a part's last row has its maximum key")
		}
	}
	return nil
}

// checkPageEnds checks the ends of every part of a file of sliced parts,
// one or many, that fall on a decoded key page (part.checkEnds): key page i
// of the pages of a physical row group, holding n keys from the row
// group's row first on. A read decodes the page for one part, and the page
// shows the ends of the others on it as well. The parts of a file are in
// the order of their rows (PART-7), so those on the page are found without
// passing the others.
//
// Nothing is kept of a page checked: every decode of the page checks the
// parts on it again. Those are at most the page's keys and two more, so
// the check costs no more than the page's own (chunk.checkKeyPage), and a
// dataset retains nothing for it, whatever pages its reads decode.
func (p *dataFile) checkPageEnds(physical, i int, first int64, n int, key func(int) []byte) error {
	// The page's rows in the file, and the parts that touch them: from the
	// first that ends at or after the page's first row.
	first += p.groupStart(physical)
	entries := p.entries
	j := sort.Search(len(entries), func(j int) bool { return entries[j].firstRow+entries[j].rows >= first })
	for ; j < len(entries) && entries[j].firstRow <= first+int64(n); j++ {
		if err := entries[j].checkEnds(physical, i, first, n, key); err != nil {
			return err
		}
	}
	return nil
}

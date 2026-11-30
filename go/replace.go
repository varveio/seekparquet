// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sort"
	"unicode/utf8"

	"github.com/varveio/seekparquet/go/internal/manifest"
)

// ReplaceRanges returns the manifest of d with the rows of each key span
// replaced by the rows of the part file at part whose keys lie in that span.
// It writes nothing: the caller marshals the result with MarshalManifest
// and stores it.
//
// spans must be non-empty, each selecting some keys, in ascending key order
// and not overlapping; otherwise the request is ErrInvalidRequest. Spans
// select whole groups of equal keys, so no cut divides a group (PART-8).
//
// part is a path relative to the dataset root, valid UTF-8 and valid as a
// part path (PART-1), not named by any entry of d's manifest, and opened
// through the Source d was opened from; otherwise ErrInvalidRequest. It
// must be a valid part file stamped with d's schema id and key declaration
// and a format version d's manifest can hold, or it is refused with a
// *RefusalError as a read would refuse it. When it contributes rows, each
// of its top-level columns that a file the result keeps from d also has
// must agree with that file's in physical type, repetition and nesting
// (COL-5), or the request is refused with inconsistent_column; this checks
// the footer of every file the result keeps, as a read first touching it
// would. Every row of part must lie in some span, or the request is
// ErrInvalidRequest. An empty part leaves every span empty.
//
// For each span, d's rows in the span are dropped and part's rows in the
// span take their place; a span with no rows in part is emptied. The result
// carries d's Key, SchemaID and Extensions unchanged and lists, in key
// order: d's entries outside every span, unchanged; d's entries cut at a
// span's edge, as sliced entries of the rows that remain, with their exact
// first and last keys and the entry's file size, digest and extensions; and
// sliced entries of part's rows in each span, with the file's size and row
// count and no digest. Entries wholly inside a span are left out. Entries of
// one file whose row ranges end up next to each other are joined when their
// extensions are equal, and an entry that selects its whole file with no
// other entry naming that file is written unsliced. The result's Version is
// draft revision 2 when an entry is sliced or part is stamped revision 2,
// and d's otherwise.
//
// It finds each cut's row by reading the key pages at the cut, in d and in
// part, and part's footer; it reads no value page. st, when not nil, is
// reset on entry and receives the sum of those reads, including on error.
// Close waits for ReplaceRanges to return, and ends its reads, the opening
// of part included, as it ends any read's.
func (d *Dataset) ReplaceRanges(ctx context.Context, spans []Span, part string, st *ReadStats) (_ Manifest, err error) {
	st, spare := takeStats(st)
	defer dropStats(spare)

	if err := checkReplaceSpans(spans); err != nil {
		return Manifest{}, err
	}
	if err := d.checkReplacePart(part); err != nil {
		return Manifest{}, err
	}
	rctx, err := d.r.begin(ctx)
	if err != nil {
		return Manifest{}, err
	}
	defer rctx.done(ctx, &err, st)
	return d.replaceRanges(rctx, spans, part, st)
}

// replaceRanges is ReplaceRanges within its operation, ctx.
func (d *Dataset) replaceRanges(ctx context.Context, spans []Span, part string, st *ReadStats) (Manifest, error) {
	dropped, err := spanRows(ctx, d, spans, st)
	if err != nil {
		return Manifest{}, err
	}
	var patch *replacement
	if part != "" {
		if patch, err = d.openReplacement(ctx, part, spans, st); err != nil {
			return Manifest{}, err
		}
		defer patch.close()
	}

	pieces, err := d.replacedPieces(dropped, patch)
	if err != nil {
		return Manifest{}, err
	}
	if err := d.checkReplacementColumns(ctx, pieces, patch, st); err != nil {
		return Manifest{}, err
	}
	if err := d.boundPieces(ctx, pieces, patch, st); err != nil {
		return Manifest{}, err
	}
	return d.replacedManifest(pieces, patch), nil
}

// replacement is the part file of a ReplaceRanges request, opened as a
// dataset of its own: its rows in each span, its row count, its stamps and
// the signature of each top-level column by name (COL-5).
type replacement struct {
	path    string
	ds      *Dataset
	size    int64
	rows    int64
	footer  Footer
	columns map[string]string
	// selected are its rows in each span, in span order.
	selected []rowRange
}

func (p *replacement) close() { _ = p.ds.Close() }

// rowPiece is a range of rows that becomes a manifest entry: the rows [lo, hi)
// of d when entry is d's entry holding them, or of the replacement part
// when entry is -1, with the keys of its first and last rows.
type rowPiece struct {
	entry          int
	lo, hi         int64
	minKey, maxKey []byte
}

// checkReplaceSpans requires spans to be non-empty, each to select some
// keys, and each to end at or before the next one's first key.
func checkReplaceSpans(spans []Span) error {
	if len(spans) == 0 {
		return invalidRequest("no spans to replace")
	}
	for i := range spans {
		low, high := keyInterval(&spans[i])
		if high != nil && bytes.Compare(low, high) >= 0 {
			return invalidRequest("span %d selects no keys", i)
		}
		if i == 0 {
			continue
		}
		_, previous := keyInterval(&spans[i-1])
		if previous == nil || bytes.Compare(previous, low) > 0 {
			return invalidRequest("span %d does not begin after span %d ends", i, i-1)
		}
	}
	return nil
}

// keyInterval returns the span's keys as the interval [low, high): its
// smallest possible key and its exclusive upper bound, nil for none. Every
// key is non-empty, so the smallest key above a bound b is b+0x00.
func keyInterval(sp *Span) (low, high []byte) {
	start, exclusive, end := sp.bounds()
	switch {
	case exclusive:
		low = append(bytes.Clone(start), 0)
	case len(start) == 0:
		low = []byte{0}
	default:
		low = start
	}
	return low, end
}

// checkReplacePart requires part to be empty or a valid part path that no
// entry of d names.
func (d *Dataset) checkReplacePart(part string) error {
	if part == "" {
		return nil
	}
	if !utf8.ValidString(part) {
		return invalidRequest("part path %q is not valid UTF-8", part)
	}
	if err := manifest.CheckPath(part); err != nil {
		return invalidRequest("part path %q: %v", part, err)
	}
	for _, p := range d.meta.Parts {
		if p.Path == part {
			return invalidRequest("part %s is already in the manifest", part)
		}
	}
	return nil
}

// spanRows plans spans on ds and returns the rows of each, in span order,
// adding the reads to st.
func spanRows(ctx context.Context, ds *Dataset, spans []Span, st *ReadStats) ([]rowRange, error) {
	selections := make([]Selection, len(spans))
	for i, sp := range spans {
		selections[i] = Selection{Span: sp}
	}
	var planned ReadStats
	plan, err := ds.Plan(ctx, selections, nil, &planned)
	st.Add(planned)
	if err != nil {
		return nil, err
	}
	out := make([]rowRange, len(spans))
	for i, rs := range plan.InputRowSpans() {
		start, _ := rs.Start.Ordinal()
		end, _ := rs.End.Ordinal()
		out[i] = rowRange{start, end}
	}
	return out, nil
}

// openReplacement opens part through d's Source as a one-part dataset,
// checks its stamps against d, and plans spans on it, requiring every row
// of it to lie in some span.
func (d *Dataset) openReplacement(ctx context.Context, part string, spans []Span, st *ReadStats) (_ *replacement, err error) {
	f, err := d.src.Open(ctx, part)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, ErrObjectChanged) {
			return nil, sourceError(part, err)
		}
		return nil, err
	}
	st.PartsOpened++
	footer, _, err := readFooter(ctx, part, f, f.Size(), &d.r.limits, st, 0, 1, false)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	stamps, err := readStamps(footer)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	r, err := openParts(ctx, []partInput{{name: part, file: f, size: f.Size(), footer: footer}}, d.meta.Key, OpenOptions{Limits: d.r.limits, Read: d.r.policy})
	if err != nil {
		return nil, err // openParts closed f
	}
	p := &replacement{path: part, ds: &Dataset{r: r}, size: f.Size(), rows: r.rows, footer: stamps, columns: map[string]string{}}
	top, _ := topLevel(footer.Metadata().Schema)
	for name, e := range top {
		p.columns[name] = e.signature
	}
	defer func() {
		if err != nil {
			p.close()
		}
	}()

	if err := d.checkReplacementStamps(p); err != nil {
		return nil, err
	}
	if p.selected, err = spanRows(ctx, p.ds, spans, st); err != nil {
		return nil, err
	}
	var selected int64
	for _, rr := range p.selected {
		selected += rr.end - rr.start
	}
	if selected != p.rows {
		return nil, invalidRequest("part %s has %d of its %d rows outside every span", part, p.rows-selected, p.rows)
	}
	return p, nil
}

// checkReplacementStamps requires the part's stamps to agree with d's
// manifest: its schema id and key declaration, and a draft revision of d's
// format version, which draft revision 2 holds whatever d's revision.
func (d *Dataset) checkReplacementStamps(p *replacement) error {
	got, want := p.footer, d.meta
	switch {
	case got.SchemaID != want.SchemaID:
		return refusePart(CodeStampMismatch, p.path, -1, "%s is %q, the manifest's %q", StampSchemaID, got.SchemaID, want.SchemaID)
	case got.Key != want.Key:
		return refusePart(CodeStampMismatch, p.path, -1, "the key is %+v, the manifest's %+v", got.Key, want.Key)
	case got.Version.FormatVersion != want.Version.FormatVersion:
		return refusePart(CodeStampMismatch, p.path, -1, "%s is %d, the manifest's %d", StampFormatVersion, got.Version.FormatVersion, want.Version.FormatVersion)
	}
	return nil
}

// checkReplacementColumns requires, when the part contributes rows, each
// top-level column of every file of d that pieces keep to agree with the
// part's column of that name, if it has one (COL-5). Each such file is
// checked as a read first touching it would check it.
func (d *Dataset) checkReplacementColumns(ctx context.Context, pieces []rowPiece, patch *replacement, st *ReadStats) error {
	if !slices.ContainsFunc(pieces, func(pc rowPiece) bool { return pc.entry < 0 }) {
		return nil
	}
	checked := map[string]bool{}
	for _, pc := range pieces {
		if pc.entry < 0 || checked[d.meta.Parts[pc.entry].Path] {
			continue
		}
		p, err := d.r.part(ctx, pc.entry, st)
		if err != nil {
			return err
		}
		checked[p.name] = true

		top, _ := topLevel(p.footer.Metadata().Schema)
		for _, f := range p.footer.Schema().Fields() {
			want, ok := patch.columns[f.Name()]
			if ok && want != top[f.Name()].signature {
				return refusePart(CodeInconsistentColumn, patch.path, -1,
					"column %s differs in physical type, repetition or nesting from part %s", f.Name(), p.name)
			}
		}
	}
	return nil
}

// replacedPieces returns the pieces of the result in key order: d's rows
// before the first dropped range, the part's rows in the first span, d's
// rows between the first and second dropped ranges, and so on, d's rows
// split at its entries' edges. Empty pieces are left out.
func (d *Dataset) replacedPieces(dropped []rowRange, patch *replacement) ([]rowPiece, error) {
	var pieces []rowPiece
	at := int64(0)
	for i, rr := range dropped {
		if rr.start < at || rr.end < rr.start {
			return nil, fmt.Errorf("seekparquet: span %d resolves to rows %d to %d, before row %d", i, rr.start, rr.end, at)
		}
		pieces = d.appendRetained(pieces, at, rr.start)
		if patch != nil && patch.selected[i].end > patch.selected[i].start {
			pieces = append(pieces, rowPiece{entry: -1, lo: patch.selected[i].start, hi: patch.selected[i].end})
		}
		at = rr.end
	}
	return d.appendRetained(pieces, at, d.r.rows), nil
}

// appendRetained appends the pieces of d's rows [lo, hi), one per entry
// holding some of them.
func (d *Dataset) appendRetained(pieces []rowPiece, lo, hi int64) []rowPiece {
	if lo >= hi {
		return pieces
	}
	starts := d.entryStarts()
	j := sort.Search(len(d.meta.Parts), func(j int) bool { return starts[j]+d.meta.Parts[j].Rows > lo })
	for ; j < len(d.meta.Parts) && starts[j] < hi; j++ {
		end := starts[j] + d.meta.Parts[j].Rows
		pieces = append(pieces, rowPiece{entry: j, lo: max(lo, starts[j]), hi: min(hi, end)})
	}
	return pieces
}

// entryStarts returns the dataset ordinal of each entry's first row.
func (d *Dataset) entryStarts() []int64 {
	starts := make([]int64, len(d.meta.Parts))
	var at int64
	for j, p := range d.meta.Parts {
		starts[j] = at
		at += p.Rows
	}
	return starts
}

// boundPieces sets each piece's first and last keys: an entry's own bounds
// where the piece begins or ends with it, and otherwise the keys read at
// the cut, in one keys-only scan of d and one of the part. At every cut it
// also reads the row on the other side, and requires the two keys to
// differ, so that no cut divides a group of equal keys (PART-8).
func (d *Dataset) boundPieces(ctx context.Context, pieces []rowPiece, patch *replacement, st *ReadStats) error {
	starts := d.entryStarts()
	var cutsD, cutsPart, endsPart []int64
	for _, pc := range pieces {
		if pc.entry < 0 {
			cutsPart = appendCut(cutsPart, pc.lo, 0, patch.rows)
			cutsPart = appendCut(cutsPart, pc.hi, 0, patch.rows)
			endsPart = append(endsPart, pc.lo, pc.hi-1)
			continue
		}
		lo, hi := starts[pc.entry], starts[pc.entry]+d.meta.Parts[pc.entry].Rows
		cutsD = appendCut(cutsD, pc.lo, lo, hi)
		cutsD = appendCut(cutsD, pc.hi, lo, hi)
	}

	keysD, err := keysAt(ctx, d, aroundCuts(cutsD), st)
	if err != nil {
		return err
	}
	if err := checkCuts(keysD, cutsD, "the dataset"); err != nil {
		return err
	}
	var keysPart map[int64][]byte
	if patch != nil {
		if keysPart, err = keysAt(ctx, patch.ds, append(aroundCuts(cutsPart), endsPart...), st); err != nil {
			return err
		}
		if err := checkCuts(keysPart, cutsPart, "part "+patch.path); err != nil {
			return err
		}
	}

	for i := range pieces {
		pc := &pieces[i]
		if pc.entry < 0 {
			pc.minKey, pc.maxKey = keysPart[pc.lo], keysPart[pc.hi-1]
			continue
		}
		entry := d.meta.Parts[pc.entry]
		pc.minKey, pc.maxKey = entry.MinKey, entry.MaxKey
		if pc.lo != starts[pc.entry] {
			pc.minKey = keysD[pc.lo]
		}
		if pc.hi != starts[pc.entry]+entry.Rows {
			pc.maxKey = keysD[pc.hi-1]
		}
	}
	return nil
}

// appendCut appends c, a cut before row c of rows [lo, hi), when it falls
// strictly inside them.
func appendCut(cuts []int64, c, lo, hi int64) []int64 {
	if c <= lo || c >= hi {
		return cuts
	}
	return append(cuts, c)
}

// aroundCuts returns the rows on both sides of each cut.
func aroundCuts(cuts []int64) []int64 {
	rows := make([]int64, 0, 2*len(cuts))
	for _, c := range cuts {
		rows = append(rows, c-1, c)
	}
	return rows
}

// checkCuts requires the rows on both sides of each cut to have distinct
// keys: the cut begins a group of equal keys.
func checkCuts(keys map[int64][]byte, cuts []int64, where string) error {
	for _, c := range cuts {
		if bytes.Equal(keys[c-1], keys[c]) {
			return fmt.Errorf("seekparquet: the cut before row %d of %s divides a group of equal keys", c, where)
		}
	}
	return nil
}

// keysAt returns the keys of the rows of ds at ordinals, which may repeat,
// with one keys-only scan of exactly those rows, adding its reads to st.
func keysAt(ctx context.Context, ds *Dataset, ordinals []int64, st *ReadStats) (map[int64][]byte, error) {
	ordinals = slices.Compact(slices.Sorted(slices.Values(ordinals)))
	if len(ordinals) == 0 {
		return nil, nil
	}
	spans := make([]RowSpan, len(ordinals))
	for i, o := range ordinals {
		spans[i] = ds.r.rowSpan(o, o+1)
	}
	var planned, scanned ReadStats
	plan, err := ds.PlanRows(ctx, spans, nil, &planned)
	st.Add(planned)
	if err != nil {
		return nil, err
	}

	keys := make(map[int64][]byte, len(ordinals))
	err = plan.Scan(ctx, &scanned, func(b *Batch) error {
		for i := range b.Len() {
			if len(keys) == len(ordinals) {
				return fmt.Errorf("seekparquet: a scan of %d rows returned more", len(ordinals))
			}
			keys[ordinals[len(keys)]] = bytes.Clone(b.Key(i))
		}
		return nil
	})
	st.Add(scanned)
	if err != nil {
		return nil, err
	}
	if len(keys) != len(ordinals) {
		return nil, fmt.Errorf("seekparquet: a scan of %d rows returned %d", len(ordinals), len(keys))
	}
	return keys, nil
}

// replacedManifest returns the manifest of pieces: one entry per piece,
// pieces of one file whose rows meet joined, a lone entry of a whole file
// unsliced.
func (d *Dataset) replacedManifest(pieces []rowPiece, patch *replacement) Manifest {
	starts := d.entryStarts()
	var parts []PartInfo
	for _, pc := range pieces {
		next := d.pieceEntry(pc, starts, patch)
		if n := len(parts); n > 0 && joins(parts[n-1], next) {
			parts[n-1].Rows += next.Rows
			parts[n-1].MaxKey = next.MaxKey
			continue
		}
		parts = append(parts, next)
	}
	unsliceWholeFiles(parts)

	out := Manifest{Key: d.meta.Key, Version: d.meta.Version, SchemaID: d.meta.SchemaID, Parts: parts, Extensions: bytes.Clone(d.meta.Extensions)}
	sliced := slices.ContainsFunc(parts, func(p PartInfo) bool { return p.FileRows != 0 })
	if sliced || patch != nil && patch.footer.Version.DraftRevision > out.Version.DraftRevision {
		out.Version = Version{FormatVersion: 0, DraftRevision: 2}
	}
	return out
}

// pieceEntry returns the sliced entry of one piece.
func (d *Dataset) pieceEntry(pc rowPiece, starts []int64, patch *replacement) PartInfo {
	if pc.entry < 0 {
		return PartInfo{Path: patch.path, Rows: pc.hi - pc.lo, Bytes: patch.size, FirstRow: pc.lo, FileRows: patch.rows,
			MinKey: bytes.Clone(pc.minKey), MaxKey: bytes.Clone(pc.maxKey)}
	}
	entry := d.meta.Parts[pc.entry]
	fileRows := entry.FileRows
	if fileRows == 0 {
		fileRows = entry.Rows
	}
	return PartInfo{Path: entry.Path, Rows: pc.hi - pc.lo, Bytes: entry.Bytes, FirstRow: entry.FirstRow + pc.lo - starts[pc.entry], FileRows: fileRows,
		MinKey: bytes.Clone(pc.minKey), MaxKey: bytes.Clone(pc.maxKey), SHA256: entry.SHA256, Extensions: bytes.Clone(entry.Extensions)}
}

// joins reports whether next continues prev's rows in the same file, with
// the same extensions, so that one entry can hold both.
func joins(prev, next PartInfo) bool {
	return prev.Path == next.Path && prev.FirstRow+prev.Rows == next.FirstRow && bytes.Equal(prev.Extensions, next.Extensions)
}

// unsliceWholeFiles writes unsliced each entry that selects its whole
// file: no other entry can name that file without overlapping it (PART-7).
func unsliceWholeFiles(parts []PartInfo) {
	for i := range parts {
		p := &parts[i]
		if p.FirstRow == 0 && p.Rows == p.FileRows {
			p.FirstRow, p.FileRows = 0, 0
		}
	}
}

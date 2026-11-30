// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/varveio/seekparquet/go/internal/manifest"
)

// Replacement names the part file whose rows take the place of the
// replaced spans. The zero Replacement leaves every span empty.
type Replacement struct {
	// Path is the file's slash-separated path under the dataset root.
	Path string
	// SHA256 is optional: the file's digest, 64 lowercase hexadecimal
	// digits, carried onto every entry that names the file. It is not
	// checked against the file's bytes (PART-5).
	SHA256 string
}

// ReplaceSpans returns the manifest of d with the rows of each key span
// replaced by the rows of rep's file whose keys lie in that span. It writes
// nothing: the caller marshals the result with MarshalManifest and stores
// it.
//
// spans must be non-empty, each selecting some keys, in ascending key order
// and not overlapping; otherwise the request is ErrInvalidRequest. Spans
// select whole groups of equal keys, so no cut divides a group (PART-8):
// equal keys read on both sides of a cut mean the file holding it breaks
// the key order, and it is refused with bounds_mismatch.
//
// rep.Path is a path relative to the dataset root, valid UTF-8 and valid as
// a part path (PART-1), and opened through the Source d was opened from;
// rep.SHA256 is empty or 64 lowercase hexadecimal digits, and empty when
// rep.Path is; otherwise the request is ErrInvalidRequest. rep.Path may
// name a file d's manifest already names, as a content-addressed name
// does when the same rows replace the same span again, when every entry
// naming it lies wholly inside the spans together, so that the result's
// entries of the file are the new ones only (PART-7), and the file's size
// and row count, and its digest when both rep and those entries give one,
// agree with those entries; otherwise the request is ErrInvalidRequest.
// Only those declared facts are compared: that the bytes under the path
// are the bytes the manifest listed is the caller's and the storage's
// guarantee (COMMIT-2), and without digests a changed file of the same
// size and row count is not detected. The
// file must be a valid part file stamped with d's schema id and key
// declaration and a format version d's manifest can hold, or it is refused
// with a *RefusalError as a read would refuse it. When it contributes
// rows, each of its top-level columns must agree in physical type,
// repetition and nesting (COL-5) with the column of that name in one file
// the result keeps from d, or the request is refused with
// inconsistent_column. That file is the first kept file d has already
// checked, such as the file at a cut, or else the first kept file, which
// is then checked as a read first touching it would. The other kept files
// are not compared: the files of a valid dataset agree with each other,
// so the one file stands for them in the columns it has. A column that
// only other kept files have is compared by the first read that touches
// such a file and the new one, which refuses the later of the two, as a
// read of any dataset whose files disagree does. The call's reads thus do
// not grow with the number of files d names. Every row of the file must
// lie in some span, or the request is ErrInvalidRequest. An empty file
// leaves every span empty. A result of more rows in all than a reader
// opens is refused with an error wrapping ErrLimitExceeded
// (LimitDatasetRows).
//
// For each span, d's rows in the span are dropped and the file's rows in
// the span take their place; a span with no rows in the file is emptied.
// The result carries d's Key, SchemaID and Extensions unchanged and lists,
// in key order: d's entries outside every span, unchanged; d's entries cut
// at a span's edge, as sliced entries of the rows that remain, with their
// exact first and last keys and the entry's file and extensions; and
// sliced entries of the file's rows in each span, with the file's size, row
// count and rep.SHA256. Entries wholly inside a span are left out. Entries
// of one file whose row ranges end up next to each other are joined when
// their extensions are equal, and an entry that selects its whole file is
// not sliced. The result's Version is draft revision 2 when an entry is
// sliced or the file is stamped revision 2, and d's otherwise.
//
// It finds each cut's row by reading the key pages at the cut, in d and in
// the file, and the file's footer; it reads no value page. st, when not
// nil, is reset on entry and receives the sum of those reads, including on
// error. Close waits for ReplaceSpans to return, and ends its reads, the
// opening of the file included, as it ends any read's.
func (d *Dataset) ReplaceSpans(ctx context.Context, spans []Span, rep Replacement, st *ReadStats) (_ Manifest, err error) {
	st, spare := takeStats(st)
	defer dropStats(spare)

	if err := checkReplaceSpans(spans); err != nil {
		return Manifest{}, err
	}
	if err := d.checkReplacement(rep); err != nil {
		return Manifest{}, err
	}
	rctx, err := d.r.begin(ctx)
	if err != nil {
		return Manifest{}, err
	}
	defer rctx.done(ctx, &err, st)
	return d.replaceSpans(rctx, spans, rep, st)
}

// replaceSpans is ReplaceSpans within its operation, ctx.
func (d *Dataset) replaceSpans(ctx context.Context, spans []Span, rep Replacement, st *ReadStats) (Manifest, error) {
	dropped, err := spanRows(ctx, d, spans, st)
	if err != nil {
		return Manifest{}, err
	}
	var patch *replacement
	if rep.Path != "" {
		if patch, err = d.openReplacement(ctx, rep, spans, st); err != nil {
			return Manifest{}, err
		}
		defer patch.close()
	}

	pieces, err := d.replacedPieces(dropped, patch)
	if err != nil {
		return Manifest{}, err
	}
	if err := d.checkNamedReplacement(pieces, patch); err != nil {
		return Manifest{}, err
	}
	if err := checkPiecesTotal(pieces); err != nil {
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

// replacement is the part file of a ReplaceSpans request, opened as a
// dataset of its own: its rows in each span, its row count, its stamps and
// the signature of each top-level column by name (COL-5).
type replacement struct {
	path    string
	sha256  string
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

// checkReplacement requires rep to be the zero Replacement, or a valid part
// path with an optional well-formed digest. A path d's manifest names is
// checked once the result's pieces are built (checkNamedReplacement).
func (d *Dataset) checkReplacement(rep Replacement) error {
	if rep.Path == "" {
		if rep.SHA256 != "" {
			return invalidRequest("a replacement digest without a path")
		}
		return nil
	}
	if !utf8.ValidString(rep.Path) {
		return invalidRequest("part path %q is not valid UTF-8", rep.Path)
	}
	if err := manifest.CheckPath(rep.Path); err != nil {
		return invalidRequest("part path %q: %v", rep.Path, err)
	}
	if rep.SHA256 != "" && !manifest.IsSHA256(rep.SHA256) {
		return invalidRequest("part %s: sha256 %q is not 64 lowercase hexadecimal digits", rep.Path, rep.SHA256)
	}
	return nil
}

// checkNamedReplacement allows a replacement file that entries of d
// already name only when the spans drop every one of those entries, so
// that no piece retained from d names it, and the file agrees with them in
// size, row count and, when both give one, digest; those entries agree
// with each other (PART-7).
func (d *Dataset) checkNamedReplacement(pieces []rowPiece, patch *replacement) error {
	if patch == nil {
		return nil
	}
	named := slices.IndexFunc(d.meta.Parts, func(e PartEntry) bool { return e.File.Path == patch.path })
	if named < 0 {
		return nil
	}
	for _, pc := range pieces {
		if pc.entry >= 0 && d.meta.Parts[pc.entry].File.Path == patch.path {
			return invalidRequest("part %s is already in the manifest, in an entry outside the spans", patch.path)
		}
	}

	file := d.meta.Parts[named].File
	switch {
	case file.Bytes != patch.size:
		return invalidRequest("part %s is in the manifest with %d bytes, the file has %d", patch.path, file.Bytes, patch.size)
	case file.Rows != patch.rows:
		return invalidRequest("part %s is in the manifest with %d rows, the file has %d", patch.path, file.Rows, patch.rows)
	case file.SHA256 != "" && patch.sha256 != "" && file.SHA256 != patch.sha256:
		return invalidRequest("part %s is in the manifest with sha256 %s, the replacement gives %s", patch.path, file.SHA256, patch.sha256)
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
	return plan.inputs, nil
}

// openReplacement opens rep's file through d's Source as a one-part
// dataset, checks its stamps against d, and plans spans on it, requiring
// every row of it to lie in some span.
func (d *Dataset) openReplacement(ctx context.Context, rep Replacement, spans []Span, st *ReadStats) (_ *replacement, err error) {
	part := rep.Path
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
	p := &replacement{path: part, sha256: rep.SHA256, ds: &Dataset{r: r}, size: f.Size(), rows: r.rows, footer: stamps, columns: map[string]string{}}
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
// top-level column of one file of d that pieces keep to agree with the
// part's column of that name, if it has one (COL-5): the first kept file d
// has already checked, such as one at a cut, or else the first kept file,
// checked as a read first touching it would. One file stands for the
// others, which in a valid dataset agree with it, so that the call's
// reads do not grow with the files d names.
func (d *Dataset) checkReplacementColumns(ctx context.Context, pieces []rowPiece, patch *replacement, st *ReadStats) error {
	if !slices.ContainsFunc(pieces, func(pc rowPiece) bool { return pc.entry < 0 }) {
		return nil
	}
	first := -1
	for _, pc := range pieces {
		switch {
		case pc.entry < 0:
			continue
		case d.r.parts[pc.entry].ready.Load():
			return patch.checkColumns(d.r.parts[pc.entry])
		case first < 0:
			first = pc.entry
		}
	}
	if first < 0 {
		return nil
	}

	p, err := d.r.part(ctx, first, st)
	if err != nil {
		return err
	}
	return patch.checkColumns(p)
}

// checkColumns requires each top-level column of p's file that the
// replacement also has to agree with the replacement's (COL-5).
func (patch *replacement) checkColumns(p *part) error {
	top, _ := topLevel(p.footer.Metadata().Schema)
	for _, f := range p.footer.Schema().Fields() {
		want, ok := patch.columns[f.Name()]
		if ok && want != top[f.Name()].signature {
			return refusePart(CodeInconsistentColumn, patch.path, -1,
				"column %s differs in physical type, repetition or nesting from part %s", f.Name(), p.name)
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
	parts := d.r.parts
	for j := d.r.partAt(lo); j < len(parts) && parts[j].start < hi; j++ {
		end := parts[j].start + d.meta.Parts[j].Rows
		pieces = append(pieces, rowPiece{entry: j, lo: max(lo, parts[j].start), hi: min(hi, end)})
	}
	return pieces
}

// checkPiecesTotal requires the rows of pieces to sum to no more than a
// reader opens (LimitDatasetRows): each entry may fit while the total does
// not.
func checkPiecesTotal(pieces []rowPiece) error {
	var total int64
	for _, pc := range pieces {
		n := pc.hi - pc.lo
		if n > math.MaxInt64-total {
			return exceeded(LimitDatasetRows, -1, math.MaxInt64, "the replaced dataset's row count overflows")
		}
		total += n
	}
	return nil
}

// boundPieces sets each piece's first and last keys: an entry's own bounds
// where the piece begins or ends with it, and otherwise the keys read at
// the cut, in one keys-only scan of d and one of the part. At every cut it
// also reads the row on the other side, and requires the two keys to
// differ, so that no cut divides a group of equal keys (PART-8).
func (d *Dataset) boundPieces(ctx context.Context, pieces []rowPiece, patch *replacement, st *ReadStats) error {
	var cutsD, cutsPart, endsPart []int64
	for _, pc := range pieces {
		if pc.entry < 0 {
			cutsPart = appendCut(cutsPart, pc.lo, 0, patch.rows)
			cutsPart = appendCut(cutsPart, pc.hi, 0, patch.rows)
			endsPart = append(endsPart, pc.lo, pc.hi-1)
			continue
		}
		lo := d.r.parts[pc.entry].start
		hi := lo + d.meta.Parts[pc.entry].Rows
		cutsD = appendCut(cutsD, pc.lo, lo, hi)
		cutsD = appendCut(cutsD, pc.hi, lo, hi)
	}

	keysD, err := keysAt(ctx, d, aroundCuts(cutsD), st)
	if err != nil {
		return err
	}
	if err := checkCuts(keysD, cutsD, func(c int64) string { return d.r.parts[d.r.partAt(c)].name }); err != nil {
		return err
	}
	var keysPart map[int64][]byte
	if patch != nil {
		if keysPart, err = keysAt(ctx, patch.ds, append(aroundCuts(cutsPart), endsPart...), st); err != nil {
			return err
		}
		if err := checkCuts(keysPart, cutsPart, func(int64) string { return patch.path }); err != nil {
			return err
		}
	}

	for i := range pieces {
		pc := &pieces[i]
		if pc.entry < 0 {
			pc.minKey, pc.maxKey = keysPart[pc.lo], keysPart[pc.hi-1]
			continue
		}
		entry, start := d.meta.Parts[pc.entry], d.r.parts[pc.entry].start
		pc.minKey, pc.maxKey = entry.MinKey, entry.MaxKey
		if pc.lo != start {
			pc.minKey = keysD[pc.lo]
		}
		if pc.hi != start+entry.Rows {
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
// keys: the cut begins a group of equal keys. Spans select whole groups,
// so equal keys there mean that the file holding the cut, part names it,
// breaks the order its pages and bounds gave the reader (PART-8).
func checkCuts(keys map[int64][]byte, cuts []int64, part func(cut int64) string) error {
	for _, c := range cuts {
		if bytes.Equal(keys[c-1], keys[c]) {
			return refusePart(CodeBoundsMismatch, part(c), -1, "the cut before row %d divides a group of equal keys (PART-8)", c)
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
// pieces of one file whose rows meet joined.
func (d *Dataset) replacedManifest(pieces []rowPiece, patch *replacement) Manifest {
	var parts []PartEntry
	for _, pc := range pieces {
		next := d.pieceEntry(pc, patch)
		if n := len(parts); n > 0 && joins(parts[n-1], next) {
			parts[n-1].Rows += next.Rows
			parts[n-1].MaxKey = next.MaxKey
			continue
		}
		parts = append(parts, next)
	}

	out := Manifest{Key: d.meta.Key, Version: d.meta.Version, SchemaID: d.meta.SchemaID, Parts: parts, Extensions: bytes.Clone(d.meta.Extensions)}
	if slices.ContainsFunc(parts, PartEntry.Sliced) || patch != nil && patch.footer.Version.DraftRevision > out.Version.DraftRevision {
		out.Version = Version{FormatVersion: 0, DraftRevision: 2}
	}
	return out
}

// pieceEntry returns the entry of one piece.
func (d *Dataset) pieceEntry(pc rowPiece, patch *replacement) PartEntry {
	if pc.entry < 0 {
		return PartEntry{File: PartFile{Path: patch.path, Rows: patch.rows, Bytes: patch.size, SHA256: patch.sha256},
			FirstRow: pc.lo, Rows: pc.hi - pc.lo, MinKey: bytes.Clone(pc.minKey), MaxKey: bytes.Clone(pc.maxKey)}
	}
	entry := d.meta.Parts[pc.entry]
	return PartEntry{File: entry.File, FirstRow: entry.FirstRow + pc.lo - d.r.parts[pc.entry].start, Rows: pc.hi - pc.lo,
		MinKey: bytes.Clone(pc.minKey), MaxKey: bytes.Clone(pc.maxKey), Extensions: bytes.Clone(entry.Extensions)}
}

// joins reports whether next continues prev's rows in the same file, with
// the same extensions, so that one entry can hold both.
func joins(prev, next PartEntry) bool {
	return prev.File.Path == next.File.Path && prev.FirstRow+prev.Rows == next.FirstRow && bytes.Equal(prev.Extensions, next.Extensions)
}

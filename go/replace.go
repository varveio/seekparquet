// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"slices"
	"sort"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/seekparquet/go/internal/manifest"
)

// Replacement names one part file whose rows take the place of rows of the
// replaced spans.
type Replacement struct {
	// Path is the file's slash-separated path under the dataset root.
	Path string
	// SHA256 is optional: the file's digest, 64 lowercase hexadecimal
	// digits, carried onto every entry that names the file. It is not
	// checked against the file's bytes (PART-5).
	SHA256 string
}

// ReplaceSpans returns the manifest of d with the rows of each key span
// replaced by the rows of reps' files whose keys lie in that span. It writes
// nothing: the caller marshals the result with MarshalManifest and stores
// it.
//
// spans must be non-empty, each selecting some keys, in ascending key order
// and not overlapping; otherwise the request is ErrInvalidRequest.
//
// reps are the files of the new rows in ascending key order, as a writer
// that cuts its output into several part files writes them. One file may
// hold rows of several spans, and the rows of one span may lie in several
// consecutive files. Empty reps leave every span empty. Each Path is a path
// relative to the dataset root, valid UTF-8, valid as a part path (PART-1)
// and distinct from the others, and is opened through the Source d was
// opened from; each SHA256 is empty or 64 lowercase hexadecimal digits;
// otherwise the request is ErrInvalidRequest.
//
// How the files fit the spans and each other is the request's: every row of
// every file must lie in some span, and the last key of each file with rows
// must be below the first key of the next file with rows, so that the files
// do not overlap and no group of equal keys is divided between two of them
// (PART-8); otherwise the request is ErrInvalidRequest. What one file holds
// is checked as a read checks it: the keys it reads of one file must be in
// key order (KEY-3), and, since spans select whole groups of equal keys, so
// that no cut divides a group, the keys on both sides of a cut, in d or in
// one file, must differ; otherwise the file breaks the key order its pages
// and bounds gave the reader, and it is refused with bounds_mismatch. It
// reads a replacement file's first and last keys and the keys at its cuts,
// not every key, so it does not prove that the file's rows are in key order
// between them. A file that breaks key order is the writer's fault: a read
// that decodes its pages refuses it (CHECK-2), as does validation at the
// profile level, and a caller that does not trust its writer validates the
// result before publishing it.
//
// A path may name a file d's manifest already names, as a content-addressed
// name does when the same rows replace the same span again, when every
// entry naming it lies wholly inside the spans together, so that the
// result's entries of the file are the new ones only (PART-7), and the
// file's size and row count, and its digest when both its Replacement and
// those entries give one, agree with those entries; otherwise the request
// is ErrInvalidRequest. Only those declared facts are compared: that the
// bytes under the path are the bytes the manifest listed is the caller's
// and the storage's guarantee (COMMIT-2), and without digests a changed
// file of the same size and row count is not detected.
//
// Each file must be a valid part file stamped with d's schema id and key
// declaration and a format version d's manifest can hold, or it is refused
// with a *RefusalError as a read would refuse it; its stamps are checked
// first. Each top-level column of each file with rows must agree in
// physical type, repetition and nesting (COL-5) with the first file that
// has the column, of one file the result keeps from d and then the files of
// reps with rows in order, or the request is refused with
// inconsistent_column. The file of d is the first kept file d has already
// checked, such as the file at a cut, or else the first kept file, which is
// then checked as a read first touching it would. d's other files are not
// compared: the files of a valid dataset agree with each other, so the one
// file stands for them in the columns it has. A column that only other
// files of d have is compared by the first read that touches such a file
// and a replacement file, which refuses the later of the two, as a read of
// any dataset whose files disagree does. The call's reads thus do not grow
// with the number of files d names. A file of no rows contributes none. A
// result of more rows in all than a reader opens is refused with an error
// wrapping ErrLimitExceeded (LimitDatasetRows).
//
// For each span, d's rows in the span are dropped and the files' rows in
// the span take their place, in the files' order; a span with no rows in
// any file is emptied. The result carries d's Key, SchemaID and Extensions
// unchanged and lists, in key order: d's entries outside every span,
// unchanged; d's entries cut at a span's edge, as sliced entries of the
// rows that remain, with their exact first and last keys and the entry's
// file and extensions; and sliced entries of each file's rows in each span,
// with the file's size and row count and its Replacement's SHA256. Entries
// wholly inside a span are left out. Entries of one file whose row ranges
// end up next to each other are joined when their extensions are equal,
// and an entry that selects its whole file is not sliced. The result's
// Version is draft revision 2 when an entry is sliced or a file of reps is
// stamped revision 2, and d's otherwise.
//
// It reads each file's footer and the key pages at its first and last rows;
// a file whose first and last keys lie in one span is that span's piece
// whole, and nothing more of it is read. It finds each other cut's row by
// reading the key pages at the cut, in d and in the files; it reads no
// value page. It opens the files one at a time, closing each before it
// opens the next. st, when not nil, is reset on entry and receives the sum
// of those reads, including on error. Close waits for ReplaceSpans to
// return, and ends its reads, the opening of the files included, as it
// ends any read's.
func (d *Dataset) ReplaceSpans(ctx context.Context, spans []Span, reps []Replacement, st *ReadStats) (_ Manifest, err error) {
	st, spare := takeStats(st)
	defer dropStats(spare)

	ranges, err := checkReplaceSpans(spans)
	if err != nil {
		return Manifest{}, err
	}
	if err := checkReplacements(reps); err != nil {
		return Manifest{}, err
	}
	rctx, err := d.r.begin(ctx)
	if err != nil {
		return Manifest{}, err
	}
	defer rctx.done(ctx, &err, st)
	return d.replaceSpans(rctx, spans, ranges, reps, st)
}

// replaceSpans is ReplaceSpans within its operation, ctx.
func (d *Dataset) replaceSpans(ctx context.Context, spans []Span, ranges []keyRange, reps []Replacement, st *ReadStats) (Manifest, error) {
	dropped, err := spanRows(ctx, d, spans, st)
	if err != nil {
		return Manifest{}, err
	}
	files, added, err := d.readReplacements(ctx, spans, ranges, reps, st)
	if err != nil {
		return Manifest{}, err
	}

	pieces, err := d.replacedPieces(dropped, added)
	if err != nil {
		return Manifest{}, err
	}
	if err := d.checkNamedReplacements(pieces, files); err != nil {
		return Manifest{}, err
	}
	if err := checkPiecesTotal(pieces); err != nil {
		return Manifest{}, err
	}
	if err := d.checkReplacementColumns(ctx, pieces, files, st); err != nil {
		return Manifest{}, err
	}
	if err := d.boundPieces(ctx, pieces, st); err != nil {
		return Manifest{}, err
	}
	return d.replacedManifest(pieces, files), nil
}

// replacement is one part file of a ReplaceSpans request, read and closed:
// its size, row count, stamps and top-level columns, and the key of its
// last row, nil when it has none.
type replacement struct {
	path    string
	sha256  string
	size    int64
	rows    int64
	footer  Footer
	columns columnSet
	last    []byte
}

// columnSet is the signature of each top-level column of one file by name
// (COL-5), with the names in schema order.
type columnSet struct {
	names      []string
	signatures map[string]string
}

// rowPiece is a range of rows that becomes a manifest entry, with the keys
// of its first and last rows: the rows [lo, hi) of d when entry is d's
// entry holding them, or, when entry is -1, of the request's file at index
// file, its rows in span span.
type rowPiece struct {
	entry          int
	file, span     int
	lo, hi         int64
	minKey, maxKey []byte
}

// keyRange is a span's keys as the interval [low, high): its smallest
// possible key and its exclusive upper bound, nil for none.
type keyRange struct {
	low, high []byte
}

// checkReplaceSpans requires spans to be non-empty, each to select some
// keys, and each to end at or before the next one's first key, and returns
// their key ranges.
func checkReplaceSpans(spans []Span) ([]keyRange, error) {
	if len(spans) == 0 {
		return nil, invalidRequest("no spans to replace")
	}
	ranges := make([]keyRange, len(spans))
	for i := range spans {
		low, high := keyInterval(&spans[i])
		if high != nil && bytes.Compare(low, high) >= 0 {
			return nil, invalidRequest("span %d selects no keys", i)
		}
		if i > 0 {
			previous := ranges[i-1].high
			if previous == nil || bytes.Compare(previous, low) > 0 {
				return nil, invalidRequest("span %d does not begin after span %d ends", i, i-1)
			}
		}
		ranges[i] = keyRange{low, high}
	}
	return ranges, nil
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

// checkReplacements requires each Replacement to name a valid part path,
// distinct from the others, with an optional well-formed digest. A path d's
// manifest names is checked once the result's pieces are built
// (checkNamedReplacements).
func checkReplacements(reps []Replacement) error {
	paths := make(map[string]bool, len(reps))
	for i, rep := range reps {
		switch {
		case rep.Path == "":
			return invalidRequest("replacement %d has no path", i)
		case !utf8.ValidString(rep.Path):
			return invalidRequest("part path %q is not valid UTF-8", rep.Path)
		case paths[rep.Path]:
			return invalidRequest("part %s is named by more than one replacement", rep.Path)
		}
		if err := manifest.CheckPath(rep.Path); err != nil {
			return invalidRequest("part path %q: %v", rep.Path, err)
		}
		if rep.SHA256 != "" && !manifest.IsSHA256(rep.SHA256) {
			return invalidRequest("part %s: sha256 %q is not 64 lowercase hexadecimal digits", rep.Path, rep.SHA256)
		}
		paths[rep.Path] = true
	}
	return nil
}

// checkNamedReplacements allows a replacement file that entries of d
// already name only when the spans drop every one of those entries, so
// that no piece retained from d names it, and the file agrees with them in
// size, row count and, when both give one, digest; those entries agree
// with each other (PART-7).
func (d *Dataset) checkNamedReplacements(pieces []rowPiece, files []replacement) error {
	if len(files) == 0 {
		return nil
	}
	byPath := make(map[string]int, len(files))
	for i := range files {
		byPath[files[i].path] = i
	}
	named := map[int]PartFile{}
	for _, e := range d.meta.Parts {
		if i, ok := byPath[e.File.Path]; ok {
			if _, seen := named[i]; !seen {
				named[i] = e.File
			}
		}
	}
	if len(named) == 0 {
		return nil
	}
	for _, pc := range pieces {
		if pc.entry < 0 {
			continue
		}
		path := d.meta.Parts[pc.entry].File.Path
		if _, ok := byPath[path]; ok {
			return invalidRequest("part %s is already in the manifest, in an entry outside the spans", path)
		}
	}

	for i := range files {
		file, ok := named[i]
		if !ok {
			continue
		}
		rep := &files[i]
		switch {
		case file.Bytes != rep.size:
			return invalidRequest("part %s is in the manifest with %d bytes, the file has %d", rep.path, file.Bytes, rep.size)
		case file.Rows != rep.rows:
			return invalidRequest("part %s is in the manifest with %d rows, the file has %d", rep.path, file.Rows, rep.rows)
		case file.SHA256 != "" && rep.sha256 != "" && file.SHA256 != rep.sha256:
			return invalidRequest("part %s is in the manifest with sha256 %s, the replacement gives %s", rep.path, file.SHA256, rep.sha256)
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
	return plan.inputs, nil
}

// readReplacements reads the files of reps in order, each opened and
// closed before the next, and returns them with the pieces of their rows,
// in key order.
func (d *Dataset) readReplacements(ctx context.Context, spans []Span, ranges []keyRange, reps []Replacement, st *ReadStats) ([]replacement, []rowPiece, error) {
	files := make([]replacement, len(reps))
	var added []rowPiece
	var previous *replacement // the last file with rows
	for i, rep := range reps {
		pieces, err := d.readReplacement(ctx, i, rep, &files[i], spans, ranges, previous, st)
		if err != nil {
			return nil, nil, err
		}
		if len(pieces) > 0 {
			added = append(added, pieces...)
			previous = &files[i]
		}
	}
	return files, added, nil
}

// readReplacement opens rep's file through d's Source, checks its stamps
// against d, as a read checks a part's before its other checks, and opens
// it as a one-part dataset, setting *file from it. When the
// file has rows, it returns the pieces of its rows in the spans
// (filePieces). It closes the file before it returns. index is rep's place
// in the request.
func (d *Dataset) readReplacement(ctx context.Context, index int, rep Replacement, file *replacement, spans []Span, ranges []keyRange, previous *replacement, st *ReadStats) ([]rowPiece, error) {
	f, err := d.src.Open(ctx, rep.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, ErrObjectChanged) {
			return nil, sourceError(rep.Path, err)
		}
		return nil, err
	}
	st.PartsOpened++
	footer, _, err := readFooter(ctx, rep.Path, f, f.Size(), &d.r.limits, st, 0, 1, false)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	stamps, err := readStamps(footer)
	if err == nil {
		err = d.checkReplacementStamps(rep.Path, stamps)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	r, err := openParts(ctx, []partInput{{name: rep.Path, file: f, size: f.Size(), footer: footer}}, d.meta.Key, OpenOptions{Limits: d.r.limits, Read: d.r.policy})
	if err != nil {
		return nil, err // openParts closed f
	}
	ds := &Dataset{r: r}
	defer func() { _ = ds.Close() }()

	*file = replacement{path: rep.Path, sha256: rep.SHA256, size: f.Size(), rows: r.rows, footer: stamps, columns: columnSetOf(footer)}
	if file.rows == 0 {
		return nil, nil
	}
	return filePieces(ctx, ds, file, index, d.meta.Key.Unique, spans, ranges, previous, st)
}

// filePieces returns the pieces of the rows of file, open as ds, in each
// span, and sets file.last; unique is the dataset's key declaration. It
// reads the keys of the file's first and last rows and requires the first
// to be above previous's last key, when previous is not nil. When one span
// holds both, the file is that span's piece whole, with no cut. Otherwise
// it plans on ds only the spans that can hold keys between them, requiring
// every row to lie in one, and reads the keys at each piece's edges and on
// both sides of each cut inside the file. Every key it reads must be in
// key order (checkKeyOrder) and the keys at each cut must differ
// (checkCuts).
func filePieces(ctx context.Context, ds *Dataset, file *replacement, index int, unique bool, spans []Span, ranges []keyRange, previous *replacement, st *ReadStats) ([]rowPiece, error) {
	name := func(int64) string { return file.path }
	keys, err := keysAt(ctx, ds, []int64{0, file.rows - 1}, false, st)
	if err != nil {
		return nil, err
	}
	if err := checkKeyOrder(keys, unique, name); err != nil {
		return nil, err
	}
	first, last := keys[0], keys[file.rows-1]
	if previous != nil && bytes.Compare(previous.last, first) >= 0 {
		return nil, invalidRequest("part %s does not begin after part %s ends", file.path, previous.path)
	}
	file.last = last

	// The spans that can hold the file's keys: from the first that ends
	// above its first key to the last that begins at or below its last.
	lo := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].high == nil || bytes.Compare(ranges[i].high, first) > 0
	})
	hi := lo
	for hi < len(ranges) && bytes.Compare(ranges[hi].low, last) <= 0 {
		hi++
	}
	var selected []rowRange
	switch {
	case hi == lo+1 && bytes.Compare(ranges[lo].low, first) <= 0 && (ranges[lo].high == nil || bytes.Compare(last, ranges[lo].high) < 0):
		selected = []rowRange{{0, file.rows}}
	case hi > lo:
		if selected, err = spanRows(ctx, ds, spans[lo:hi], st); err != nil {
			return nil, err
		}
	}
	var pieces []rowPiece
	var rows int64
	for i, rr := range selected {
		if rr.end > rr.start {
			pieces = append(pieces, rowPiece{entry: -1, file: index, span: lo + i, lo: rr.start, hi: rr.end})
			rows += rr.end - rr.start
		}
	}
	if rows != file.rows {
		return nil, invalidRequest("part %s has %d of its %d rows outside every span", file.path, file.rows-rows, file.rows)
	}

	var cuts, ends []int64
	for _, pc := range pieces {
		cuts = appendCut(cuts, pc.lo, 0, file.rows)
		cuts = appendCut(cuts, pc.hi, 0, file.rows)
		ends = append(ends, pc.lo, pc.hi-1)
	}
	unread := slices.DeleteFunc(append(aroundCuts(cuts), ends...), func(o int64) bool { return keys[o] != nil })
	more, err := keysAt(ctx, ds, unread, true, st)
	if err != nil {
		return nil, err
	}
	maps.Copy(keys, more)
	if err := checkKeyOrder(keys, unique, name); err != nil {
		return nil, err
	}
	if err := checkCuts(keys, cuts, name); err != nil {
		return nil, err
	}
	for i := range pieces {
		pieces[i].minKey, pieces[i].maxKey = keys[pieces[i].lo], keys[pieces[i].hi-1]
	}
	return pieces, nil
}

// checkReplacementStamps requires the stamps, got, of the file at path to
// agree with d's manifest: its schema id and key declaration, and a draft
// revision of d's format version, which draft revision 2 holds whatever
// d's revision.
func (d *Dataset) checkReplacementStamps(path string, got Footer) error {
	want := d.meta
	switch {
	case got.SchemaID != want.SchemaID:
		return refusePart(CodeStampMismatch, path, -1, "%s is %q, the manifest's %q", StampSchemaID, got.SchemaID, want.SchemaID)
	case got.Key != want.Key:
		return refusePart(CodeStampMismatch, path, -1, "the key is %+v, the manifest's %+v", got.Key, want.Key)
	case got.Version.FormatVersion != want.Version.FormatVersion:
		return refusePart(CodeStampMismatch, path, -1, "%s is %d, the manifest's %d", StampFormatVersion, got.Version.FormatVersion, want.Version.FormatVersion)
	}
	return nil
}

// checkReplacementColumns requires, when the files contribute rows, each
// top-level column of each file with rows to agree with the first
// signature seen of that column (COL-5), in one file of d that pieces keep
// and then in the files with rows in order. The file of d is the first kept
// file d has already checked, such as one at a cut, or else the first kept
// file, checked as a read first touching it would. It stands for d's other
// files, which in a valid dataset agree with it, so that the call's reads
// do not grow with the files d names.
func (d *Dataset) checkReplacementColumns(ctx context.Context, pieces []rowPiece, files []replacement, st *ReadStats) error {
	if !slices.ContainsFunc(pieces, func(pc rowPiece) bool { return pc.entry < 0 }) {
		return nil
	}
	kept, err := d.keptPart(ctx, pieces, st)
	if err != nil {
		return err
	}

	// seen is the first signature of each column, and the file it is from.
	type source struct{ signature, file string }
	seen := map[string]source{}
	if kept != nil {
		columns := columnSetOf(kept.footer)
		for _, name := range columns.names {
			seen[name] = source{columns.signatures[name], kept.name}
		}
	}
	for i := range files {
		file := &files[i]
		if file.rows == 0 {
			continue
		}
		for _, name := range file.columns.names {
			got := file.columns.signatures[name]
			want, ok := seen[name]
			switch {
			case !ok:
				seen[name] = source{got, file.path}
			case want.signature != got:
				return refusePart(CodeInconsistentColumn, file.path, -1,
					"column %s differs in physical type, repetition or nesting from part %s", name, want.file)
			}
		}
	}
	return nil
}

// keptPart returns the file of d whose columns the replacement files are
// compared with: the first that pieces keep and d has already checked, or
// else the first that pieces keep, checked now; nil when they keep none.
func (d *Dataset) keptPart(ctx context.Context, pieces []rowPiece, st *ReadStats) (*part, error) {
	first := -1
	for _, pc := range pieces {
		switch {
		case pc.entry < 0:
			continue
		case d.r.parts[pc.entry].ready.Load():
			return d.r.parts[pc.entry], nil
		case first < 0:
			first = pc.entry
		}
	}
	if first < 0 {
		return nil, nil
	}
	return d.r.part(ctx, first, st)
}

// columnSetOf returns the top-level columns of footer.
func columnSetOf(footer *parquet.File) columnSet {
	top, _ := topLevel(footer.Metadata().Schema)
	c := columnSet{signatures: make(map[string]string, len(top))}
	for _, f := range footer.Schema().Fields() {
		c.names = append(c.names, f.Name())
		c.signatures[f.Name()] = top[f.Name()].signature
	}
	return c
}

// replacedPieces returns the pieces of the result in key order: d's rows
// before the first dropped range, the added pieces of the first span, d's
// rows between the first and second dropped ranges, and so on, d's rows
// split at its entries' edges. added is in key order, so in span order.
// Empty pieces are left out.
func (d *Dataset) replacedPieces(dropped []rowRange, added []rowPiece) ([]rowPiece, error) {
	var pieces []rowPiece
	at, next := int64(0), 0
	for i, rr := range dropped {
		if rr.start < at || rr.end < rr.start {
			return nil, fmt.Errorf("seekparquet: span %d resolves to rows %d to %d, before row %d", i, rr.start, rr.end, at)
		}
		pieces = d.appendRetained(pieces, at, rr.start)
		for ; next < len(added) && added[next].span == i; next++ {
			pieces = append(pieces, added[next])
		}
		at = rr.end
	}
	if next != len(added) {
		return nil, fmt.Errorf("seekparquet: a replacement piece of span %d is out of span order", added[next].span)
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

// boundPieces sets the first and last keys of each piece of d: an entry's
// own bounds where the piece begins or ends with it, and otherwise the keys
// read at the cut, in one keys-only scan of d. At every cut it also reads
// the row on the other side, and requires the two keys to differ, so that
// no cut divides a group of equal keys (PART-8). The pieces of the
// replacement files have their keys already (filePieces).
func (d *Dataset) boundPieces(ctx context.Context, pieces []rowPiece, st *ReadStats) error {
	var cuts []int64
	for _, pc := range pieces {
		if pc.entry < 0 {
			continue
		}
		lo := d.r.parts[pc.entry].start
		hi := lo + d.meta.Parts[pc.entry].Rows
		cuts = appendCut(cuts, pc.lo, lo, hi)
		cuts = appendCut(cuts, pc.hi, lo, hi)
	}

	keys, err := keysAt(ctx, d, aroundCuts(cuts), true, st)
	if err != nil {
		return err
	}
	if err := checkCuts(keys, cuts, func(c int64) string { return d.r.parts[d.r.partAt(c)].name }); err != nil {
		return err
	}

	for i := range pieces {
		pc := &pieces[i]
		if pc.entry < 0 {
			continue
		}
		entry, start := d.meta.Parts[pc.entry], d.r.parts[pc.entry].start
		pc.minKey, pc.maxKey = entry.MinKey, entry.MaxKey
		if pc.lo != start {
			pc.minKey = keys[pc.lo]
		}
		if pc.hi != start+entry.Rows {
			pc.maxKey = keys[pc.hi-1]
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

// checkKeyOrder requires the keys read at rows, in row order, to ascend,
// strictly when unique (KEY-3): a key above a later row's, or equal to it
// when unique, means that the file holding them, part names it, breaks the
// order its pages and bounds gave the reader, and it is refused with
// bounds_mismatch, as a read refuses it.
func checkKeyOrder(keys map[int64][]byte, unique bool, part func(row int64) string) error {
	rows := slices.Sorted(maps.Keys(keys))
	for i := 1; i < len(rows); i++ {
		c := bytes.Compare(keys[rows[i-1]], keys[rows[i]])
		if c > 0 || c == 0 && unique {
			return refusePart(CodeBoundsMismatch, part(rows[i]), -1, "the key of row %d is not above the key of row %d (KEY-3)", rows[i], rows[i-1])
		}
	}
	return nil
}

// keysAt returns the keys of the rows of ds at ordinals, which must lie in
// ds and may repeat, with one keys-only scan of exactly those rows, adding
// its reads to st. With groups set and keys that repeat, the scan finds
// each row's place in its group of equal keys, as a read positioning there
// does, checking the keys it reads on the way; without it, only each row's
// key is read, which a long group of equal keys makes cheaper.
func keysAt(ctx context.Context, ds *Dataset, ordinals []int64, groups bool, st *ReadStats) (map[int64][]byte, error) {
	ordinals = slices.Compact(slices.Sorted(slices.Values(ordinals)))
	if len(ordinals) == 0 {
		return nil, nil
	}
	spans := make([]span, len(ordinals))
	for i, o := range ordinals {
		spans[i] = span{ordinal: true, inside: groups && !ds.r.key.Unique, start: o, end: o + 1}
	}
	plan := &Plan{r: ds.r}
	plan.union(spans)

	var scanned ReadStats
	keys := make(map[int64][]byte, len(ordinals))
	err := plan.Scan(ctx, &scanned, func(b *Batch) error {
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
func (d *Dataset) replacedManifest(pieces []rowPiece, files []replacement) Manifest {
	var parts []PartEntry
	for _, pc := range pieces {
		next := d.pieceEntry(pc, files)
		if n := len(parts); n > 0 && joins(parts[n-1], next) {
			parts[n-1].Rows += next.Rows
			parts[n-1].MaxKey = next.MaxKey
			continue
		}
		parts = append(parts, next)
	}

	out := Manifest{Key: d.meta.Key, Version: d.meta.Version, SchemaID: d.meta.SchemaID, Parts: parts, Extensions: bytes.Clone(d.meta.Extensions)}
	revised := slices.ContainsFunc(files, func(f replacement) bool { return f.footer.Version.DraftRevision > out.Version.DraftRevision })
	if revised || slices.ContainsFunc(parts, PartEntry.Sliced) {
		out.Version = Version{FormatVersion: 0, DraftRevision: 2}
	}
	return out
}

// pieceEntry returns the entry of one piece.
func (d *Dataset) pieceEntry(pc rowPiece, files []replacement) PartEntry {
	if pc.entry < 0 {
		f := &files[pc.file]
		return PartEntry{File: PartFile{Path: f.path, Rows: f.rows, Bytes: f.size, SHA256: f.sha256},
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

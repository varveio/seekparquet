# 0002: Row-range entries

- **Status:** draft
- **Author(s):** SeekParquet maintainers
- **Affects:** valid files / query results

This change needs a new draft revision: `format_version` 0, `draft_revision` 2.

## Problem

A dataset is immutable, and its manifest lists whole part files. Replacing the rows of one key range, for
example every key under one prefix, means writing new parts for every part the range touches and a new manifest.
When the range is small and the parts are large, almost all of the rewritten bytes are unchanged rows.

Example. A dataset has one part of 100 million rows. The rows under the prefix `logs/2026/03/` are produced
again: 40 rows now, where there were 30. Today the whole part is rewritten to change those rows.

What is missing is a way for a manifest to say "these rows of this file, then that file, then the rest of
the first file", so that a new version of a dataset reuses the files of the old one.

## Proposal

A part entry may select a contiguous range of a file's rows. A manifest is then an ordered list of row
ranges of files. A new version of a dataset is a new manifest; no existing file changes.

### Manifest (§3.3)

Two members are added to a part entry. Either both are present or neither is.

| Member | Type | Required | Meaning |
|---|---|---|---|
| `first_row` | integer ≥ 0 | no | The index, in the file, of the entry's first row. |
| `file_rows` | integer ≥ 1 | no | The exact number of rows in the file. |

An entry with these members is a **sliced entry**. An entry without them selects the whole file, as today.

The existing members keep their names. For a sliced entry they describe the selected rows or the file, as follows:

| Member | For a sliced entry |
|---|---|
| `path` | The file. Several entries may name one file. |
| `rows` | The number of selected rows. |
| `bytes` | The size of the whole file. |
| `min_key_base64`, `max_key_base64` | The keys of the first and last selected rows, exactly. |
| `sha256` | The digest of the whole file. |

New and changed requirements:

- [PART-1, changed] Paths are unique among entries that are not sliced. Sliced entries may repeat a path. A
  path named by a sliced entry MUST NOT also be named by an entry that is not sliced.
- [PART-6] `first_row` and `file_rows` appear together. `first_row` + `rows` ≤ `file_rows`, without overflow.
  A sliced entry MAY select every row of its file.
- [PART-7] Entries that name the same path have equal `bytes`, equal `file_rows`, and equal `sha256` (present
  in all with one value, or absent in all). They appear in ascending `first_row` order and their row ranges do
  not overlap.
- [PART-8] A sliced entry's range does not divide a group of equal keys in its file: when `first_row` > 0 the
  key of the file's row `first_row` − 1 is less than `min_key`, and when `first_row` + `rows` < `file_rows`
  the key of the file's row `first_row` + `rows` is greater than `max_key`.
- [PART-4, unchanged in wording] Across entries, each entry's `max_key` is strictly less than the next
  entry's `min_key`. This now orders row ranges, and a file's rows may be interleaved with other files' rows.
- A manifest that breaks PART-6 or PART-7 is refused on open (`invalid_manifest`). A sliced entry whose
  selected first or last key differs from its bounds, or that breaks PART-8, is `bounds_mismatch`.

The rows of a dataset are the selected rows of its entries, in entry order. A row of a file that no entry
selects is not a row of the dataset: no query returns it or counts it. A query that decodes a key page still
checks every key on it (CHECK-2), the keys of such rows included.

### Files and footers (§4, STAMP)

- A file named by a sliced entry is a valid part file by itself: every existing rule about footers, key
  columns, page indexes and stamps holds for the whole file.
- A reader checks the file's footer row count against `file_rows`, where today it checks it against `rows`
  (`part_mismatch`).
- [STAMP, changed] A manifest of draft revision 2 accepts parts stamped `seekparquet.draft_revision` 1 or 2.
  The part file format is the same in both revisions.

### Checks (§8)

- [CHECK-1] Opening stays footer-only. On first touching a file the reader checks it once, however many
  entries name it.
- [CHECK-2] A reader that decodes the key page at an end of a sliced entry checks the entry's bound at that
  end, and PART-8 there when the same page holds the row on the other side of the cut. Order checks across
  consecutive entries use the last selected key of one entry and the first selected key of the next, not the
  first and last keys of the pages that hold them.
- Validation at the `structural` level checks every file once. The `profile` level and above check every
  entry's bounds and PART-8, and MUST refuse a cut inside a group of equal keys. An explicit verification
  (CHECK-3) MAY check them too, as CHECK-3 allows it to check more; Go's `Verify` does, deciding PART-8 from
  the page bounds of the row on the other side of the cut, or by decoding its page, where the page at the
  entry's end does not hold that row.
- The `digest` level compares each file's `sha256` once, however many entries name it (VAL-2).

### Query results (§5 to §7)

No change in wording: results are defined over the dataset's rows. A row position counts selected rows only.
A count, a listing, a lookup and a scan never observe a row outside an entry's range.

## Compatibility

- Draft revision 2 is a superset of revision 1: every valid revision 1 manifest is valid as revision 2 with
  the same rows.
- A reader that supports only revision 1 refuses a revision 2 manifest (`unsupported_version`), including one
  with no sliced entry. A writer SHOULD write revision 1 when no entry is sliced.
- No existing file becomes invalid. No query result changes for a manifest without sliced entries.
- A tool that reads every Parquet file under a dataset root, without the manifest, sees rows that are not
  rows of the dataset when an entry is sliced. Such a tool must use the manifest.

## Conformance

Datasets to add, each with its expected rows taken from the source rows:

- valid: one sliced entry; one file in three entries; two files whose row ranges interleave; a sliced entry
  that selects its whole file; a file with rows that no entry selects at its start, middle and end; a cut
  inside a key page and inside a row group; non-unique keys with cuts on group boundaries; parts stamped
  revision 1 under a revision 2 manifest.
- invalid, refused on open: `first_row` without `file_rows`; a range past `file_rows`; entries of one path
  that disagree on `bytes`, `file_rows` or `sha256`; overlapping or descending row ranges of one path; a path
  both sliced and not sliced; bounds out of order across entries.
- invalid, refused on read: bounds that are not the selected first and last keys; a footer row count that
  differs from `file_rows`.
- invalid, refused by validation at the `profile` level: a cut inside a group of equal keys (PART-8). An
  ordinary read refuses it when the key page it decodes at the entry's end holds the row across the cut
  (CHECK-2), and is not required to decode another page to find out; an explicit verification (CHECK-3) may
  refuse it. One fixture of each: the row across the cut on the same page, and on the next page.
- valid and invalid, at the `digest` level: one file named by several entries that declare its `sha256`,
  compared once per file; and the same entries agreeing on a wrong digest.
- every existing query case (range, prefix, listing, lookup, cursor) run against the sliced datasets, with
  the same expected rows as an unsliced dataset holding the same rows.
- a revision 1 reader refuses every revision 2 manifest.

## Implementation plan

Go, then Java.

Go reader:

- A manifest entry is a `PartEntry`: the file it names as a `PartFile` (`Path`, `Rows`, `Bytes`, `SHA256`,
  where `Rows` is always the file's row count), and `FirstRow` and `Rows`, the rows it selects.
  `PartEntry.Sliced` reports an entry that selects fewer rows than its file holds; only those are written
  with `first_row` and `file_rows`. `Manifest.Files` and `Metadata.Files` give each file once.
- State that belongs to a file (its handle, footer, page-index caches and digest check) is kept once per
  file and shared by its entries. An entry adds a row offset, and every place that assumes a row group
  starts at the file's first row, or uses a page's first and last key as an entry's, clips to the entry's rows.
- `OpenOptions.ManifestPath` names the manifest to open under the root. Empty means `manifest.json`. A manifest
  at another path is read as a file of the `Source`, not through a `ManifestReader`, which reads
  `manifest.json` only.
- `Plan.ProjectedBytes` counts a page extent once per entry when two entries of one file share it, as a scan
  reads it once for each.

Go writer:

- `Dataset.ReplaceSpans(ctx, spans, reps, st)` returns the manifest of the dataset with the rows of each key
  span replaced by the rows of the files `reps` names whose keys lie in that span. A writer that cuts its
  output into several part files passes them all, in key order: one file may hold rows of several spans, and
  the rows of one span may lie in several consecutive files. Empty `reps` leave the spans empty. It writes
  nothing: the caller stores the manifest.
- Every span selects a non-empty key range, and the spans ascend without overlapping. The files' paths are
  distinct, every row of every file lies in some span, and the last key of each file with rows is below the
  first key of the next file with rows, so that no group of equal keys is divided between two files
  (PART-8). Otherwise the request is invalid.
- A file may be one the manifest already names, as a content-addressed name is when the same rows replace
  the same span again, when every entry naming it lies wholly inside the spans together, so that the new
  entries are the file's only ones (PART-7), and the file's size, row count and, when both give one, digest
  agree with those entries; otherwise the request is invalid. Only these declared facts are compared: that
  the bytes under the path are the bytes the manifest listed is the caller's and the storage's guarantee
  (COMMIT-2), and without digests a changed file of the same size and row count is not detected.
- It reads each file's footer and the keys of its first and last rows, and finds the row at each cut by
  reading the key page there; it fails at a cut that divides a group of equal keys (PART-8), and at keys of
  one file read out of order (KEY-3). It opens the files one at a time. It does not read every key, so it does
  not prove that a file's rows are in key order between the keys it reads: a file that breaks key order is the
  writer's fault, refused by a read that decodes its pages (CHECK-2) and by validation at the profile level,
  and a caller that does not trust its writer validates the result before publishing it. It removes entries that are wholly replaced, and joins adjacent row ranges of one file
  into one entry only when their extensions are equal.
- The entries for each file carry its `Replacement.SHA256` as their `sha256` when it is set, unchecked
  against the file (PART-5). Entries kept from the dataset keep theirs.
- The result is revision 2 when an entry is sliced or a file is stamped revision 2, and the dataset's revision
  otherwise.

Java reader: reads sliced entries; it gains the row offset it needs to count inside a sliced file.

## Alternatives considered

- **Rewriting the touched parts.** Simple and needs no format change. The cost is in proportion to the part
  size, not the change.
- **A side index of visible ranges outside the manifest.** A reader given only the manifest returns rows the
  index hides, so two readers of one dataset disagree.
- **Per-row deletion marks plus added files.** This hides rows but does not say where the replacement rows
  belong in key order. A reader would rebuild the ordered list on every open.
- **Key ranges instead of row ranges.** A reader would have to find each range's rows on every open. Row
  ranges are found once, when the manifest is written, and make a count exact without a read.

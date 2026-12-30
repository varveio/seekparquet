# Changelog

All notable changes to the Go module `github.com/varveio/seekparquet/go`. The module follows semantic
versioning; while it is v0, minor versions may change the API.

## Unreleased

No format change and no change to the exported API.

### Changed

- Planning over a remote Source opens the parts it must check together, instead of one after another:
  `PlanRows` and `Plan` with columns, for every part holding a selected row, and so `FoldRows`; and `Plan`, for
  the parts its selections' ends lie in. Up to 64 parts are fetched at once, as `Verify` does, so each planning
  operation can hold that many open files and parts' ends (`ReadPolicy.MetadataPrefetchBytes` each) while it
  runs, and concurrent operations over different parts that much each. Parts are still checked in the order
  planning reaches them, so a fault that every read meets gives the error it did before. Under cancellation, or
  a read failure that comes and goes, a plan can fail on another part than it would have. A plan may open parts
  it does not come to check, more so when it fails; it closes them, and `ReadStats` counts them. Directories
  opened with `OpenDir`'s zero `ReadPolicy` still open one part at a time, and `FoldRows` with a
  `ValueBudgetBytes` still opens parts as its budget admits them. On the fake store of
  `TestReadBudgetsManyParts`, planning two columns over 16 unopened parts goes from 32 rounds to 4, and a fold
  of one column over them, checking keys, from 33 to 5, with the same requests.

- Requests that come at once to a part no read has checked, over a remote Source, share one fetch of it, where
  each plan or `Verify` opened it and read its end for itself. A request that is cancelled leaves the fetch to
  the others; it stops when no request is left. A failed fetch fails every request waiting for it, and a later
  request tries again. The first request to use a shared fetch once it has ended counts it in `ReadStats`.
  Requests that need the same key page index at once load it once too.

- `FoldRows` no longer looks at every part of the dataset for each of its row spans, and no request over a
  dataset without nested or repeated columns looks at every part to check its projection.

- `BuildListIndex` stops comparing the keys of a page once it has more directory changes than
  `MaxChangesPerPage`.

- Planning with columns reads a part's OffsetIndexes together when the read of the part's end did not hold them.

- `BuildListIndex` reads a part's head with its end: one round fewer on a Source without range batches.

## v0.5.0 (2026-12-12)

Changes since `go/v0.4.0`. No format change and no change to the exported API. It is a minor version, not a
patch, because the value decoder was rewritten and one check is stricter (a sliced entry on one key page,
below).

Reads format 1, draft revision 2 (on disk `format_version` 0, `draft_revision` 2), as well as draft revision 1,
as `go/v0.4.0` did.

Supports format_version 0, draft revisions 1 and 2; passed conformance 0.1.0-draft.7 (`content_sha256`
`e11da814336a82d9c0ddd380c52b98e6ab1204bbafdeed6f8d9969619298ddc1`); qualified reader, validator-structural,
validator-profile, validator-full, validator-digest: 2120 cases passed, 0 failed, 1 skipped (the case for
adapters without snapshots), with the optional `verify`, `planning` and `snapshots` capabilities.

### Changed

- Value pages decode into typed storage instead of a parquet-go value per row: a 64-bit word per row (a
  number's bits, or where a byte value lies in the page's or dictionary's bytes), the definition levels of a
  page with nulls, and the bytes. The API is unchanged, and so is what reads return. A decoded value takes 8
  bytes instead of 24; the `PageMemory` estimate still counts 24, so it is now conservative and refuses the
  same pages as before. A chunk a read keeps open for a later entry of its file also counts its dictionary's
  decoded values against the memory such chunks may hold. One result the documentation leaves unspecified
  changes: `ColumnView.Int64` and `Uint64` on an INT32 column read its number sign-extended on every page, as
  they did on plain pages, where on dictionary-encoded pages they read its 32 bits zero-extended. On the
  generated listing of `BenchmarkScanBatchesLongKeys`, a fold of one column over every row of an open dataset
  goes from 11.9 to 4.2 ns per row on one worker.

- `FoldRows` with `CheckKeys` decodes no key page when earlier reads of the `Dataset` checked every key of the
  rows it folds. A `Dataset` now records, per row group, that a read checked all of its selected keys, and that
  a read found its last key in order with the next row group's first (CHECK-2). It records nothing of a failed
  check and uses no index memory. On the generated listing of `BenchmarkScanBatchesLongKeys`, a fold of one
  column over every row of an open dataset goes from 60 to 12 ns per row on one worker.

- A read of a manifest in which some entry lacks key bounds checks a sliced entry whose rows lie on one key
  page against the key pages around it (CHECK-2), as any other page. Before, such an entry with key bounds of
  its own was not checked against its neighbors, though bounds order it only with entries that have them
  (PART-4).

- Faster batch scans of the key column. `Plan.Scan`, `Dataset.Scan`, `Plan.ScanParallel` and `FoldRows` with
  `CheckKeys` hand out a key page's rows together instead of stepping through them one at a time, and a key
  page whose bytes are all ASCII is accepted as UTF-8 (KEY-6) without checking each key. A worker of
  `ScanParallel` or `FoldRows` keeps its decoding buffers from one shard to the next. On the generated
  4,000,000-key listing of `BenchmarkScanBatchesLongKeys`, one worker: a keys-only scan 61 to 52 ns per row,
  a scan of three columns 102 to 84, and a fold of one column checking keys 71 to 60.

- Built with parquet-go 0.33.0. It refuses a DELTA_BYTE_ARRAY prefix length that exceeds the value before it,
  so a page with such lengths is refused as `invalid_parquet` where it was refused for exceeding the limit on a
  page's decoded bytes.

## v0.4.0 (2026-12-03)

Changes since `go/v0.3.0`. The first release that writes draft revision 2: from this tag on, draft revision 2
is no longer edited in place (VER-2). The API changes are breaking (`PartEntry` replaces `PartInfo`).

Reads format 1, draft revision 2 (on disk `format_version` 0, `draft_revision` 2), from
[proposal 0002](../spec/proposals/0002-row-range-entries.md), as well as draft revision 1. Revision 2 adds sliced
entries: a manifest entry may select a range of its file's rows (PART-6 to PART-8). `SupportedVersions` lists
both revisions, and the conformance adapter's hello does too.

Reads snapshots of a dataset ([proposal 0003](../spec/proposals/0003-snapshots.md)): a plain open follows the
root's `CURRENT` to its current snapshot.

Supports format_version 0, draft revisions 1 and 2; passed conformance 0.1.0-draft.7 (`content_sha256`
`e11da814336a82d9c0ddd380c52b98e6ab1204bbafdeed6f8d9969619298ddc1`); qualified reader, validator-structural,
validator-profile, validator-full, validator-digest: 2120 cases passed, 0 failed, 1 skipped (the case for
adapters without snapshots), with the optional `verify`, `planning` and `snapshots` capabilities.

### Added

- Sliced entries. A manifest entry is now a `PartEntry`: the file it names as a `PartFile` (`Path`, `Rows`,
  the file's row count, `Bytes` and `SHA256`), and the rows it selects, `FirstRow` to `FirstRow+Rows`, with its
  bounds and extensions. `PartEntry.Sliced` reports an entry that selects fewer rows than its file holds.
  `ParseManifest` reads `first_row` and `file_rows`, and accepts them on an entry of the whole file;
  `MarshalManifest` writes them on sliced entries only. `Manifest.Files` and `Metadata.Files` give each file
  once. A file several entries name is opened and checked once. `PartEntry` replaces `PartInfo`, whose `Path`,
  `Bytes` and `SHA256` are now under `File`; `write.PartWriter.Seal` returns a `PartEntry`.
- `OpenOptions.ManifestPath` and `ValidateOptions.ManifestPath` open or validate the manifest at a path under
  the root, with no pointer and no digest check; empty, with no `SnapshotDigest`, means the current snapshot.
  A `ManifestReader` reads `manifest.json` only.
- `Dataset.ReplaceSpans` returns the dataset's manifest with the rows of each key span replaced by the rows of
  part files in that span, each named by a `Replacement` with an optional digest it carries onto the file's
  entries. The files are in ascending key order and do not overlap: one file may hold rows of several spans,
  and the rows of one span may lie in several files, as a writer that cuts its output into several part
  files writes them. No files empties the spans. It reads the files' footers and key pages, one file open at a
  time, no value page, and writes nothing: store the result with `MarshalManifest`.
- Snapshots (§2.1). `OpenDataset`, `OpenDir`, `Validate` and `ValidateDir` with zero options open the
  current snapshot: they read the root's `CURRENT` once and open `manifests/<sha256>.json`, its bytes checked
  against the digest, or `manifest.json` when the `Source` reports that `CURRENT` does not exist. A `Dataset`
  keeps the snapshot it opened. `OpenOptions.SnapshotDigest` and `ValidateOptions.SnapshotDigest` open a
  snapshot by digest; a malformed digest, or a digest with `ManifestPath`, is `ErrInvalidRequest` before any
  I/O. `Metadata.ManifestSHA256` is the SHA-256 of the manifest opened, `manifest.json` included.
  `CurrentName` and `SnapshotPath` name the files. New refusal codes `CodeInvalidCurrent`,
  `CodeMissingManifest` and `CodeManifestMismatch`; none falls back to `manifest.json`. In a local directory,
  a `CURRENT` that is not a regular file is `invalid_current`; an error reading `CURRENT`'s bytes is the
  storage's, never a refusal.

### Changed

- An open with zero options reads the root's current snapshot, where `go/v0.3.0` read `manifest.json`, and
  costs one more request of the `Source` (the probe of `CURRENT`) on a root without `CURRENT`. A `Source` must
  report a missing file with an error that wraps `fs.ErrNotExist`, as before: any other error opening `CURRENT`
  fails the open.
- `local.Commit` documents that replacing the `manifest.json` of a root with snapshots breaks SNAPSHOT-7.

### Fixed

- Validation at the `digest` level counts in `Checked.Digests` the file whose digest did not match, as every
  completed comparison (VAL-2).

## v0.3.0 (2026-11-27)

Changes since `go/v0.2.0`. Implements format 1, draft revision 1 (on disk `format_version` 0,
`draft_revision` 1). Passes conformance revision `0.1.0-draft.5`, targets `reader`, `validator-structural`,
`validator-profile`, `validator-full` and `validator-digest`, with the optional `verify` and `planning`
capabilities. No format change. The API changes are breaking: the section below is the migration, in the
order to apply it.

### Breaking

- Removed, with what replaces them:
  - The named reductions: `Dataset.Aggregate`, `Dataset.AggregateRows`, `Reduction`, `AggregateOp`
    (`CountRows`, `Sum`, `Max`, `CountNulls`, `CountAbsent`), `AggregateOptions`, `AggregateResult` and
    `BatchFilter`. Reduce rows with `FoldRows` and a `Fold` of your own, filtering and widening in `Add`; the
    arithmetic, its overflow and the check of each column's annotation are the caller's. For key selections,
    call `Dataset.Plan`, then fold `Plan.InputRowSpans`. For a count with no value reads, call
    `Dataset.PlanRows` on one span with no columns, then `Plan.Count`; for a key-checked count, fold with no
    columns and `CheckKeys`.
  - `Dataset.Page`, `Page`, `PageQuery` and `PageEntry`. List a page with `Dataset.List` and a `Limit` one
    above the page size, keep the page, and continue with the `Cursor` of the last kept entry; an entry beyond
    the page means another follows. Count its common prefixes with `Dataset.PlanRows` and `Plan.Count`, or fold
    them with `FoldRows`, after checking that the query's `Cursor` and `End` do not cut into them.
  - `Plan.SelectRows` and `Plan.ScanValues`, now unexported. Read values by row position with `FoldRows`, or
    with `Plan.Scan` of a plan from `Dataset.PlanRows`.
  - `ListEntry.IsPrefix`: test `CommonPrefix != nil`.
  - `LimitOffsetIndexMemory`, with no replacement: `OffsetIndexMemory` is a cache budget, which no
    `*LimitError` names.
- Renamed, old to new:
  - `AggregateStatus` to `FoldStatus`: `AggregateUnknown` (the zero value), `AggregateExact`,
    `AggregateBudgetExceeded` and `AggregateUnpriced` to `FoldUnknown`, `FoldExact`, `FoldBudgetExceeded` and
    `FoldUnpriced`. `AggregateOverflow` has no counterpart.
  - `Required`, `Optional` and `Repeated` to `RepetitionRequired`, `RepetitionOptional` and
    `RepetitionRepeated`; `Millis`, `Micros` and `Nanos` to `TimeUnitMillis`, `TimeUnitMicros` and
    `TimeUnitNanos`. Their strings are unchanged.
  - `LogicalUnknown`, Parquet's NULL annotation, to `LogicalNull`; its string stays "NULL".
  - `Result` to `ValidationResult`, and its constants `Complete`, `Failed` and `Incomplete` to
    `ResultComplete`, `ResultFailed` and `ResultIncomplete`; `Report` to `ValidationReport`; `Level` to
    `ValidationLevel`, whose constants keep their names; `Checked` to `ValidationCounts`, while the field
    `LevelReport.Checked` keeps its name. Their strings, and so the output of the `seekparquet` command and
    of the conformance adapter, are unchanged.
  - `write.PartWriter.Size` to `write.PartWriter.EstimatedSize`.
- Changed signatures: `Dataset.Columns(ctx, part)` becomes `Dataset.Columns(ctx, part, st)`. `st` is reset on
  entry and receives the reads of the part's check when `Columns` is the first to touch the part, as every
  other read does; pass nil to discard.
- Changed meanings:
  - `FoldOptions.ValueBudgetBytes` is the value budget of `AggregateOptions`, except that zero is unlimited
    and a negative budget is `ErrInvalidRequest`: replace -1 with 0, and skip a fold that may do no value I/O.
  - `Column.Logical` reports `LogicalUnrecognized` for an annotation the reader cannot describe, where it
    reported `LogicalNone`, as if unannotated.
  - A negative worker count given to `Plan.ScanParallel` is `ErrInvalidRequest` before any I/O, instead of
    selecting one worker, and so is a negative `FoldOptions.Workers`, where `AggregateOptions.Workers` selected
    one. Zero selects one worker in both.
  - `Validate`, `ValidateDir` and `ParseManifest` refuse a negative `Limits` field with `ErrInvalidRequest`
    before any read, as opening a dataset does, instead of taking its default. An unknown validation level is
    `ErrInvalidRequest` too. `ValidateDir` checks its options before it opens the directory, so a refused
    option is reported even for a directory that cannot be opened.
  - `local.WriteDir` refuses a negative `DatasetOptions.PartBytes` instead of taking the default.

### Added

- `FoldRows` reduces established row spans with a caller's accumulator, a `Fold` of `Columns`, `New`, `Add`
  and `Merge`, with `FoldOptions` and one `FoldResult` per span. A value budget admits each span's value work
  whole, and `CheckKeys` checks every selected key. Each worker folds into its own accumulators, merged after
  the scan.
- `LogicalUnrecognized` is the `Column.Logical` kind of an annotation the reader cannot describe: a logical
  type it does not know, a TIME or TIMESTAMP of a unit it does not know, or a converted type with no logical
  type (INTERVAL, or one it does not know). Such a column is still read by its physical type.
- `FoldStatus.String` returns a status's name, such as "exact" or "budget_exceeded".

### Changed

- `Dataset.BuildListIndex` waits for a build in progress on a channel with its context instead of polling
  every 10 ms.
- A scan decompresses zstd data pages with a decoder of its own scratch (one per projected column, and one
  for a batch scan's key walk) instead of one decoder shared by the process, whose every decode passed
  through a single channel. Dictionary pages and other reads without scratch keep the shared decoder.
  Scans of more than about four workers no longer queue on it: on a dataset of 57.9M rows in 184 row
  groups, 18 workers scan three value columns in 0.37 s instead of 0.65 s. On the same dataset and workers,
  a key-checked reduction takes 0.67 s instead of 0.85 s: it was measured with `Aggregate` and `CheckKeys`,
  removed in this release, whose scan of keys and values is the one `FoldRows` with `CheckKeys` uses. One to
  four workers are unchanged.

## v0.2.0 (2026-11-15)

Changes since `go/v0.1.0`. Implements format 1, draft revision 1 (on disk `format_version` 0,
`draft_revision` 1). Passes conformance revision `0.1.0-draft.5`, targets `reader`, `validator-structural`,
`validator-profile`, `validator-full` and `validator-digest`, with the optional `verify` and `planning`
capabilities. No format change. The first release that writes files of draft revision 1, so that revision is
no longer edited in place ([VER-2](../spec/format-1.md#ver-2)).

### Breaking

- The read API is redesigned, with no deprecated aliases:
  - `Range`, `KeyRange` and `PrefixRange` become `Span` (with `KeySpan` and `PrefixSpan`), `Selection` (a
    span and a row cursor) and `Query` (a selection, an `int64` `Limit` and `Columns`).
  - `Dataset.Range` becomes `Dataset.Rows`; `List` becomes `ListQuery`, `Entry` `ListEntry`, `Options`
    `OpenOptions`.
  - Every read takes a `*ReadStats` argument, reset on entry and filled on every exit; pass nil to discard.
  - `Value` is an opaque type with typed accessors, `Kind`, `IsNull`, `Absent` and `Clone`; an absent value is
    not null. No parquet-go type remains in the read API.
  - `Code` and `CodeOf` become `RefusalCode` and `RefusalCodeOf`; `UnsupportedError.Code` is an
    `UnsupportedCode`. Limit failures are `*LimitError` (limit name, value, maximum), wrapping
    `ErrLimitExceeded`.
- A negative `Limits` field is `ErrInvalidRequest` at open instead of taking the default.
- Opening reads and checks the manifest only. A part is opened and checked the first time a read touches it
  ([CHECK-1](../spec/format-1.md#check-1)), so a part's refusal comes from that read, and the part stays
  refused. A custom `Source` must stay usable until `Close`.
- `Options.VerifyOnOpen` is removed: call `Dataset.Verify` after opening.

### Added

- Reads: `Dataset.Get` for one key group, bounded by `Limits.GetRows`; `Dataset.Scan` with borrowed `Batch`es
  and `ColumnView`s, and `Stop`; `ListEntry.Exact`, the row stored at a common prefix's own key (LIST-8);
  `Dataset.Columns`, a part's typed columns (`Column` with `Kind`, `Repetition` and `Logical`).
- Planning: `Dataset.Plan` and `Plan` (`Count`, `ProjectedBytes`, `Columns`, `Scan`, `Split`), and
  `Plan.ScanParallel`, a queued scan of shards on several goroutines.
- Row positions: `RowPosition`, `RowSpan`, `ListEntry.Rows`, `Dataset.PlanRows`, `Plan.InputRowSpans`,
  `Plan.SelectRows`, `Plan.ScanValues` and `ValueBatch`, to count listed spans without storage reads and read
  values by position.
- Aggregation: `Dataset.Aggregate` and `AggregateRows` with `Reduction`s (`CountRows`, `Sum`, `Max`,
  `CountNulls`, `CountAbsent`), exactness statuses, value budgets and a `BatchFilter`; `Dataset.Page`, a
  listing page with aggregates for each complete common prefix.
- Cursor tokens: `Cursor.Encode`, `ParseCursor` and `MaxCursorToken` implement the stable
  [cursor token, version 1](../spec/cursor-token-1.md); `RowCursor` and `PrefixCursor` build cursors.
- `Dataset.Verify` checks every part, row-group first key page and part end now (CHECK-3).
- `Dataset.BuildListIndex`, an optional bounded index for `/` listings (`ListIndexOptions`,
  `ListIndexStats`).
- Remote storage: the optional `ManifestReader`, `SizedSource` and `RangeReader` capabilities (with
  `BatchError`, `MaxReadRanges`, `MaxReadBatchBytes`), `ErrObjectChanged`, `ErrObjectTooLarge`,
  `SizeMismatchError` and `Metadata.ManifestIdentity`; `OpenOptions.Read`, a `ReadPolicy` with
  `MetadataPrefetchBytes` and `DisableSpeculation`. A size mismatch is refused `part_mismatch`, a missing
  object `missing_part`; a broken pin stays an environment error.
- `ListQuery.ReadAhead`: over a non-local Source, a listing predicts and reads ahead the key pages and key
  page indexes it needs next, across row groups, and routes forward seeks by those indexes. Zero selects
  adaptive prediction; zero-policy `OpenDir` reads on demand. Results are the same with or without it.
- `ReadStats` counts key and value pages decoded, keys, row groups, index loads, seeks, prefix skips, list
  index skips and declines, logical source reads and bytes, read-ahead, batching and metadata reuse.
- Limits: `PageMemory`, `OffsetIndexMemory`, `PageIndexCacheMemory` and `GetRows`; the fixed capacities
  `LimitManifestNesting` (512) and `LimitDatasetRows` (2^63-1).
- Writing: package `write` (`NewPart`, `PartWriter` with `WriteRows`, `WritePage` and `Seal`) enforces the
  profile; package `local` (`WriteDir`, `PublishPart`, `Commit`) publishes durably in a local directory.
- Manifests: `Manifest`, `ParseManifest`, `MarshalManifest` and `PartInfo.Extensions`; `InspectFooter` and
  `InspectKeyPages`; the constants `Format`, `FormatVersion`, `DraftRevision`, `ManifestName` and the stamp
  keys.
- Validation at the four levels of §8: `Validate`, `ValidateDir`, `ValidateOptions`, `Level` and `Report`,
  `CodeDigestMismatch`, and the command `seekparquet validate [--level LEVEL] [--json] DIR`.

### Changed

- A part's first touch reads its end in one tail read (2 MiB; 64 KiB through `OpenDir`), with a 4-byte read
  of its head only when the part is larger, and keeps the page-index bytes it holds. A page or dictionary that
  an OffsetIndex locates is read in one request of exactly its extent, and a projected chunk's checked
  OffsetIndex is kept for later requests.

### Fixed

- Malformed pages that were read wrongly, or crashed the process, are `invalid_parquet`: a non-Boolean page
  labeled RLE; a PLAIN `BYTE_ARRAY` value overrunning its page; an RLE or bit-packed run whose value does not
  fit its width, or that holds more values than the page; a definition level above 1; unchecked V2
  repetition-level bytes, `REQUIRED` definition-level bytes or `num_nulls`; a chunk without an OffsetIndex
  holding a page of no rows or past its row group; delta lengths that do not cover exactly their bytes; a
  `DELTA_BINARY_PACKED` miniblock above 32 bits in an INT32 stream; a payload holding more values than its
  header declares; a `FIXED_LEN_BYTE_ARRAY` page that is not a whole number of values. A column chunk whose
  metadata names another path or type than its schema leaf is `invalid_footer`.
- Every CRC a page header carries is checked, a zero CRC included.
- A page whose OffsetIndex entry disagrees with its header's rows is refused for RG-3, not reported as a limit.
- Valid files that were refused are read: a dictionary-encoded page of only nulls with no index bytes; a
  `sorting_columns` entry after the first that names no column; row-group ordinals that differ from the row
  groups' positions.
- A manifest nested deeper than 512 is a limit, not unbounded recursion.
- A request started while `Close` waits fails with `ErrClosed` instead of waiting behind it, which could hang
  a request made inside a callback.

## v0.1.0 (2026-11-08)

First public version. Implements format 1 draft revision 1; passes conformance revision `0.1.0-draft.4`.

- Reads SeekParquet format 1, draft revision 1 (`format_version` 0, `draft_revision` 1).
- One public package. `OpenDataset` opens a dataset through a `Source`; `OpenDir` opens a local
  directory through an `os.Root`, refusing anything but regular files without blocking on them.
  `Dataset` serves `Range`, `List`, `Metadata` and `Close`.
- The manifest's `key` declaration names the key column and whether keys are unique; the footer stamps
  must match it, and `Metadata.Key` exposes it. Equal keys form groups in producer file order that never
  cross parts, on every open path. `KeyRange` looks up a whole group.
- One pagination contract: `Range.Cursor` and `List.Cursor`, built by `Row.Cursor()` and
  `Entry.Cursor()`. A row cursor is a key and its `Row.Offset` in its group; a listing may also continue
  after a common prefix. Resuming inside a large group seeks through the OffsetIndex row positions, so a
  page costs a few page reads however deep its cursor lies.
- `Range` (optional prefix, inclusive or exclusive start, exclusive end) and `List` (single-byte
  delimiter, end) share one traversal, which counts offsets once.
- Projection of top-level non-repeated columns with absent distinct from null; nested and repeated
  columns rejected as unsupported.
- Refusal codes from `spec/refusal-codes.json` with structured locations; invalid requests and
  unsupported features reported as distinct error types.
- Opening checks CHECK-1 only, reading the manifest and the footers; reads are routed by the manifest's
  part bounds and lazily decoded row-group first keys. `Options.VerifyOnOpen` checks every row group's
  first key page and each part's last on open.
- `Limits` bounds every size a file declares (manifest, footer, page index, page header, page, value
  count, retained index memory) before allocation. Thrift metadata is walked with a bounded decoder,
  nesting depth included, before it is decoded. Pages are located and decoded by the reader itself: a
  page must decompress to exactly its declared size (decompression stops beyond it), the counts its
  encodings declare are checked against its header, and its decoded size against `Limits.PageBytes`.
  Exceeding a limit is `ErrLimitExceeded`.
- A conformance adapter (`internal/cmd/conformance`) for the reader target.

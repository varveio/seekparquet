# Specification changelog

Format 1 is a draft. Draft revision 1 was released on 2026-11-15 by `go/v0.2.0`, the first implementation
release that writes its files ([VER-2](format-1.md#ver-2)); from then on, a change to which files are valid,
what a query returns or the required refusal classifications needs a new draft revision. No specification
tag has been cut.

## Protocol documents

- [cursor-token-1.md](cursor-token-1.md) adds version 1 of the cursor token (`spc1.r.<key>.<offset>`,
  `spc1.p.<prefix>`), a canonical text encoding of PAGE-1 cursors for protocols, with golden vectors in
  `conformance/vectors/`. The `spc1` encoding is stable: version 1 is fixed; a different encoding gets a
  new prefix. It affects no valid file and no query result, and needs no draft revision.

## Draft revision 2 (released 2026-12-03)

Draft revision 2 is [proposal 0002](proposals/0002-row-range-entries.md), row-range entries, and
[proposal 0003](proposals/0003-snapshots.md), snapshots of a dataset. Files with sliced entries carry
`format_version` 0, `draft_revision` 2. It is a superset of draft revision 1 (VER-3).
First released by `go/v0.4.0`, which writes it and passes conformance revision `0.1.0-draft.7` (VER-2).

- §3.3: a part entry may carry `first_row` and `file_rows` and so select a contiguous range of its file's
  rows (a **sliced entry**); its `rows`, bounds and `sha256` then describe the selected rows, the file's
  size and the file's digest. Under draft revision 1 the two members stay undefined (MAN-3). MAN-6 covers
  them. The rows of a dataset are the selected rows of its entries; LAYOUT-1 and §4 say so.
- PART-1: paths are unique among entries that are not sliced; sliced entries may repeat a path, which no
  entry that is not sliced may name. PART-6 (both members, the range within the file), PART-7 (entries of
  one file agree on `bytes`, `file_rows` and `sha256`, and select ascending, disjoint ranges) and PART-8 (a
  range does not divide a group of equal keys) are new. PART-6 and PART-7 are `invalid_manifest` on open;
  PART-8 and a sliced entry's bounds are `bounds_mismatch`. PART-3, PART-4, KEY-3 and KEY-7 speak of entries.
- STAMP-2: a draft revision 2 manifest accepts parts stamped draft revision 1 or 2.
- CHECK-1 checks a file once, however many entries name it, and compares its footer row count with
  `file_rows` for a sliced entry. CHECK-2 checks a sliced entry's bounds and PART-8 with the keys at its
  ends, and orders consecutive entries by their selected keys. Profile validation checks every entry's
  bounds and PART-8.
- VER-3: draft revision 2 is draft revision 1 plus sliced entries; a writer SHOULD write draft revision 1
  when no entry is sliced. No draft revision 1 file becomes invalid and no query result changes for a
  manifest without sliced entries. Sliced entries add no refusal code.
- VAL-2 and the §8 `digest` row: the digest level compares each part file's `sha256` once, however many
  entries name the file, and counts files (the protocol's `checked`). PART-8: profile validation must refuse a
  cut inside a group of equal keys; an explicit verification (CHECK-3) may. Editorial: no valid file, query
  result or refusal changes.
- §2.1, new: a dataset root may hold later snapshots, each an immutable manifest at
  `manifests/<sha256>.json` named by the SHA-256 of its bytes, and a file `CURRENT` that holds the current
  snapshot's digest and a line feed (SNAPSHOT-1, SNAPSHOT-2). `manifest.json` is the first snapshot and is kept,
  with its parts, for the root's lifetime (SNAPSHOT-7). A reader that implements snapshots reads `CURRENT` once
  per open, checks the digest, and never falls back to `manifest.json` (SNAPSHOT-3); it may open a snapshot by
  digest (SNAPSHOT-4). A reader that does not reads `manifest.json`. LAYOUT-1 says which snapshot a reader
  reads. Snapshots add no manifest member and no stamp: snapshot discovery is a reader capability.
- §4: COMMIT-1 speaks of `manifest.json`, and COMMIT-3 no longer leaves several versions outside the draft.
  SNAPSHOT-5 (install a snapshot atomically without replacing a file, then replace `CURRENT` atomically, with
  ordered visibility), SNAPSHOT-6 (a publication expects no `CURRENT` or one digest, compared and replaced in
  one step), SNAPSHOT-7 and SNAPSHOT-8 (removal is optional and coordinated, and a part goes only after every
  manifest that names it is durably removed) are new.
- Three refusal codes, all detected on open: `invalid_current`, `missing_manifest` and `manifest_mismatch`. A
  reader that does not implement snapshots never reports them.
- The conformance suite moves to revision `0.1.0-draft.7` (`conformance/suite.json`, pinned in
  `spec/status.json`), to be tagged `conformance/v0.1.0-draft.7` through the release process (RELEASING.md).
  It covers draft revision 2 with sliced-entry datasets and faults; draft revision 2 is optional for an
  implementation, which otherwise must refuse those datasets with `unsupported_version`. It covers snapshots
  with roots whose cases require the optional reader capability `snapshots`, and one case, for adapters
  without it, that reads the first snapshot. `spec/status.json` records draft revision 2.

## Draft revision 1 (released 2026-11-15)

First public draft of format 1. Files carry `format_version` 0, `draft_revision` 1. First released by
`go/v0.2.0`, which writes it and passes conformance revision `0.1.0-draft.5` (VER-2).

An editorial change at release: MAN-3 drops its last sentence ("Unreleased draft revision 1 is edited in
place."), which VER-2 already states. No rule changes.

- MAN-8 requires the exact key column name and a uniqueness boolean in the manifest.
- STAMP-1/STAMP-2 require matching, exactly-once key column and canonical uniqueness stamps.
- KEY-1/KEY-3/KEY-7 and PART-4 allow repeated-key groups in file order, confined to one part.
- ROUTE-1 preserves the earliest matching row group and page; RG-5/RG-6 bounds rules are unchanged.
- RANGE-1, LIST-3/LIST-4, PAGE-1/PAGE-2 and LIST-6 define whole-group filtering, group lookups,
  and pagination within groups using tagged row-offset or prefix cursors.
- The tagged cursor is the only pagination contract: the listing byte floor (`after` as bytes) and the
  `continuation` flag are removed. A row cursor `(k, n)` admits rows after that position; offsets count
  the complete stored group before filtering, an offset beyond the group skips it, and a nonzero offset
  in unique mode is allowed. A prefix cursor `c` admits keys after `c` that do not begin with `c`, and is
  valid for listing only; on a range it is an invalid request (QUERY-1).
- §6.3 defines candidate rows by the cursor; LIST-5 now states that a common prefix appears exactly when a
  candidate key rolls up to it (the continuation suppression rule is gone); LIST-6 follows from the prefix
  cursor.
- LIST-8: a common prefix carries its exact row, the first candidate row that rolls up to it when that row's
  key is the prefix itself, with its offset and projected values. No change to valid files.
- VAL-1 states that levels requiring an incomplete level are incomplete, and that digest validation reads
  the listed part bytes without opening them as Parquet.
- RG-2 names the key column by `key.column`; KEY-7 says a group never spans parts, as PART-4 does.
- CHECK-2 and profile validation apply the declared ordering mode over decoded rows and every row,
  respectively. Existing refusal codes cover all new faults; no new code is needed.
- The snapshot holds live records, possibly several per key; producer-defined columns carry any
  version, position, identity or direction semantics.

### Pre-release compatibility pass ([proposal 0001](proposals/0001-prerelease-compatibility-pass.md))

- Classification rulings (#37, #38): ENC-1 classifies unknown numeric encodings/codecs only when needed;
  ENC-1/RG-6 ignore unused repetition encoding and boundary order values while retaining required fields.
  STAMP-2 accepts valueless non-stamp metadata and refuses valueless listed stamps as `stamp_mismatch`.
  CHECK-5/RG-7 distinguish undecodable indexed headers and index disagreement from intrinsic header
  corruption, with explicit precedence. CHECK-1 requires recognized leaf annotation restrictions at first
  touch, including unprojected leaves, with COL-3 fallback for unknown alternatives. These explicit validity
  and classification rules use the Parquet revision pinned in 0001. Draft revision 1, then unreleased, was
  edited in place (VER-2), with no version bump. Proposal 0001 is accepted: Go, Java and the Python tools implement
  it, and the shared suite pins it.

- §3.3, §3.4, MAN-3, EXT-1 to EXT-5: each part MAY carry an `extensions` object, with the same schema as the
  top-level one (`$defs/extensions` in the schema). Readers ignore unknown namespaces and members (EXT-3);
  extension metadata never changes validity, query results, required checks or core members (EXT-1); unusable
  accelerator metadata disables the accelerator and never refuses valid data (EXT-3); the JSON rules still
  apply inside extensions (EXT-4); the namespace `seekparquet` is reserved for accelerators the specification
  documents, of which there are none yet (EXT-5). The core manifest stays closed. Manifests with per-part
  extensions become valid; no valid file becomes invalid and no query result changes.
- ENC-1: `LZ4_RAW` joins the required codec baseline, and is distinct from the deprecated `LZ4`. `BROTLI` stays
  valid and outside the baseline (`unsupported_encoding`, never a refusal). An unsupported codec in a column a
  request does not need must not prevent that request. The open question is closed. No file changes validity;
  a reader without `LZ4_RAW` no longer conforms.
- CHECK-1, FILE-2: one classification of a part's length and magic when a reader first touches it: shorter
  than 12 bytes is `invalid_footer`; otherwise `PARE` at either end is `unsupported_encryption`; otherwise
  anything but `PAR1` at either end is `invalid_footer`. FILE-2 now requires `unsupported_encryption` for an
  encryption magic or footer-declared encryption. No file changes validity.
- CHECK-5, §11: a limit of the reader's resources is not a refusal of the data. CHECK-6: a reader never
  combines bytes of two versions of a part, such as cached metadata with a same-sized replacement; the
  storage layer provides a stable version of each object, a reader may rely on that guarantee without a
  probe, a reported change of a part is a storage error, and of an accelerator-only object disables the
  accelerator (EXT-3).
- §6.1: streaming operations without a result limit are outside QUERY-1's paginated interface; their output
  follows the range semantics and they keep every check. QUERY-1 is unchanged.
- VER-2 and the README state when in-place editing of draft revision 1 ends: at its first release, the first
  specification tag or the first implementation release that writes files of this draft for others to read.
  No version number changes. VER-2 and the README name the required refusal classifications among what a
  post-release change may not alter in place, as RELEASING.md does.
- The conformance suite moves to revision `0.1.0-draft.5` (`conformance/suite.json`, pinned in
  `spec/status.json`), to be tagged `conformance/v0.1.0-draft.5` through the release process (RELEASING.md).
  This is the suite's own revision; `format_version` 0 and `draft_revision` 1 are unchanged.

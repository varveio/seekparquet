# 0003: Snapshots of a dataset

- **Status:** accepted
- **Author(s):** SeekParquet maintainers
- **Affects:** valid files / query results / refusal codes

This change joins draft revision 2, which is unreleased. It adds no manifest member and no stamp: manifests
and parts keep `format_version` 0 and `draft_revision` 1 or 2.

## Problem

A manifest is one immutable snapshot, and COMMIT-3 leaves "replacing a dataset, keeping several versions, and
deleting parts" outside the draft. Since draft revision 2 a new snapshot can reuse the files of an older one:
a writer writes new part files and a complete new manifest whose entries select row ranges of the older parts
beside the new ones. Nothing says where that manifest goes or which manifest is current.

Example. A dataset root holds `manifest.json` and `data/part-00000.parquet`. A writer replaces the rows under
one prefix: it writes `data/part-00001.parquet` and a new manifest that selects two ranges of the first part
around the new one. It cannot replace `manifest.json`, since readers may be reading it, so it stores the new
manifest under a name of its choosing and records that name in a catalog of its own. A reader that knows the
catalog opens the new snapshot. Any other reader opens the root, reads `manifest.json`, and returns the old
snapshot without any sign that a newer one exists.

What is missing is a way for the dataset root itself to say which manifest is current, without rewriting a
published file other than one small pointer.

## Proposal

A dataset root may hold several manifests, each immutable and named by the SHA-256 of its bytes, and one small
file, `CURRENT`, that names the current one. `manifest.json` stays the first snapshot and is never rewritten.
Replacing `CURRENT` is the only mutation the format allows.

The new requirements use the prefix SNAPSHOT and go in a new §2.1, *Snapshots of a dataset*. LAYOUT-1, COMMIT-1,
COMMIT-3 and VER-3 change, and §10 gains three refusal codes. "Version" keeps its one meaning in the
specification, the format's (§9).

### Layout (§2, new §2.1)

- [LAYOUT-1, changed] The manifest is the commit. A dataset root without `manifest.json` holds no dataset. A
  dataset consists of exactly the rows its current snapshot's part entries select, in that manifest's order
  (§3.3). A reader that implements snapshots reads the current snapshot (SNAPSHOT-3); a reader that does not
  reads `manifest.json`, the first snapshot. Other files under the root are not part of the dataset and
  readers MUST ignore them.
- [SNAPSHOT-1] A **snapshot** of a dataset is a manifest kept under its root. `manifest.json` is the first
  snapshot. A later snapshot is the file `manifests/<digest>.json`, where `<digest>` is the lowercase
  hexadecimal SHA-256 of the file's exact bytes. Every snapshot is a complete manifest under §3. Part paths in
  every snapshot are relative to the dataset root (LAYOUT-2), never to `manifests/`, and PART-1 confines them to
  the root as it does for `manifest.json`. A writer MUST NOT name `manifest.json`, `CURRENT` or a path under
  `manifests/` as a part.
- [SNAPSHOT-2] The file `CURRENT` in the dataset root names the current snapshot. It holds exactly 65 bytes:
  the 64 lowercase hexadecimal digits of a later snapshot's digest and a line feed (U+000A), nothing else. It
  names the snapshot `manifests/<digest>.json`. Without `CURRENT`, the current snapshot is `manifest.json`. A
  writer MUST NOT remove `CURRENT` once it has written it; to make the first snapshot current again it stores a
  copy of `manifest.json` under its digest and names that.

### Readers

Snapshot discovery is a capability of a reader, not of a manifest: a reader MAY implement it, and the version
pair of a manifest (VER-1) cannot announce it, since the pointer is read before any manifest.

- [SNAPSHOT-3] A reader that implements snapshots opens a dataset at its current snapshot. It reads `CURRENT`
  once. When `CURRENT` does not exist, it opens `manifest.json`, as today. Otherwise it opens the snapshot that
  `CURRENT` names and checks that the SHA-256 of the bytes it read is the digest in the name. A `CURRENT` that
  is not exactly as SNAPSHOT-2 says is refused (`invalid_current`); so is a snapshot that does not exist
  (`missing_manifest`), and one whose bytes do not hash to its name (`manifest_mismatch`). A reader MUST NOT
  fall back to `manifest.json` after any of these, nor after a failure to read `CURRENT` from storage, which
  is an error of the environment (§10): only a definite absence of `CURRENT` selects `manifest.json`. The
  reader then uses that manifest, as read and checked, for as long as the dataset stays open: it MUST NOT read
  `CURRENT` again to serve a request. To see a newer snapshot, a caller opens the dataset again. A reader MAY
  rely on SNAPSHOT-7 and need not check that `manifest.json` exists when `CURRENT` does.
- [SNAPSHOT-4] A reader that implements snapshots MAY also open one snapshot named by its digest. It opens
  `manifests/<digest>.json` without reading `CURRENT`, checks it as SNAPSHOT-3 does, with the same refusals,
  and keeps it as SNAPSHOT-3 keeps the current one. A digest that is not 64 lowercase hexadecimal digits is an
  invalid request, not a refusal. The first snapshot's digest ordinarily names no file: unless a writer stored
  a copy under it (SNAPSHOT-2), opening it by digest is `missing_manifest`, and the first snapshot is opened as
  `manifest.json`.

A reader that does not implement snapshots reads `manifest.json` and ignores `CURRENT` and `manifests/`
(LAYOUT-1). It returns the first snapshot, a complete and valid snapshot that may be old, when it supports that
manifest's version pair.

### Writers (§4)

- [COMMIT-1, changed] A writer MUST make every part durable, complete and immutable before it publishes the
  manifest that lists it, and MUST publish `manifest.json` atomically (for example by an atomic rename, or a
  conditional write of the whole object), so that a reader observes either no manifest or a complete one. A
  later snapshot is published by SNAPSHOT-5.
- [COMMIT-3, changed] A snapshot describes one immutable dataset. A dataset changes only by publishing a new
  snapshot (SNAPSHOT-5); no published manifest or part is rewritten (COMMIT-2).
- [SNAPSHOT-5] A writer publishes a later snapshot in this order. First, every part it names is durable,
  complete and immutable (COMMIT-1). Second, the manifest is installed at `manifests/<digest>.json` atomically
  and complete, never replacing a file already there: on a file system, a complete temporary file made durable,
  installed under the final name by an operation that fails when the name exists, and the directory entry made
  durable; on an object store, a write of the whole object that is conditional on its absence. A reader that
  opens a snapshot by digest therefore never observes a partial manifest. A file already at that name is reused
  only when the SHA-256 of its bytes is the name. Third, `CURRENT` is replaced atomically, so that a reader
  observes the old `CURRENT` or the new one and never a partial one: on a file system, a complete temporary
  file made durable, renamed over `CURRENT`, and the directory made durable; on an object store, a replacement
  of the whole object, which the store MUST make atomic. The storage MUST also make these writes visible in
  this order: wherever a reader can read `manifests/<digest>.json`, through `CURRENT` or by digest, it can read
  every part that manifest names, and wherever it can read `CURRENT` naming `B`, it can read `B`.
- [SNAPSHOT-6] Each publication states what it expects `CURRENT` to be: absent, or naming one digest. These are
  different expectations: after a return to the first snapshot, `CURRENT` names a copy of `manifest.json`, and
  a writer that expected no `CURRENT` loses its comparison. A writer MUST NOT replace `CURRENT` unless it is
  as the writer expects, and the comparison and the replacement MUST be one step with respect to every other
  writer: a conditional creation for the first `CURRENT` and a conditional replacement after it, or an
  exclusion between writers that covers both the comparison and the replacement. Reading `CURRENT` and then
  writing it unconditionally does not meet this rule. A host program that keeps a catalog as the authority, and
  `CURRENT` as its published copy, replaces `CURRENT` only after the catalog commits a snapshot and gives its
  writes of `CURRENT` the order of its commits, during publication and recovery alike; serializing commits
  alone does not order those writes. A reader may then observe `CURRENT` one snapshot behind the catalog, after
  a crash between the two, but never naming a snapshot that is not durable.
- [SNAPSHOT-7] `manifest.json` and every part it names are kept for the lifetime of the dataset root. Readers
  MAY rely on this.
- [SNAPSHOT-8] Keeping every snapshot conforms, and is the simple policy when readers are not tracked. A writer
  that removes snapshots MUST keep the snapshot `CURRENT` names, every snapshot a reader may still be reading
  (a reader that has read `CURRENT` included; how it knows which those are is its own business, as for
  COMMIT-2), and every part a remaining manifest names; it MUST coordinate removal with publication
  (SNAPSHOT-5, SNAPSHOT-6) and with opens by digest; and it MUST remove a part only after the removal of every
  manifest that names it is durable. A replacement of `CURRENT` whose directory was not made durable does not
  yet allow the previous snapshot to be removed.

### Versions (§9)

- [VER-3, changed] Draft revision 2 adds sliced entries (§3.3, PART-6 to PART-8, proposal 0002), the stamps
  they accept (STAMP-2), and snapshots of a dataset (§2.1, SNAPSHOT-1 to SNAPSHOT-8, proposal 0003), and is
  otherwise draft revision 1. Snapshots add nothing to a manifest or a part file: a manifest at any supported
  pair may be a snapshot, and a writer SHOULD still write draft revision 1 when no entry is sliced. Snapshot
  discovery is a reader capability, not a version pair.

### Refusal codes (§10, `refusal-codes.json`)

| Code | Meaning | Requirements | Detect |
|---|---|---|---|
| `invalid_current` | `CURRENT` is not 64 lowercase hexadecimal digits and a line feed. | SNAPSHOT-2, SNAPSHOT-3 | open |
| `missing_manifest` | The snapshot that `CURRENT` names, or that a reader was asked to open by digest, does not exist. | SNAPSHOT-3, SNAPSHOT-4 | open |
| `manifest_mismatch` | The SHA-256 of a snapshot's bytes differs from the digest in its name. | SNAPSHOT-1, SNAPSHOT-3 | open |

`no_manifest` keeps its meaning: a root with neither `CURRENT` nor `manifest.json`.

## Compatibility

- The manifest schema does not change, nor does any part file rule. `manifest.schema.json` is unchanged.
- Compatibility is per root. A root without `CURRENT` reads as today, with the same rows. A root that already
  holds a file named `CURRENT`, or whose manifest names `CURRENT` or a path under `manifests/` as a part, was
  valid and cannot adopt snapshots in place: a reader that implements snapshots refuses the first, most likely
  as `invalid_current`, and SNAPSHOT-1 forbids the second. Such a root needs a new root to gain snapshots.
- A reader that does not implement snapshots reads the first snapshot without refusing. That is the cost of
  keeping `manifest.json` immutable, and the reason SNAPSHOT-7 keeps it readable.
- Because `manifest.json` is kept (SNAPSHOT-7), the parts it names are never removed, whatever later snapshots
  replace. A writer that must reclaim that space writes a new dataset root.
- Draft revision 2 is unreleased, so this change joins it (VER-2 protects released revision 1 only). No new
  version pair, no new stamp. `spec/status.json` keeps `draft_revision` 2 and pins a new conformance revision.
  `spec/CHANGELOG.md` gains entries under *Draft revision 2 (unreleased)*.

## Conformance

A new optional reader capability, `snapshots`, and an optional `snapshot` member on every request, naming the
snapshot to open by digest (SNAPSHOT-4); without it, the request reads the current snapshot. Datasets and cases:

- valid: a root with `manifest.json`, two later snapshots, and `CURRENT` naming one of them, read through the
  pointer, with that snapshot's rows; a root with a later snapshot and no `CURRENT`, with the first snapshot's
  rows; a later snapshot whose entries are sliced entries of first-snapshot parts.
- valid, part paths: decoy Parquet files under `manifests/data/` at the paths the current snapshot names under
  `data/`, so that resolving against `manifests/` fails.
- valid, open by digest: the root above opened at the snapshot that `CURRENT` does not name, and at the one it
  names.
- valid, a reader without snapshots: the root with `CURRENT`, for an adapter that does not claim `snapshots`,
  has the first snapshot's rows (LAYOUT-1).
- invalid, refused on open: `CURRENT` with uppercase digits, without its line feed, with a carriage return
  before it, with 63 or 65 digits, empty, and with a byte after the line feed (`invalid_current`); `CURRENT`
  naming a snapshot that does not exist (`missing_manifest`); a snapshot whose bytes are not those its name
  hashes, one with a byte changed and one with a line feed added (`manifest_mismatch`); and the missing and
  mismatched snapshots reached by digest. In each, a valid `manifest.json` is present, so that a reader that
  falls back to it fails the case.
- invalid request: a malformed digest.

## Implementation plan

Go reader:

- `OpenDataset`, `OpenDir`, `Validate` and `ValidateDir` with zero options open the current snapshot
  (SNAPSHOT-3), reading `CURRENT` once through `Source.Open`; a root without `CURRENT` costs that one probe.
  `OpenOptions.SnapshotDigest` and `ValidateOptions.SnapshotDigest` open a snapshot by digest (SNAPSHOT-4). An
  explicit `ManifestPath` keeps its meaning, the file at that path with no pointer and no digest check, and is
  how a caller pins `manifest.json`. A malformed digest, or a digest with a manifest path, is
  `ErrInvalidRequest` before any I/O. Validation resolves the snapshot once, for every level.
- A `Source` reports a missing file with an error that wraps `fs.ErrNotExist`, as it already must; any other
  error opening `CURRENT` is an error, never absence. A `ManifestReader` still reads `manifest.json` only; a
  later snapshot needs no identity from it, since its name is its digest.
- `Metadata.ManifestSHA256` is the SHA-256 of the manifest's bytes, for every manifest opened, `manifest.json`
  included. `Metadata.Version` keeps its meaning, the version pair.
- Part paths already stay relative to the root wherever the manifest is, as SNAPSHOT-1 requires.

This repository adds no snapshot writer in this step. `local.Commit` keeps publishing `manifest.json`; its
documentation says that replacing the `manifest.json` of a root with `CURRENT` breaks SNAPSHOT-7.

Java reader: unchanged in this step; it does not claim `snapshots`, and reads `manifest.json`.

## Alternatives considered

- **Rewriting `manifest.json` in place.** It needs no new file, but it breaks COMMIT-3: a reader that opened
  the old manifest is still reading the parts it names, a reader that reads the manifest again sees another
  snapshot partway through its work, and nothing names the old snapshot afterwards.
- **A numbered log with no pointer**, as in the file-system-managed layouts of Delta Lake (numbered commit
  files under `_delta_log/`) and Lance (numbered manifests under `_versions/`). Finding the newest snapshot
  needs a listing or a hint file. A pointer avoids the listing; concurrent writers of a first publication
  still need a conditional creation or an exclusion, in either scheme.
- **A pointer holding a path or a JSON object.** A loose Git ref is a file holding an object ID. LevelDB's and
  RocksDB's `CURRENT` name the current MANIFEST file, which is then appended to. The OCI image layout's
  `index.json` holds descriptors of content-addressed blobs. None implies that what it names is immutable in
  the sense of COMMIT-2. A path would need its own confinement rules and says nothing about the bytes it names;
  a JSON object needs a schema for what is one value. A bare digest is fixed in size, names the file, and lets
  the reader check it.
- **Keeping the snapshot in a catalog only.** This is the situation today: readers that know the catalog read
  the current snapshot, and every other reader of the root reads a stale one without knowing.
- **A root without `manifest.json`.** A reader that does not implement snapshots would refuse (`no_manifest`)
  instead of reading an old snapshot, and the first snapshot's parts could be removed. It breaks LAYOUT-1 for
  every existing root that later gains snapshots.

## Out of scope

Queries over past snapshots by time, retention policy, the locking mechanism concurrent writers use, branches,
and when removal runs.

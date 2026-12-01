# 0003: Versions of a dataset

- **Status:** draft
- **Author(s):** SeekParquet maintainers
- **Affects:** valid files / query results / refusal codes

This change needs a new draft revision of the specification, draft revision 3, but no new manifest member and
no new stamp (see Compatibility).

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

A dataset root may hold several manifests, each one immutable and named by the SHA-256 of its bytes, and one
small file, `CURRENT`, that names the current one. `manifest.json` stays the first version and is never
rewritten. Replacing `CURRENT` is the only mutation the format allows.

The new requirements use the new prefix VERSION and go in a new §2.1, *Versions of a dataset*. LAYOUT-1,
COMMIT-1 and COMMIT-3 change, §9 gains one requirement, and §10 three refusal codes.

### Layout (§2, new §2.1)

- [LAYOUT-1, changed] The manifest is the commit. A dataset root without `manifest.json` holds no dataset. A
  dataset consists of exactly the rows its current manifest's part entries select, in that manifest's order
  (§3.3): the manifest that `CURRENT` names, or `manifest.json` when there is no `CURRENT` (VERSION-2). Other
  files under the root are not part of it and readers MUST ignore them.
- [VERSION-1] A **version** of a dataset is a manifest kept under its root. `manifest.json` is the first
  version. A later version is the file `manifests/<digest>.json`, where `<digest>` is the lowercase
  hexadecimal SHA-256 of the file's exact bytes. Every version is a complete manifest under §3. Part paths in
  every version are relative to the dataset root (LAYOUT-2), never to `manifests/`, and PART-1 confines them
  to the root as it does for `manifest.json`. A writer MUST NOT name `manifest.json`, `CURRENT` or a path under
  `manifests/` as a part.
- [VERSION-2] The file `CURRENT` in the dataset root names the current version. It holds exactly 65 bytes:
  the 64 lowercase hexadecimal digits of a later version's digest and a line feed (U+000A), nothing else. It
  names the version `manifests/<digest>.json`. Without `CURRENT`, the current version is `manifest.json`. A
  writer MUST NOT remove `CURRENT` once it has written it; to make the first version current again it stores a
  copy of `manifest.json` under its digest and names that.

### Readers

- [VERSION-3] To open a dataset, a reader opens its current version. When `CURRENT` exists, the reader reads
  it, opens the version it names, and checks that the SHA-256 of the version's bytes is the digest in its
  name. Otherwise it opens `manifest.json`, as today. A `CURRENT` that is not exactly as VERSION-2 says is
  refused (`invalid_current`); so is a version that does not exist (`missing_manifest`), and a version whose
  bytes do not hash to its name (`manifest_mismatch`). A reader MUST NOT fall back to `manifest.json` after
  any of these: a fallback would return an older snapshot as the current one. A failure to read `CURRENT`
  from storage is an error of the environment (§10), not a refusal. A reader is not required to check that
  `manifest.json` exists when `CURRENT` does.
- [VERSION-4] A reader MAY offer to open one version named by its digest. It opens `manifests/<digest>.json`
  and checks it as VERSION-3 does, with the same refusals; it does not read `CURRENT`. Whichever way a reader
  opened a version, every request on what it opened reads that version and no other: it MUST NOT read
  `CURRENT` again to serve it. To see a newer version, a caller opens the dataset again.

A reader that does not implement versions reads `manifest.json` and ignores `CURRENT` and `manifests/`
(LAYOUT-1). It returns the first version, a complete and valid snapshot that may be old. VERSION-7 keeps
`manifest.json` and the parts it names readable for this reason.

### Writers (§4)

- [COMMIT-1, changed] A writer MUST make every part durable, complete and immutable before it publishes the
  manifest that lists it, and MUST publish `manifest.json` atomically (for example by an atomic rename, or a
  conditional write of the whole object), so that a reader observes either no manifest or a complete one. A
  later version is published by VERSION-5.
- [COMMIT-3, changed] A version describes one immutable snapshot. A dataset changes only by publishing a new
  version (VERSION-5); no published manifest or part is rewritten (COMMIT-2).
- [VERSION-5] A writer publishes a later version in this order: every part it names is durable, complete and
  immutable (COMMIT-1); then the version is complete and durable at `manifests/<digest>.json`; then `CURRENT`
  is replaced atomically, so that a reader observes the old `CURRENT` or the new one, never a partial one. On a
  file system: write a temporary file, make it durable, rename it over `CURRENT`, and make the directory
  durable. On an object store: write the object in one request. A version already present under its name has
  the same bytes, since its name is their digest, and a writer MAY leave it as it is.
- [VERSION-6] Writers MUST replace `CURRENT` one at a time, and a writer MUST NOT replace a `CURRENT` that no
  longer names the version its new version was built from (or, when there was no `CURRENT`, one that has
  appeared). How writers achieve this, by a lock, a conditional write or a single writer, is outside this
  specification.
- [VERSION-7] A **kept** version is `manifest.json`, the version `CURRENT` names, and any other version the
  writer chooses to keep. A writer MUST keep every version a reader may still be reading, a reader that has
  read `CURRENT` included; how it knows which those are is its own business, as for COMMIT-2. A version that
  is not kept MAY be removed, and a part MAY be removed when no kept version names it. A writer removes a
  version before the parts that only it names, so that every manifest present under the root names only parts
  that exist: a reader that finds a version, by any means, finds it readable or finds it gone, never broken.

A host program that keeps its own catalog may treat the catalog as the authority and `CURRENT` as its
published copy. It then replaces `CURRENT` after the catalog commits a version, never before, and rewrites it
from the catalog after a crash. A reader of the root may observe `CURRENT` one version behind the catalog,
after a crash between the two writes, but never naming a version that is not durable, since VERSION-5 makes the
version durable first. VERSION-6 is then the catalog's own commit rule.

### Versions of the specification (§9)

A new requirement after VER-3: draft revision 3 is draft revision 2 plus versions (§2.1, VERSION-1 to
VERSION-7). It adds nothing to a manifest or a part file: manifests and parts carry `draft_revision` 1 or 2,
whichever their content needs (VER-3), and the pair (0, 3) is never written. An implementation that follows
`CURRENT` declares that it implements draft revision 3 beside the pairs it reads (VER-1).

### Refusal codes (§10, `refusal-codes.json`)

| Code | Meaning | Requirements | Detect |
|---|---|---|---|
| `invalid_current` | `CURRENT` is not 64 lowercase hexadecimal digits and a line feed. | VERSION-2, VERSION-3 | open |
| `missing_manifest` | The version that `CURRENT` names, or that a reader was asked to open by digest, does not exist. | VERSION-3, VERSION-4 | open |
| `manifest_mismatch` | The SHA-256 of a version's bytes differs from the digest in its name. | VERSION-1, VERSION-3 | open |

`no_manifest` keeps its meaning: a root with neither `CURRENT` nor `manifest.json`.

## Compatibility

- The manifest schema does not change, nor does any part file rule. `manifest.schema.json` is unchanged.
- No existing file becomes invalid. A root without `CURRENT` reads as today, with the same rows. A root
  that already holds a file named `CURRENT` and was never written under this proposal would be read through
  it, most likely refused (`invalid_current`); such a root is not expected to exist.
- VER-2 requires a new draft revision: the change alters what a query of a root with `CURRENT` returns and
  adds refusal classifications. The stamp in a manifest cannot announce it, because the pointer lies outside
  every manifest, so VER-1 does not gate it: a reader that does not follow `CURRENT` reads the first version
  without refusing (VERSION-3, the note after VERSION-4). That reader returns an old snapshot; this is the
  cost of keeping `manifest.json` immutable, and the reason it is always kept.
- Because `manifest.json` is always kept (VERSION-7), the parts it names are never removed, whatever later
  versions replace. A writer that must reclaim that space writes a new dataset root.
- `spec/status.json`: `draft_revision` 3; `on_disk` stays `format_version` 0, `draft_revision` 2. A new
  `conformance_revision` pins the cases below.
- `spec/CHANGELOG.md`, a section *Draft revision 3*: "Draft revision 3 is proposal 0003, versions of a dataset.
  A root may hold later manifests under `manifests/<sha256>.json` and a `CURRENT` file naming the current
  one; `manifest.json` is the first version and never changes. LAYOUT-1, COMMIT-1 and COMMIT-3 change;
  VERSION-1 to VERSION-7 are new; three refusal codes are new. No manifest member and no stamp change: files
  carry `draft_revision` 1 or 2."
- If draft revision 2 is still unreleased when this proposal is accepted, the maintainers may fold it into
  revision 2 instead; the text above assumes a separate revision.

## Conformance

The cases need a reader capability, `versions` (the reader follows `CURRENT`), optional like draft revision 2,
and an optional `version` member on the harness's `open` request, for VERSION-4. Datasets and cases to add:

- valid: a root with `manifest.json` and one later version named by `CURRENT`, read through the pointer, with
  the later version's rows; the same root without `CURRENT`, with the first version's rows; a later version
  whose parts include a sliced entry of a first-version part.
- valid, part paths: a later version naming `data/part-00001.parquet`, with a different, valid Parquet file at
  `manifests/data/part-00001.parquet`, so that resolving against `manifests/` returns the wrong rows.
- valid, open by digest: the root above opened at a version that `CURRENT` does not name, with that version's
  rows.
- valid, a reader without versions: the root with `CURRENT`, for an adapter that does not claim `versions`,
  has the first version's rows (LAYOUT-1).
- invalid, refused on open: `CURRENT` with uppercase digits, without its line feed, with a carriage return,
  with 63 or 65 digits, empty, and with trailing bytes (`invalid_current`); `CURRENT` naming a version that
  does not exist (`missing_manifest`); a version whose bytes are not those its name hashes, one with a byte
  changed and one with a trailing line feed added (`manifest_mismatch`); the same faults reached by digest.
  In each, a valid `manifest.json` is present, so that a reader that falls back to it fails the case.

## Implementation plan

Go, then Java.

Go reader:

- `OpenDataset` and `Validate` follow `CURRENT` when `OpenOptions.ManifestPath` is empty: an empty path now
  means the current version, not `manifest.json`. A non-empty `ManifestPath` keeps its meaning, the file at
  that path with no pointer and no digest check, and is how a caller opens `manifest.json` itself.
  `OpenOptions.Version` names a version by digest (VERSION-4); setting both is `ErrInvalidRequest`.
- Part paths already stay relative to the root wherever the manifest is (`OpenOptions.ManifestPath`), as
  VERSION-1 requires.
- `CURRENT` and versions are read through `Source.Open`, as a manifest at another path is today. A
  `ManifestReader` still reads `manifest.json` only; a version needs no identity from it, since its name is
  its digest.
- `Metadata` gains the digest of the manifest it opened. The field is not named `Version`, which already
  holds the format version pair.

Go writer, `local`:

- `Commit` publishes the first version and refuses when `manifest.json` already exists, where today its rename
  replaces it.
- A new function publishes a later version: it writes the manifest under its digest, then replaces `CURRENT`,
  given the digest the caller expects there (VERSION-6). The caller serializes writers.
- Removal is not implemented in this step.

Java reader: follows `CURRENT` and checks the digest; opening by digest is optional.

## Alternatives considered

- **Rewriting `manifest.json` in place.** It needs no new file, but it breaks COMMIT-3: a reader that opened
  the old manifest is still reading the parts it names, a reader that reads the manifest again sees another
  snapshot partway through its work, and nothing names the old version afterwards.
- **A numbered log with no pointer**, as Delta Lake's `_delta_log/` of zero-padded numbered commit files and
  Lance's `_versions/` directory of numbered manifests. The newest number is the current version, so the
  directory is the only authority: committing needs a put-if-absent or an equivalent exclusive create, and
  finding the newest needs a listing or a hint file. A content-named manifest plus one pointer needs neither,
  and lets a catalog stay the authority (VERSION-6).
- **A pointer holding a path or a JSON object.** LevelDB's and RocksDB's `CURRENT` hold the name of the
  current MANIFEST file, and the OCI image layout's `index.json` holds descriptors of content-addressed blobs.
  A path would need its own confinement rules and says nothing about the bytes it names; a JSON object needs a
  schema and parsing for what is one value. A bare digest, as in a Git ref, is fixed in size, names the file,
  and lets the reader check it.
- **Keeping the version in a catalog only.** This is the situation today: readers that know the catalog read
  the current version, and every other reader of the root reads a stale one without knowing.
- **A versioned root without `manifest.json`.** A reader that does not follow `CURRENT` would then refuse
  (`no_manifest`) instead of reading an old snapshot, and the first version's parts could be removed. It
  breaks LAYOUT-1 for every existing root that later gains versions, and an old reader of such a root would
  read nothing at all.

## Out of scope

Queries over past versions by time, retention policy, the locking mechanism concurrent writers use, branches,
and when removal runs.

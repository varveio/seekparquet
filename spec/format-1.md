# SeekParquet format 1

**Status: draft 2.** This document defines draft revisions 1 and 2. Manifests written to draft revision 2
carry `format_version` 0 and `draft_revision` 2; draft revision 2 adds sliced entries (§3.3) and snapshots of a
dataset (§2.1), and is otherwise draft revision 1 (VER-3). The
number 1 is reserved for the frozen format; nothing may be stamped `format_version` 1 until this document is
final (see [README](README.md)).

SeekParquet is a sorted-key profile for Apache Parquet. A SeekParquet dataset is a set of ordinary Parquet
files, sorted by one byte-string key and split into key-disjoint parts, plus a manifest that lists the parts
in key order and commits them. Any Parquet reader can read the files as an ordinary table. A reader that
knows the profile can, in addition, find the first row at or after a key, read a key range, and list a key
prefix with delimiter rollups, by reading a manifest, footers, a page index and a few pages, without a query
engine or a catalog.

This document defines the files, the manifest, what readers check, and the meaning of the queries. It does
not define a writer's encoding choices, a storage service, or how a producer obtains its rows.

## 1. Conventions

The key words MUST, MUST NOT, REQUIRED, SHOULD, SHOULD NOT and MAY are to be interpreted as in RFC 2119 and
RFC 8174 when, and only when, they appear in capitals.

Each requirement has an identifier in brackets, for example [KEY-1]. Conformance cases cite these
identifiers. Identifiers are never reused for a different requirement. Retired identifiers: LIST-1 (the
one-byte delimiter rule, now part of QUERY-1).

**Keys and byte order.** A key is a non-empty sequence of bytes. Keys compare in unsigned lexicographic byte
order: the first differing byte decides, compared as an unsigned integer from 0 to 255, and a key that is a
proper prefix of another sorts before it. Keys need not be UTF-8. Every comparison in this document uses this
order.

**Successor of a prefix.** `successor(p)` is the least byte string greater than every string that begins
with `p`: `p` with its trailing `0xFF` bytes removed and its last remaining byte incremented by one. If `p`
is empty or consists only of `0xFF` bytes, it has no successor, and the range of keys beginning with `p` is
unbounded above.

**Parquet terms** (row group, column chunk, page, ColumnIndex, OffsetIndex, `sorting_columns`, key-value
metadata) are those of the [Parquet format specification](https://github.com/apache/parquet-format), whose
definitions this document does not repeat.

## 2. Dataset layout

A dataset is a **dataset root** (a directory, or an object-store prefix that behaves like one) holding a file
named `manifest.json` and the Parquet files the manifest lists, which are its **parts**.

- <a id="layout-1"></a>[LAYOUT-1] The manifest is the commit. A dataset root without `manifest.json` holds no dataset. A dataset
  consists of exactly the rows its current snapshot's part entries select, in that manifest's order (§3.3). A
  reader that implements snapshots reads the current snapshot (SNAPSHOT-3); a reader that does not reads
  `manifest.json`, the first snapshot (§2.1). Other files under the root are not part of the dataset and
  readers MUST ignore them.
- <a id="layout-2"></a>[LAYOUT-2] Part paths in the manifest are relative to the dataset root (§3.3).
- <a id="layout-3"></a>[LAYOUT-3] A writer MAY place parts anywhere under the root. The convention `data/part-NNNNN.parquet`
  (zero-padded, in manifest order) is RECOMMENDED but not required, and readers MUST NOT infer order from
  file names.

### 2.1 Snapshots of a dataset

A dataset root may hold several manifests, each immutable and named by the SHA-256 of its bytes, and one small
file, `CURRENT`, that names the current one. `manifest.json` stays the first snapshot and is never rewritten;
replacing `CURRENT` is the only mutation (§4). This section is part of draft revision 2
([proposal 0003](proposals/0003-snapshots.md)).

- <a id="snapshot-1"></a>[SNAPSHOT-1] A **snapshot** of a dataset is a manifest kept under its root. `manifest.json` is the first
  snapshot. A later snapshot is the file `manifests/<digest>.json`, where `<digest>` is the lowercase
  hexadecimal SHA-256 of the file's exact bytes. Every snapshot is a complete manifest under §3. Part paths in
  every snapshot are relative to the dataset root (LAYOUT-2), never to `manifests/`, and PART-1 confines them
  to the root as it does for `manifest.json`. A writer MUST NOT name `manifest.json`, `CURRENT` or a path under
  `manifests/` as a part.
- <a id="snapshot-2"></a>[SNAPSHOT-2] The file `CURRENT` in the dataset root names the current snapshot. It holds exactly 65
  bytes: the 64 lowercase hexadecimal digits of a later snapshot's digest and a line feed (U+000A), nothing
  else. It names the snapshot `manifests/<digest>.json`. Without `CURRENT`, the current snapshot is
  `manifest.json`. A writer MUST NOT remove `CURRENT` once it has written it; to make the first snapshot
  current again it stores a copy of `manifest.json` under its digest and names that.

Snapshot discovery is a capability of a reader, not of a manifest: a reader MAY implement it, and the version
pair of a manifest (VER-1) cannot announce it, since the pointer is read before any manifest.

- <a id="snapshot-3"></a>[SNAPSHOT-3] A reader that implements snapshots opens a dataset at its current snapshot. It reads
  `CURRENT` once. When `CURRENT` does not exist, it opens `manifest.json`. Otherwise it opens the snapshot that
  `CURRENT` names and checks that the SHA-256 of the bytes it read is the digest in the name. A `CURRENT` that
  is not exactly as SNAPSHOT-2 says is refused (`invalid_current`); so is a snapshot that does not exist
  (`missing_manifest`), and one whose bytes do not hash to its name (`manifest_mismatch`). A reader MUST NOT
  fall back to `manifest.json` after any of these, nor after a failure to read `CURRENT` from storage, which
  is an error of the environment (§10): only a definite absence of `CURRENT` selects `manifest.json`. The
  reader then uses that manifest, as read and checked, for as long as the dataset stays open: it MUST NOT read
  `CURRENT` again to serve a request. To see a newer snapshot, a caller opens the dataset again. A reader MAY
  rely on SNAPSHOT-7 and need not check that `manifest.json` exists when `CURRENT` does.
- <a id="snapshot-4"></a>[SNAPSHOT-4] A reader that implements snapshots MAY also open one snapshot named by its digest. It
  opens `manifests/<digest>.json` without reading `CURRENT`, checks it as SNAPSHOT-3 does, with the same
  refusals, and keeps it as SNAPSHOT-3 keeps the current one. A digest that is not 64 lowercase hexadecimal
  digits is an invalid request, not a refusal. The first snapshot's digest ordinarily names no file: unless a
  writer stored a copy under it (SNAPSHOT-2), opening it by digest is `missing_manifest`, and the first
  snapshot is opened as `manifest.json`.

A reader that does not implement snapshots reads `manifest.json` and ignores `CURRENT` and `manifests/`
(LAYOUT-1). It returns the first snapshot, a complete and valid snapshot that may be old, when it supports that
manifest's version pair.

A root that already holds a file named `CURRENT`, or whose manifest names `CURRENT` or a path under
`manifests/` as a part, cannot adopt snapshots in place: a reader that implements snapshots refuses the first,
and SNAPSHOT-1 forbids the second.

## 3. The manifest

### 3.1 Encoding

- <a id="man-1"></a>[MAN-1] `manifest.json` is a single JSON object (RFC 8259) encoded in UTF-8 without a byte order mark.
  Every string, including member names and strings inside `extensions`, is a sequence of Unicode scalar
  values: an escaped unpaired surrogate is not allowed.
- <a id="man-2"></a>[MAN-2] An object in the manifest, including any object inside `extensions`, MUST NOT contain the same
  member name twice, compared after decoding escapes. A reader MUST refuse a manifest with duplicate names
  (`invalid_manifest`).
- <a id="man-3"></a>[MAN-3] The manifest MUST conform to [manifest.schema.json](manifest.schema.json). Members not defined by
  this document are not allowed, at the top level, in `key` or in a part, except inside an `extensions` object
  (§3.4), which the top level and each part may have. A reader MUST refuse a manifest with an undefined member
  (`invalid_manifest`). After a release, new members arrive only with a new format version or draft revision
  (VER-2); metadata a reader may ignore arrives inside `extensions`.
- <a id="man-6"></a>[MAN-6] The integer members this document defines (`format_version`, `draft_revision`, `rows`, `bytes`,
  `first_row`, `file_rows`)
  are written as JSON numbers with no fraction, exponent or leading zeros, and lie between 0 and 2^63 − 1.
  Numbers inside `extensions` are ordinary JSON numbers and are not constrained. A reader MUST parse them exactly, without rounding, and refuse any other spelling
  or range (`invalid_manifest`).
- <a id="man-7"></a>[MAN-7] A reader determines the version before anything else. It first reads `format`, `format_version`
  and `draft_revision`. If `format` is not `"seekparquet"`, if `format_version` is missing or not an
  integer, or if `draft_revision` is missing when `format_version` is 0, present when it is not, or not an
  integer of at least 1, the manifest is `invalid_manifest`. If they are well formed but name a version the reader
  does not support, it MUST refuse with `unsupported_version` without applying the rest of this section.
  Only then does it apply the rules of the version it supports. The JSON Schema accepts any
  `format_version` structurally; that does not authorize writing a version this document does not define.

### 3.2 Top-level members

| Member | Type | Required | Meaning |
|---|---|---|---|
| `format` | string | yes | Exactly `"seekparquet"`. |
| `format_version` | integer | yes | `0` while this document is a draft; `1` once it is final. |
| `draft_revision` | integer ≥ 1 | iff `format_version` is 0 | The draft this dataset was written to. This document defines draft revisions 1 and 2 (§9). |
| `schema_id` | non-empty string | yes | The producer's identifier for the set of columns and their meaning (§5.3). |
| `key` | object | yes | `{"column": "<name>", "unique": true|false}`; the key column and ordering mode (MAN-8). |
| `parts` | array of part objects | yes | The parts in ascending key order. An empty array is an empty dataset. |
| `extensions` | object | no | Producer metadata (§3.4). |

- <a id="man-4"></a>[MAN-4] A reader MUST refuse a manifest whose `format` is not `"seekparquet"` (`invalid_manifest`) and
  one whose (`format_version`, `draft_revision`) pair it does not support (`unsupported_version`).
- <a id="man-5"></a>[MAN-5] A reader that supports format 1 MUST refuse files stamped `format_version` 0 unless it has been
  explicitly configured to accept that exact draft revision.

- <a id="man-8"></a>[MAN-8] `key` MUST contain exactly `column` and `unique`. `column` is a non-empty string
  without control characters (U+0000 to U+001F and U+007F), matched exactly against a top-level
  column name. `unique` is a JSON boolean. Missing or malformed key declarations are `invalid_manifest`.

### 3.3 Parts

Each element of `parts` is a **part entry**. An entry selects the rows of one part file: all of them, or, in
draft revision 2, a contiguous range of them.

| Member | Type | Required | Meaning |
|---|---|---|---|
| `path` | string | yes | The part's path relative to the dataset root. |
| `rows` | integer ≥ 1 | yes | The exact number of rows in the part. |
| `bytes` | integer ≥ 1 | yes | The exact size of the part file in bytes. |
| `first_row` | integer ≥ 0 | no | Draft revision 2: the index, in the file, of the entry's first row. |
| `file_rows` | integer ≥ 1 | no | Draft revision 2: the exact number of rows in the file. |
| `min_key_base64` | string | yes | The part's first key, exactly, in standard base64 (RFC 4648 §4, with padding). |
| `max_key_base64` | string | yes | The part's last key, exactly, in the same encoding. |
| `sha256` | string | no | Lowercase hexadecimal SHA-256 of the part file's exact bytes. |
| `extensions` | object | no | Producer and accelerator metadata about this part (§3.4). |

`first_row` and `file_rows` are defined by draft revision 2 only: in a draft revision 1 manifest they are
undefined members (MAN-3, `invalid_manifest`). An entry with these members is a **sliced entry**. An entry
without them selects the whole file. For a sliced entry the other members describe the selected rows or the
file, as follows:

| Member | For a sliced entry |
|---|---|
| `path` | The file. Several entries may name one file (PART-1). |
| `rows` | The number of selected rows: the file's rows `first_row` to `first_row` + `rows` − 1. |
| `bytes` | The size of the whole file. |
| `min_key_base64`, `max_key_base64` | The keys of the first and last selected rows, exactly. |
| `sha256` | The digest of the whole file. |

The **rows of a dataset** are the selected rows of its entries, in entry order. A row of a file that no entry
selects is not a row of the dataset: no query returns it or counts it, and offsets (PAGE-1) count only rows of
the dataset. A query that decodes a key page still checks every key on it (CHECK-2), the keys of such rows
included.

- <a id="part-1"></a>[PART-1] `path` is a sequence of segments separated by `/`. Each segment is non-empty, is neither `.` nor
  `..`, and contains no `\` and no control character (U+0000 to U+001F and U+007F). The path does not begin
  with `/`. Paths are literal: a reader MUST NOT percent-decode, Unicode-normalize or otherwise reinterpret
  them. Paths are compared as exact strings. They are unique among entries that are not sliced; sliced entries
  may repeat a path, but a path named by a sliced entry MUST NOT also be named by an entry that is not sliced.
  Writers SHOULD NOT produce paths that differ only in letter case. A reader MUST refuse a manifest that
  breaks any of these rules (`invalid_manifest`) and MUST NOT read any file outside the dataset root on account of a part path.
- <a id="part-2"></a>[PART-2] A published part holds at least one row. A part with `rows` 0 is not allowed
  (`invalid_manifest`).
- <a id="part-3"></a>[PART-3] `min_key_base64` and `max_key_base64` are the exact first and last keys of the part (of the
  selected rows, for a sliced entry), never truncated. A reader decodes them and compares bytes, never base64
  text. The encoding is canonical: no whitespace, padding present, and unused bits in the last group zero, so that decoding and re-encoding
  gives back the same string. Any other value is `invalid_manifest`.
- <a id="part-4"></a>[PART-4] Within a part, `min_key` ≤ `max_key` (equal for a one-row part or a part holding one repeated-key group). Across parts, each part's
  `max_key` is strictly less than the next part's `min_key`. This orders entries, and so row ranges: the rows
  of one file may be interleaved with other files' rows. A manifest whose bounds break this is refused
  on open (`invalid_manifest`). A part whose actual first or last key differs from its manifest bounds is
  `bounds_mismatch` (§8). A group of equal keys MUST NOT be split across entries; its overlapping
  manifest bounds are `invalid_manifest`.
- <a id="part-5"></a>[PART-5] When `sha256` is present it MUST match the file's bytes. Checking it reads the whole file, so a
  reader MUST NOT be required to check it on open or when it first touches the part; validation at the `digest` level does (§8).
- <a id="part-6"></a>[PART-6] `first_row` and `file_rows` appear together. `first_row` + `rows` ≤ `file_rows`, compared
  without integer overflow. A sliced entry MAY select every row of its file.
- <a id="part-7"></a>[PART-7] Entries that name the same path have equal `bytes`, equal `file_rows`, and equal `sha256`
  (present in all with one value, or absent in all). They appear in ascending `first_row` order and their row
  ranges do not overlap; they need not be adjacent in the manifest.
- <a id="part-8"></a>[PART-8] A sliced entry's range does not divide a group of equal keys in its file: when `first_row` > 0
  the key of the file's row `first_row` − 1 is less than `min_key`, and when `first_row` + `rows` < `file_rows`
  the key of the file's row `first_row` + `rows` is greater than `max_key`.

A manifest that breaks PART-6 or PART-7 is refused on open (`invalid_manifest`). A sliced entry whose selected
first or last key differs from its bounds (PART-3), or that breaks PART-8, is `bounds_mismatch`.

### 3.4 Extensions

The manifest object and each part object MAY contain an `extensions` member whose value is an object. Each
immediate member name of that object is a non-empty namespace name, chosen by producers (a tool or
organization name, for example `"swath"`); its value may be any JSON value. An empty extensions object is
valid. Extensions are the one place where metadata can be added without a new format
version or draft revision. An **accelerator** is extension metadata that lets a reader find or read data with
fewer or smaller reads, and that a reader may ignore.

- <a id="ext-1"></a>[EXT-1] Extensions carry information the format does not define, such as what a dataset was produced
  from, whether it covers its whole source, or an accelerator. Extension metadata, wherever it appears, MUST
  NOT change which datasets are valid, what a query returns, which checks a reader makes (§7), or the meaning
  of any member this document defines. A reader MUST be able to open and query a dataset while ignoring
  every extension.
- <a id="ext-2"></a>[EXT-2] A reader that exposes the manifest SHOULD expose extensions unchanged, the top-level object and
  each part's, so that consumers can apply their own acceptance policies (for example, "accept only a
  complete listing of the whole bucket").
- <a id="ext-3"></a>[EXT-3] A reader MUST ignore namespaces it does not know and, within a namespace it knows, members,
  values and accelerator versions it does not know. A reader that uses an accelerator and finds its metadata
  malformed, inconsistent with the data, or otherwise unusable MUST NOT use that accelerator, and MUST read
  as if it were absent: such metadata never turns otherwise valid data into a refusal, and never makes a
  check of §7 unnecessary.
- <a id="ext-4"></a>[EXT-4] The rules of §3.1 hold inside extensions as everywhere else: malformed JSON, a duplicate member
  name (MAN-2) and an unpaired surrogate (MAN-1) are `invalid_manifest`, and so are an `extensions` member
  that is not an object and an empty namespace name (MAN-3).
- <a id="ext-5"></a>[EXT-5] The namespace `seekparquet` is reserved for accelerators that this specification documents, each
  in a document of its own; this draft defines none, so a reader ignores whatever the namespace holds
  (EXT-3). A feature that changes which files are valid, what a query returns or what a reader must check is
  not an extension: it needs a (`format_version`, `draft_revision`) pair that readers support (VER-1, VER-2),
  and MUST NOT be carried in extensions.

## 4. Commit and immutability

- <a id="commit-1"></a>[COMMIT-1] A writer MUST make every part durable, complete and immutable before it publishes the manifest
  that lists it, and MUST publish `manifest.json` atomically (for example by an atomic rename, or a conditional
  write of the whole object), so that a reader observes either no manifest or a complete one. A later snapshot
  is published by SNAPSHOT-5.
- <a id="commit-2"></a>[COMMIT-2] A part listed by a published manifest MUST NOT be modified while that manifest may still be
  read.
- <a id="commit-3"></a>[COMMIT-3] A snapshot (§2.1) describes one immutable dataset. A dataset changes only by publishing a new
  snapshot (SNAPSHOT-5); no published manifest or part is rewritten (COMMIT-2).
- <a id="snapshot-5"></a>[SNAPSHOT-5] A writer publishes a later snapshot in this order. First, every part it
  names is durable, complete and immutable (COMMIT-1). Second, the manifest is installed at
  `manifests/<digest>.json` atomically and complete, never replacing a file already there: on a file system, a
  complete temporary file made durable, installed under the final name by an operation that fails when the name
  exists, and the directory entry made durable; on an object store, a write of the whole object that is
  conditional on its absence. A reader that opens a snapshot by digest therefore never observes a partial
  manifest. A file already at that name is reused only when the SHA-256 of its bytes is the name. Third,
  `CURRENT` is replaced atomically, so that a reader observes the old `CURRENT` or the new one and never a
  partial one: on a file system, a complete temporary file made durable, renamed over `CURRENT`, and the
  directory made durable; on an object store, a replacement of the whole object, which the store MUST make
  atomic. The storage MUST also make these writes visible in this order: wherever a reader can read
  `manifests/<digest>.json`, through `CURRENT` or by digest, it can read every part that manifest names, and
  wherever it can read `CURRENT` naming `B`, it can read `B`.
- <a id="snapshot-6"></a>[SNAPSHOT-6] Each publication states what it expects `CURRENT` to be: absent, or naming one digest.
  These are different expectations: after a return to the first snapshot, `CURRENT` names a copy of
  `manifest.json`, and a writer that expected no `CURRENT` loses its comparison. A writer MUST NOT replace
  `CURRENT` unless it is as the writer expects, and the comparison and the replacement MUST be one step with
  respect to every other writer: a conditional creation for the first `CURRENT` and a conditional replacement
  after it, or an exclusion between writers that covers both the comparison and the replacement. Reading
  `CURRENT` and then writing it unconditionally does not meet this rule. A host program that keeps a catalog
  as the authority, and `CURRENT` as its published copy, replaces `CURRENT` only after the catalog commits a
  snapshot and gives its writes of `CURRENT` the order of its commits, during publication and recovery alike;
  serializing commits alone does not order those writes. A reader may then observe `CURRENT` one snapshot
  behind the catalog, after a crash between the two, but never naming a snapshot that is not durable.
- <a id="snapshot-7"></a>[SNAPSHOT-7] `manifest.json` and every part it names are kept for the lifetime of the dataset root.
  Readers MAY rely on this.
- <a id="snapshot-8"></a>[SNAPSHOT-8] Keeping every snapshot conforms, and is the simple policy when readers are
  not tracked. A writer that removes snapshots MUST keep the snapshot `CURRENT` names, every snapshot a reader
  may still be reading (a reader that has read `CURRENT` included; how it knows which those are is its own
  business, as for COMMIT-2), and every part a remaining manifest names; it MUST coordinate removal with
  publication (SNAPSHOT-5, SNAPSHOT-6) and with opens by digest; and it MUST remove a part only after the
  removal of every manifest that names it is durable. A replacement of `CURRENT` whose directory was not made
  durable does not yet allow the previous snapshot to be removed.

A dataset is an immutable snapshot of live records: every row is a live record. When `key.unique` is
false, a dataset may hold several rows per key. When no entry is sliced, an ordinary Parquet reader that
reads every part gets exactly the dataset's rows; when one is, it also gets rows that are not rows of the
dataset (§3.3), and a tool that reads the files must use the manifest. Version identifiers, positions,
identity and direction, when needed, are ordinary columns whose meaning the producer documents; the format assigns them no meaning.

## 5. Part files

Each part is a Parquet file that any conforming Parquet reader can read. A file named by a sliced entry is a
valid part file by itself: every rule of this section holds for the whole file, whichever of its rows are
selected.

- <a id="file-1"></a>[FILE-1] Every part is self-contained: its column data, dictionaries and indexes are in the part itself.
  No column chunk may set `file_path`. A reader MUST check this when it first touches the part (CHECK-1), before following any reference
  (`invalid_footer`).
- <a id="file-2"></a>[FILE-2] Parquet modular encryption is outside this draft. A reader MUST report `unsupported_encryption`
  when CHECK-1 identifies an encryption magic or when readable footer metadata declares encryption. This
  includes Parquet's plaintext footer mode, where `PAR1` magics surround metadata that declares encryption
  followed by a 28-byte signature, which the footer length covers; other bytes after the metadata, or a
  signature without such a declaration, make the footer unreadable (`invalid_footer`).

### 5.1 The key column

- <a id="key-1"></a>[KEY-1] The schema has the top-level column named by manifest `key.column`, whose physical type is `BYTE_ARRAY`, whose
  repetition is `REQUIRED`, and which is not nested. It is either unannotated or annotated `STRING` (or the
  legacy converted type `UTF8`). Both annotations order values by unsigned bytes, as §1 does; no other
  annotation is allowed.
- <a id="key-5"></a>[KEY-5] The file's `column_orders` is present, has one entry per leaf column, and gives the `key` column
  `TYPE_ORDER`, without which
  Parquet leaves the meaning of its statistics and page bounds undefined.
- <a id="key-6"></a>[KEY-6] When `key` is annotated `STRING` or `UTF8`, every key is valid UTF-8, and so is every page bound,
  shortened or not. An unannotated key may hold any bytes.
- <a id="key-2"></a>[KEY-2] Every key is non-empty.
- <a id="key-3"></a>[KEY-3] Keys are strictly ascending when `key.unique` is true, and non-decreasing when it is false,
  across the whole dataset: within each page, from page to page, from row group to row group, and from
  entry to entry in manifest order. A decreasing key, or an equal key in unique mode, is `key_order`.
- <a id="key-7"></a>[KEY-7] Consecutive rows with equal keys form a **group**. Within a group, order is file order, chosen
  by the producer and opaque to the format. Pages and row groups MAY split a group; a group never spans
  entries (PART-4, PART-8). Row-group first keys are therefore non-decreasing in repeated-key mode.
- <a id="key-4"></a>[KEY-4] The format sets no maximum key length. A producer's schema MAY impose one.

In this document, the **key column** (also written `key` in Parquet rules) always means the column
named by `key.column`, regardless of its spelling.

### 5.2 Row groups and the page index

These requirements apply to every row group that holds at least one row. Row groups with no rows MAY appear
and are ignored.

- <a id="rg-1"></a>[RG-1] The row group's `sorting_columns` is present and its first entry names the `key` column with
  `descending` false. Further entries MAY follow and are ignored.
- <a id="rg-2"></a>[RG-2] The column chunk of the key column (named by `key.column`) has both a ColumnIndex and an
  OffsetIndex.
- <a id="rg-3"></a>[RG-3] The OffsetIndex lists every data page of the chunk, in order, and only those: each entry's
  `offset` and `compressed_page_size` locate exactly one data page header and its page within the column
  chunk. The first page's `first_row_index` is 0, `first_row_index` strictly increases, every value is less
  than the row group's row count, and each page holds exactly the rows from its `first_row_index` up to the
  next page's (or the end of the row group). The list is not empty, and every location lies inside the
  column chunk and the file, computed without integer overflow.
- <a id="rg-4"></a>[RG-4] The ColumnIndex has the same number of entries as the OffsetIndex in each of its parallel lists
  (`null_pages`, `min_values`, `max_values`), and no page is marked as a null page.
- <a id="rg-5"></a>[RG-5] For every page, `min_values[i]` is less than or equal to the page's first key, and `max_values[i]` is
  greater than or equal to the page's last key. These are Parquet's own lower and upper bound rules: a writer
  MAY shorten a bound to save space, but a shortened bound MUST still be a bound. In particular, a writer
  that cannot shorten a maximum to a value that is still at least the page's last key (for example because
  its retained bytes are all `0xFF`) MUST write the full maximum.
- <a id="rg-6"></a>[RG-6] Because bounds may be shortened, the bounds of adjacent pages MAY overlap, and the sequences of
  minima and maxima need not be monotone. A reader MUST NOT treat overlapping or non-monotone bounds as an
  error, MUST NOT rely on `boundary_order`, and MUST NOT infer from a bound's length whether it is exact or
  how far it was shortened. A writer SHOULD set `boundary_order` to `ASCENDING` when both bound sequences
  are non-decreasing, and otherwise to `UNORDERED`. Readers MUST ignore the numeric value of
  `boundary_order`, including unrecognized values; its required presence and Thrift wire type still apply.
- <a id="rg-7"></a>[RG-7] A reader MUST refuse a row group whose key column lacks either index (`missing_page_index`), and
  one whose indexes break RG-3 or RG-4, or whose decoded keys contradict RG-5 (`invalid_page_index`).
  CHECK-5 determines the precedence between an undecodable indexed header, intrinsic header corruption
  and disagreement with the index.

- <a id="route-1"></a>[ROUTE-1] A seek for `k` MUST begin no later than the earliest row group that can hold `k`.
  In repeated-key mode, with decoded row-group first keys, find the first first key greater than or equal to `k` and start
  at its predecessor, clamped to the part's first row group (or the last row group if none is found).
  Choosing the last first key equal to `k` would lose earlier rows of a group. Apply the same rule
  within a row group when using exact page first keys. With ColumnIndex bounds, RG-5/RG-6 still
  apply: start no later than the earliest page that can hold `k`; bounds may overlap and need not
  be monotone. Page upper bounds can conservatively guide this search without skipping a match.

### 5.3 Other columns

- <a id="col-1"></a>[COL-1] Columns other than `key` are free. Their names, types and meaning are defined by the producer and
  identified by the manifest's `schema_id`. The format defines no schema registry.
- <a id="col-2"></a>[COL-2] A part MAY lack a column that other parts have. When a reader is asked for such a column, it MUST
  report the value as absent, which is distinct from a null value.
- <a id="col-3"></a>[COL-3] A reader MUST support projecting top-level, non-repeated columns of the physical types `BOOLEAN`,
  `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY`. A request to project a
  nested or repeated column, or one of a physical type outside this list (`INT96`), MAY be rejected
  (`unsupported_projection`); it MUST NOT be answered as if the column were absent.
- <a id="col-4"></a>[COL-4] Value columns SHOULD carry an OffsetIndex, so that a reader can seek to the rows it needs. A reader
  MUST still read a value column that lacks one.
- <a id="col-5"></a>[COL-5] A column that appears in several parts has the same physical type (including `type_length` for
  `FIXED_LEN_BYTE_ARRAY`), repetition and nesting in each.
  A reader checks this incrementally (`inconsistent_column`): when it first touches a part (CHECK-1), it
  MUST check each of the part's columns against the same column in every part it has already checked, so a
  read that touches two parts never combines inconsistent columns. Parts a reader has not touched are not
  compared. Structural validation checks every part, and so every column.
- <a id="col-7"></a>[COL-7] Projecting a column that no part has is not an error: the column is absent in every row.
- <a id="col-6"></a>[COL-6] Column names are matched exactly against top-level field names; a `.` in a name is a literal
  character, not a path separator.

### 5.4 Footer key-value metadata

- <a id="stamp-1"></a>[STAMP-1] Each part's footer key-value metadata contains:

  | Key | Value |
  |---|---|
  | `seekparquet.format_version` | the manifest's `format_version`, in decimal |
  | `seekparquet.draft_revision` | the manifest's `draft_revision`, in decimal; present iff `format_version` is 0. Under a draft revision 2 manifest, `1` or `2` (STAMP-2) |
  | `seekparquet.schema_id` | the manifest's `schema_id` |
  | `seekparquet.key_column` | the exact manifest `key.column` |
  | `seekparquet.key_unique` | `"true"` or `"false"`, exactly matching manifest `key.unique` |

- <a id="stamp-2"></a>[STAMP-2] Each of these keys appears exactly once, and `seekparquet.draft_revision` does not appear when
  `format_version` is not 0. Version values are written in canonical decimal (no sign, no leading zeros)
  and compared as exact strings. A manifest of draft revision 2 accepts parts stamped
  `seekparquet.draft_revision` `1` or `2`: the part file format is the same in both revisions.
  `key_unique` is canonical lowercase `true` or `false`. A reader MUST refuse a part whose stamps are missing, duplicated, forbidden
  or different from its manifest (`stamp_mismatch`). A listed stamp key without a value is
  `stamp_mismatch`; its occurrence still counts for duplicate and forbidden-stamp checks. Other entries
  are ignored whether or not they have a value.

### 5.5 Geometry and encoding

The following affect speed and size, not validity.

- <a id="geo-1"></a>[GEO-1] Data pages of the `key` column SHOULD hold at most 1,024 rows. A reader MUST accept any page size.
  Small key pages bound how many keys a seek decodes.
- <a id="geo-2"></a>[GEO-2] Row group size, part size, dictionary use, encodings and compression are the writer's choice,
  within the baseline below.
- <a id="enc-1"></a>[ENC-1] A reader MUST support data page versions 1 and 2; the codecs `UNCOMPRESSED`, `SNAPPY`, `GZIP`,
  `ZSTD` and `LZ4_RAW`; and the encodings `PLAIN`, `RLE`, `RLE_DICTIONARY`, `PLAIN_DICTIONARY`,
  `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY` and `DELTA_BYTE_ARRAY`. `LZ4_RAW` is Parquet's codec 7, the
  LZ4 block format without framing; it is distinct from the deprecated `LZ4` codec (codec 5), which is outside
  the baseline. A writer SHOULD use only these. A file outside the baseline is not invalid, but a reader MAY
  report it as unsupported (`unsupported_encoding`, §10), never as a refusal of the data. `BROTLI` is such a
  codec: valid, and outside the baseline. A codec or encoding a reader does not support MUST NOT prevent a
  request that does not need the pages that use it: a value column the request does not project has no bearing
  on its result (RANGE-2), so its codec does not either. A validation level that needs a codec or encoding the
  validator does not support is incomplete (VAL-1).
  For reader classification, an unrecognized numeric `Encoding` or `CompressionCodec` value MUST be
  treated as an unsupported feature (`unsupported_encoding`) when the request needs the encoded data,
  not as malformed metadata or data. Its presence MUST NOT prevent a request that does not need that data.
  This classification does not establish that the unrecognized value denotes valid Parquet.
  For a column with no repetition levels, readers MUST ignore the numeric value of
  `repetition_level_encoding`, including unrecognized values. Ignoring an enum value does not waive the
  field's required presence or Thrift wire type.

## 6. Queries

These are the results a reader returns. They are defined on the dataset's rows, independent of how a reader
finds them. A reader MAY use any access path, provided its results are these.

### 6.1 Arguments

| Argument | Range | List | Default | Meaning |
|---|---|---|---|---|
| start | ✓ | | unbounded below | lower bound on keys |
| start exclusive | ✓ | | false (inclusive) | whether the start itself is excluded |
| prefix | ✓ | ✓ | empty | keys must begin with it |
| delimiter | | ✓ | required | exactly one byte |
| after | ✓ | ✓ | none | continuation cursor (PAGE-1): a row cursor; for listing, a row or prefix cursor |
| end | ✓ | ✓ | unbounded above | keys must be strictly less |
| limit | ✓ | ✓ | required | maximum number of entries; a positive integer |
| columns | ✓ | ✓ | none | columns to project, by exact name (COL-6) |

- <a id="query-1"></a>[QUERY-1] A limit that is not a positive integer, a delimiter that is not exactly one byte, a malformed
  cursor, or a prefix cursor in a range request is an invalid request, not an empty result.
- <a id="query-2"></a>[QUERY-2] Boundaries are byte strings and MAY be empty. An empty start includes every key; an empty end
  includes none, since every key is non-empty and so greater than the empty string.
- <a id="query-3"></a>[QUERY-3] "All results" below means the results of the same request with a limit at least the number of
  rows in the dataset.

Implementations MAY also expose streaming operations without a result limit. Those operations are outside
the paginated interface QUERY-1 defines; their complete, ordered output is that of the corresponding range
(RANGE-1) without a limit, and they do not waive any check of §7.

### 6.2 Range

- <a id="range-1"></a>[RANGE-1] The result is the rows whose keys begin with the prefix, are at or after the start (strictly
  after, when the start is exclusive) and are strictly before the end, and that come after the cursor when
  one is given (PAGE-1), in ascending key order, at most limit of them. Bounds and prefix filtering include
  or exclude whole groups; a limit may split a group. Rows with equal keys retain file order.
- <a id="range-2"></a>[RANGE-2] Each returned row carries its key and, for each projected column in request order, the value,
  null, or absent (COL-2).

A **prefix** read of prefix `p` is a range with that prefix and no other bounds: equivalently, the range from
`p` inclusive to `successor(p)`, or unbounded above when `p` has no successor.

A lookup of `k` is a range from `k` inclusive to the exclusive bound `k` followed by `0x00`.
It returns the whole group (zero or more rows), paginated like any range.

### 6.3 Delimited listing

The **candidate rows** are the rows whose key `k` begins with the prefix `p` and is less than the end when
one is given, and that come after the cursor when one is given (PAGE-1). Their keys are the **candidate
keys**. Each candidate row yields one entry:

- <a id="list-2"></a>[LIST-2] If the part of `k` after `p` contains the delimiter `d`, let `i` be the index in `k` of the
  first `d` at or after position `len(p)`. The entry is the **common prefix** `k[0 : i+1]` (half-open: `k`
  up to and including that delimiter byte).
- <a id="list-3"></a>[LIST-3] Otherwise the entry is the **row** `k`, with its projected values. In particular a key equal to
  `p` is a row, and a key that ends with `d` right after `p` (for example `p` = `a/`, `k` = `a/b/`) rolls up
  to itself as a common prefix.
- <a id="list-4"></a>[LIST-4] Common prefixes are distinct; each row is a row entry, including repeated keys. Entries
  are returned in non-decreasing byte order of the entry's bytes (a common
  prefix compares as its own bytes, a row as its key), at most limit of them. Every key under a common
  prefix sorts at or after the prefix and before any key outside it, so this is the order in which the
  entries' first candidate keys occur.
- <a id="list-5"></a>[LIST-5] A common prefix is returned if and only if some candidate key rolls up to it, even if the prefix
  sorts before a row cursor's key. For example, with `p` = `a/`, `d` = `/` and the row cursor (`a/b/c`, 0),
  the candidate `a/b/d` makes `a/b/` appear. No other rule suppresses a common prefix: a prefix cursor
  excludes every key under its prefix (PAGE-1), so that prefix has no candidate key.
- <a id="list-8"></a>[LIST-8] A common prefix `c` carries its **exact row** when the first candidate row that rolls up to `c`
  has the key `c` itself: that row, with its offset and projected values as a row entry has them (LIST-3).
  Otherwise it carries none. A key equal to `c` sorts before every other key under `c`, so without a cursor,
  or after a prefix cursor, the exact row is the first row stored at `c` whenever `c` is a candidate key; after
  a row cursor it is the first candidate row of key `c`, if any. A client can so pair a common prefix with the
  row stored at its exact key (a folder and a folder object) without another request.
- <a id="list-7"></a>[LIST-7] Bounds apply to candidate keys, not to entries. For example, with `p` empty, `d` = `/` and end
  `a/b`, the keys `a/a` and `a/z` give the common prefix `a/` only because `a/a` is a candidate; if `a/a`
  did not exist, `a/z` alone would not make `a/` appear.

**Pagination.**

- <a id="page-1"></a>[PAGE-1] A continuation cursor is tagged, and is one of:
  - a **row cursor** `(k, n)`: a key and an offset, an integer from 0 to 2^63 − 1. A row's **offset** is
    its zero-based position in its complete stored group, in file order, before any query filtering;
    it is always 0 in unique mode. A row comes after `(k, n)` when its key is greater than `k`, or equal
    to `k` with an offset greater than `n`.
  - a **prefix cursor** `c`, accepted by listings only: a row comes after it when its key is greater than
    `c` and does not begin with `c` (equivalently, its key is at or after `successor(c)`; when `c` has no
    successor, no row does). A prefix cursor in a range request is an invalid request (QUERY-1).

  The cursor of a returned row is its row cursor; the cursor of a returned common prefix is its prefix
  cursor. Resuming with `(k, n)` returns the remainder of `k`'s group from offset `n+1`, then later keys,
  subject to the query's bounds and prefix. A page MAY end inside a group. A cursor is meant for the same
  query on the same immutable dataset; a reader applies the comparison above and need not check that the
  position exists. An offset beyond the last row of `k`'s group therefore skips that group, and a nonzero
  offset in unique mode means "after `k`"; neither is an error.
- <a id="list-6"></a>[LIST-6] After a common prefix `c`, resuming with the prefix cursor `c` skips every key under `c`, so
  `c` is not returned again. A reader MAY resume directly at `successor(c)`; with no successor the
  listing is exhausted.
- <a id="page-2"></a>[PAGE-2] Repeating the same query with the cursor of its last entry MUST produce pages whose
  concatenation equals the unpaginated result, without gaps or extra rows. This is exact because
  the dataset is immutable. Cursor wire encoding is a protocol concern.

## 7. What readers check, and when

A reader checks what it reads. It does not certify data it skips.

- <a id="check-1"></a>[CHECK-1] **On open**, a reader MUST check the manifest (§3). The manifest carries each part's exact key
  bounds, row count and size, which is all a reader needs to route a query, so opening needs no part file.
  **When a read first routes to a part file**, or the reader verifies every part (CHECK-3), and before using any
  of the file's data, a reader MUST check, once per file however many entries name it, that the part file
  exists and has the manifest's exact size; that
  its length and magic are valid (below); that its footer is readable and self-contained (FILE-1), and that its row groups' row counts sum to the footer's
  own row count (`invalid_footer` otherwise), which equals the manifest's `file_rows` for a sliced entry
  and its `rows` otherwise (`part_mismatch` otherwise); that its stamps agree (§5.4); that its `key` column
  meets KEY-1 and KEY-5; COL-5 against the parts already checked; and RG-1 for every non-empty row group. A failure of the manifest refuses the
  dataset. A failure of a part ends the request that touched it with its code; the reader keeps the outcome
  for as long as the dataset is open, so every later request that touches the part ends with the same outcome
  (`refused` or `unsupported`) and code. A reader MAY check every part on open instead.

  For every leaf, including unprojected leaves, readers MUST check that recognized logical and converted
  annotations satisfy the physical-type and parameter restrictions in Apache parquet-format revision
  `ec90dd4661ff1c4d77f06b5b5232c5aedf68ffc5`
  ([LogicalTypes.md](https://github.com/apache/parquet-format/blob/ec90dd4661ff1c4d77f06b5b5232c5aedf68ffc5/LogicalTypes.md)
  and [parquet.thrift](https://github.com/apache/parquet-format/blob/ec90dd4661ff1c4d77f06b5b5232c5aedf68ffc5/src/main/thrift/parquet.thrift))
  (`invalid_footer`). That revision defines which annotations and parameter alternatives are recognized
  for this check; readers MUST use that set regardless of their library's supported types. In particular,
  LogicalType members 19 (`FILE`) and 20 (`FINITE_VECTOR`) are group-only annotations: every reader MUST
  report `invalid_footer` for either on a leaf, even if its library does not recognize that member. Missing
  required annotation parameters or empty required unions are invalid; an unknown union alternative is
  not equivalent to either. Unrecognized annotations or parameter alternatives MUST NOT by themselves
  prevent reading value columns as physical values (COL-3); KEY-1 still applies.

  **Length and magic.** A part shorter than 12 bytes is `invalid_footer`. Otherwise, the reader MUST inspect
  its first and last four bytes. If either is `PARE`, it MUST report `unsupported_encryption`. If neither is
  `PARE` and either is not `PAR1`, it MUST report `invalid_footer`. Otherwise it proceeds with the footer
  checks. These rules determine precedence among length and magic failures; §10 continues to apply to other
  independent faults.
- <a id="check-2"></a>[CHECK-2] **On read**, for every row group a reader reads, whether or not it uses the page index, it MUST
  first check RG-2 to RG-4 (the parts of RG-3 that need page headers, as it reaches each page). For every key
  page it decodes, it MUST check that the page holds exactly the rows its OffsetIndex entry gives it, that
  every key is non-empty (KEY-2) and valid UTF-8 where KEY-6 applies, that the keys obey KEY-3
  within the page and lie within the page's bounds (RG-5), and that the page's keys are consistent with the
  dataset order of every other page it has decoded in the same request, whatever order it decoded them in. A
  page read again, or served from a cache of already checked pages, needs no new check. A reader that
  decodes the key page at an end of a sliced entry's range MUST check the entry's bound at that end (PART-3),
  and PART-8 there when that page also holds the row on the other side of the end (`bounds_mismatch`). Order
  checks across consecutive entries use the last selected key of one entry and the first selected key of the
  next, not the first and last keys of the pages that hold them.
  A failure is reported with its code and ends the request; the reader MAY also mark the dataset unusable.
- <a id="check-3"></a>[CHECK-3] A reader MAY offer an explicit verification that checks every part now (the part checks of
  CHECK-1), and MAY check more, for example by decoding the first key of every row group, or each part's
  first and last key against the manifest. Neither opening nor verification may be required to read every
  row.
- <a id="check-4"></a>[CHECK-4] A successful query does not certify rows the reader did not decode. Full certification is
  validation (§8).
- <a id="check-5"></a>[CHECK-5] Corruption in the Parquet data itself (a page that does not decompress or decode, a malformed
  dictionary, a value count that does not match the rows) is reported as `invalid_parquet` when a reader
  meets it. A failure to read storage is not a refusal of the data, and a valid feature the reader does not
  support is reported as unsupported (§10). Nor is a limit of the reader's own resources: a valid dataset that
  exceeds the memory available, or a maximum the reader applies to a manifest, footer, page, key or result
  (§11), is not thereby invalid, and the reader reports the limit as such, distinct from every refusal code.
  For an indexed key page, failure to decode a complete Thrift page header at the indexed offset is
  `invalid_page_index`. In a decoded header, negative counts or sizes and invalid V2 level lengths are
  `invalid_parquet`, and MUST NOT be reclassified as index disagreement. Otherwise, a non-data page, a
  header-plus-payload extent inconsistent with RG-3, or a valid declared row count differing from the
  indexed interval is `invalid_page_index`. For one indexed page, these classifications take precedence
  over §10's allowance for independent faults. That allowance continues to apply to faults on different pages.
- <a id="check-6"></a>[CHECK-6] A part's bytes are one immutable object (COMMIT-2), and a reader MUST NOT combine bytes of two
  versions of a part: in particular, metadata it keeps from a part (its footer, page indexes, the outcome of
  its checks) MUST NOT be used with the bytes of a replacement, even one of the same size. The storage layer
  is responsible for providing a stable version of each object across reads and retries. A reader MAY rely
  on its source's guarantee of immutable bytes; this rule does not require an independent version probe or
  digest check. If storage reports that a part changed, the reader MUST report a storage error, not a
  refusal. If the report concerns an object used only by an optional accelerator, the reader MUST discard
  that accelerator and follow EXT-3.

## 8. Validation

Validation is a separate procedure. A validator MUST NOT let the indexes it is checking decide which rows it
visits: it enumerates pages and rows independently of the seek path.

| Level | Requires | Checks |
|---|---|---|
| `structural` | – | CHECK-1 for the manifest and every part file, once per file, plus RG-2 to RG-4 for every non-empty row group, reading page headers but not page data |
| `profile` | `structural` | every page of every `key` column chunk, enumerated from the page headers and compared with the OffsetIndex (offsets, sizes, row positions, count: RG-3); every key (KEY-2, KEY-3, KEY-6), checking non-decreasing order over every row (strictly ascending in unique mode); RG-5 for every page; and each entry's exact first and last key and row count against the manifest (PART-3, PART-4, PART-8) |
| `full` | `profile` | every stored column decoded in full: every page decompresses and decodes, and every column holds exactly the row group's row count |
| `digest` | – | `sha256` of every part file that declares one, once per file however many entries name it (PART-5, PART-7); independent of the other levels |

- <a id="val-1"></a>[VAL-1] A validator reports, for each level, whether it completed, failed (with the refusal code), or is
  incomplete (with the reason). A level is complete only if its prerequisite is complete. If a column,
  encoding or codec the level needs is not supported, the level is incomplete, never complete; levels below
  it keep their result, and levels that require it are incomplete. The `digest` level has no prerequisite:
  it reads the bytes of the parts the manifest lists, whether or not they open as Parquet.
- <a id="val-2"></a>[VAL-2] The `digest` level completes when every declared `sha256` matches. It compares each part file's
  digest once, however many entries name the file (they declare one value, PART-7), and reports how many files
  it compared. When no part declares one it completes with nothing checked, and the report says so.
- <a id="val-3"></a>[VAL-3] Validation checks the dataset as stored. It cannot show that the manifest was published
  atomically, or that a producer captured its whole source; such properties belong to producers and their
  extensions.

## 9. Versions

Several version identities move independently:

| Identity | Where | Meaning |
|---|---|---|
| format version | `format_version`, `seekparquet.format_version` | the on-disk contract; 0 for drafts, 1 for this format once final |
| draft revision | `draft_revision`, `seekparquet.draft_revision` | which draft a `format_version` 0 dataset follows |
| specification release | a `spec/v…` tag | an immutable release of this document and its schemas |
| conformance revision | `conformance/suite.json` | an immutable revision of the shared test suite |
| implementation release | a `go/v…` or `java/v…` tag | an implementation's API and code |
| schema id | `schema_id` | the producer's columns; unrelated to everything above |

- <a id="ver-1"></a>[VER-1] An implementation MUST declare the (`format_version`, `draft_revision`) pairs it supports and MUST
  refuse every other pair (`unsupported_version`).
- <a id="ver-2"></a>[VER-2] Draft revision 1 is edited in place until its first release: the first tag of this specification
  (`spec/v1.0.0-draft.1`), or the first implementation release that writes files of this draft for others to
  read, whichever comes first. That release records the version pair it writes and the conformance revision it
  passed ([RELEASING.md](../RELEASING.md)). After it, a change that alters which bytes are valid, what a query
  returns, or the required refusal classifications requires a new draft revision (while in draft) or a new
  format version (after format 1 is final). Adding an accelerator inside `extensions` that obeys EXT-1 and
  EXT-3 alters none of these, and needs no new revision; a change that does alter them cannot be made through
  extensions (EXT-5).
- <a id="ver-3"></a>[VER-3] Draft revision 2 adds sliced entries (§3.3, PART-6 to PART-8,
  [proposal 0002](proposals/0002-row-range-entries.md)), the stamps they accept (STAMP-2), and snapshots of a
  dataset (§2.1, SNAPSHOT-1 to SNAPSHOT-8, [proposal 0003](proposals/0003-snapshots.md)), and is otherwise draft
  revision 1: every valid draft revision 1 manifest is valid as draft revision 2, with the same rows. Snapshots
  add nothing to a manifest or a part file: a manifest of any supported pair may be a snapshot, and snapshot
  discovery is a reader capability, not a version pair. A reader that supports only
  draft revision 1 refuses every draft revision 2 manifest (VER-1), including one with no sliced entry, so a
  writer SHOULD write draft revision 1 when no entry is sliced.

## 10. Refusal codes

When a reader refuses a dataset or ends a request because the data breaks this document, it reports one of
the codes in [refusal-codes.json](refusal-codes.json). Codes are stable; diagnostic text is not part of the
contract. A request that is malformed (QUERY-1) is an invalid request, and a dataset that is valid but uses a
feature the reader does not support is unsupported, with one of the `unsupported_*` codes; neither is a
refusal of the data. A failure to read storage is an error of the environment, not a refusal.

When one dataset has several faults, a reader MAY report any code that applies to a fault it detected.

## 11. Security considerations

A reader handles files from untrusted sources. It MUST bound memory by the sizes the files declare and not
trust them blindly (a page claiming gigabytes, a footer larger than its file), MUST confine part paths to
the dataset root (PART-1), and SHOULD apply limits on manifest size, number of parts and page size that its
users can configure. Reaching such a limit is a limit of the reader, not a refusal of the data (CHECK-5).

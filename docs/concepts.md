# Concepts

This page explains the model behind SeekParquet: what a dataset is, what a query returns, how a reader finds
rows, and what it checks. Every other page links here for its terms. The [specification](../spec/format-1.md)
is the normative text; this page summarizes its rules and cites their requirement IDs.

Statements are of three kinds, and the page says which:

- **Format rules** come from the specification and cite a requirement ID. Every valid dataset and every
  conforming reader obeys them.
- **Implementation behavior** is what the Go and Java readers in this repository do today. Another reader,
  or a later version, may differ.
- **Recommendations** are advice the specification gives with SHOULD, or this documentation gives on its own.

## A dataset in one picture

A **dataset** is a directory, or an object-store prefix, that holds a `manifest.json` and the Parquet files
the manifest lists ([LAYOUT-1](../spec/format-1.md#layout-1)). Those files are the dataset's **parts**. Every
part is an ordinary Parquet file ([§5](../spec/format-1.md#5-part-files)), so other Parquet readers can read
its rows as a table. In draft revision 2 a manifest entry may select only some of a file's rows; see
[row-range entries](#row-range-entries).

```mermaid
flowchart LR
    M["manifest.json<br/>key column, schema id,<br/>parts in key order with<br/>rows, bytes, first and last key"]
    M --> P0["part 0"]
    M --> P1["part 1"]
    M --> P2["part 2"]
    P1 --> RG0["row group 0"]
    P1 --> RG1["row group 1"]
    RG1 --> K["key column chunk"]
    RG1 --> V["value column chunks<br/>(size, mtime, ...)"]
    K --> CI["ColumnIndex<br/>bounds per page"]
    K --> OI["OffsetIndex<br/>where each page is,<br/>its first row"]
    K --> KP["key pages<br/>(at most 1,024 rows recommended)"]
```

The format rules that make this a SeekParquet dataset and not just a set of Parquet files:

- One **key column**, a byte string named by the manifest, sorts every row of the dataset in unsigned byte
  order: within pages, across pages, row groups and parts ([KEY-3](../spec/format-1.md#key-3)).
- The part entries are **key-disjoint** and listed in key order, each with its exact first and last key
  ([PART-3](../spec/format-1.md#part-3), [PART-4](../spec/format-1.md#part-4)), row count and size
  ([§3.3](../spec/format-1.md#33-parts)).
- In every non-empty row group, the key column has a **page index**: a ColumnIndex (bounds per page) and an
  OffsetIndex (location and first row per page) ([RG-2](../spec/format-1.md#rg-2)). Empty row groups may
  appear and are ignored ([§5.2](../spec/format-1.md#52-row-groups-and-the-page-index)).
- Each part's footer carries `seekparquet.*` **stamps** that repeat the manifest's version, schema id and key
  declaration ([STAMP-1](../spec/format-1.md#stamp-1)).
- The manifest is the **commit**: the parts are complete and durable before it is published, it is published
  atomically, and the parts it lists are not modified while it may be read
  ([COMMIT-1](../spec/format-1.md#commit-1), [COMMIT-2](../spec/format-1.md#commit-2)). A dataset is one
  immutable snapshot ([COMMIT-3](../spec/format-1.md#commit-3)).

Columns other than the key are yours: their names, types and meaning belong to the producer, identified by
the manifest's `schema_id` ([COL-1](../spec/format-1.md#col-1)). A part may lack a column that other parts
have ([COL-2](../spec/format-1.md#col-2)).

Recommendation: key pages of at most 1,024 rows ([GEO-1](../spec/format-1.md#geo-1)). Readers accept any page
size.

## Row-range entries

Format rules of draft revision 2 ([VER-3](../spec/format-1.md#ver-3)). Each element of the manifest's `parts` is
a **part entry**. In draft revision 1 an entry selects every row of its file. In draft revision 2 it may
select a contiguous range of its file's rows instead: a **sliced entry**, which adds `first_row` and
`file_rows` ([§3.3](../spec/format-1.md#33-parts)).

Take a dataset of one part, `data/part-00000.parquet`, holding four rows. The rows under `logs/2026/03/` are
produced again, as three rows in a new file. The next version's manifest lists three entries:

| Entry | `path` | `first_row` | `rows` | `file_rows` | Selected keys |
|---|---|---|---|---|---|
| 0 | `data/part-00000.parquet` | 0 | 1 | 4 | `logs/2026/02/a.gz` |
| 1 | `data/replace-00001.parquet` | | 3 | | `logs/2026/03/a.gz` to `logs/2026/03/c.gz` |
| 2 | `data/part-00000.parquet` | 3 | 1 | 4 | `logs/2026/04/a.gz` |

Entry 1 selects its whole file, so it is not sliced. Rows 1 and 2 of `data/part-00000.parquet`, the earlier
rows under `logs/2026/03/`, are not rows of this dataset.

The rules:

- The **rows of a dataset** are the selected rows of its entries, in entry order. A row that no entry selects
  is not a row of the dataset: no query returns it or counts it, and offsets count only rows of the dataset
  ([§3.3](../spec/format-1.md#33-parts)).
- One file may be named by several sliced entries, but not by a sliced entry and an unsliced one
  ([PART-1](../spec/format-1.md#part-1)).
- `first_row` and `file_rows` appear together, and an entry's range lies inside its file
  ([PART-6](../spec/format-1.md#part-6)).
- Entries that name one file agree on its size, row count and digest. Their ranges ascend and do not overlap
  ([PART-7](../spec/format-1.md#part-7)).
- Entries stay in key order with disjoint bounds ([PART-4](../spec/format-1.md#part-4)), so one file's ranges
  may interleave with other files' rows, as entries 0 to 2 do above.
- A range never divides a key group: the key just before it is less than its first key, and the key just after
  it is greater than its last ([PART-8](../spec/format-1.md#part-8)).
- A file named by a sliced entry is a whole, valid part file ([§5](../spec/format-1.md#5-part-files)). Under a
  draft revision 2 manifest, its stamps may give draft revision 1 or 2
  ([STAMP-2](../spec/format-1.md#stamp-2)).

Sliced entries let a new version of a dataset reuse the files of an earlier one. A dataset stays one immutable
snapshot ([COMMIT-3](../spec/format-1.md#commit-3)): a new version is a new manifest, and no file changes.
Replacing a key range then writes the new rows and a manifest, not the parts around them. Implementation
behavior, Go only: `Dataset.ReplaceSpans` returns that manifest; see [replacing a key range](guides/replacing.md).

What sliced entries change in the checks is in [what is checked, and when](#what-is-checked-and-when). A tool that
reads every Parquet file under the root, without the manifest, also reads the rows no entry selects
([§4](../spec/format-1.md#4-commit-and-immutability)).

## Keys and order

A **key** is a non-empty byte string ([KEY-2](../spec/format-1.md#key-2)). Keys compare byte by byte as
unsigned integers from 0 to 255, and a key that is a proper prefix of another sorts first
([§1](../spec/format-1.md#1-conventions)). Keys need not be UTF-8 unless the column is annotated STRING
or legacy UTF8 ([KEY-6](../spec/format-1.md#key-6)). This is the order of `bytes` in Python,
`bytes.Compare` in Go and `Arrays.compareUnsigned` in Java. It is not the order of a string collation, a
locale, or UTF-16 code units.

The manifest declares whether keys are **unique**. With **repeated keys**, consecutive rows with equal keys
form a **key group**. A key group is in file order, chosen by the producer; it may span pages and row
groups, and never spans parts ([KEY-7](../spec/format-1.md#key-7)). Each row has an **offset**: its
zero-based position in its whole key group, always 0 when keys are unique ([PAGE-1](../spec/format-1.md#page-1)).

The **successor** of a prefix `p` is the least byte string greater than every key that begins with `p`. For
`logs/` it is `logs0`. An empty prefix, or one of only `0xFF` bytes, has no successor.

## Queries

The specification defines what a query returns, independent of how a reader finds it
([§6](../spec/format-1.md#6-queries)). Take a dataset with these keys:

| Key |
|---|
| `logs/2026/01/a.gz` |
| `logs/2026/01/b.gz` |
| `logs/2026/02/a.gz` |
| `logs/readme` |
| `photos/cat.jpg` |

| Query | Arguments | Result |
|---|---|---|
| **Range read** ([RANGE-1](../spec/format-1.md#range-1)) | start `logs/2026/01/b.gz` (inclusive), end `photos/` (exclusive) | rows `logs/2026/01/b.gz`, `logs/2026/02/a.gz`, `logs/readme` |
| **Prefix read** | prefix `logs/2026/` | rows `logs/2026/01/a.gz`, `logs/2026/01/b.gz`, `logs/2026/02/a.gz` |
| **Lookup** | key `logs/readme` | the key group of `logs/readme`: one row |
| **Delimited listing** ([LIST-2](../spec/format-1.md#list-2), [LIST-3](../spec/format-1.md#list-3)) | prefix `logs/`, delimiter `/` | common prefix `logs/2026/`, row `logs/readme` |

A range read returns rows in key order, at most a **result limit** of them. Its bounds include or exclude
whole key groups; the result limit may split one. A prefix read is a range read bounded by the prefix and its
successor. A lookup is a range read from a key to that key followed by a `0x00` byte: exactly its key group
([§6.2](../spec/format-1.md#62-range)).

A **delimited listing** works like listing an S3 bucket with a delimiter. Each **candidate row**, a row under
the prefix, before the end bound and after the cursor, becomes either a **row entry**, or, when the rest of its key contains the
delimiter, the **common prefix** up to and including that delimiter. Common prefixes appear once each
([LIST-4](../spec/format-1.md#list-4)). A common prefix carries an **exact row** only when the first candidate
row that rolls up to it has the prefix itself as its key; that row comes with its offset and projected values
([LIST-8](../spec/format-1.md#list-8)). This is how a folder and a folder object come back together.

Every query can **project** columns by name. Each projected column of each row is a value, a null, or
**absent** when the row's part does not have the column ([COL-2](../spec/format-1.md#col-2),
[RANGE-2](../spec/format-1.md#range-2)). Absent is not null.

## Row positions and spans

Implementation behavior, Go only: keys locate rows, and a **row position** names a place in the dataset's row
order. Go `RowPosition` is a boundary before a row, or at the dataset's end; its `Ordinal()` is a zero-based
dataset coordinate, distinct from a row's offset in its key group, and its zero value is unknown. Positions
belong to the `Dataset` handle that made them. Positions count only the rows of the dataset: a row of a file
that no entry selects has none ([row-range entries](#row-range-entries)). A **row span**, Go `RowSpan`,
selects from `Start` inclusive to `End` exclusive; unlike the key-based `Span`, its zero value is invalid input.

A listing gives each entry its candidate rows as a row span (`ListEntry.Rows`), with the boundaries its
traversal established without extra reads. A cursor or end bound inside a common prefix leaves only part of the
prefix in its span. A boundary can be unknown, for example the end of a common prefix the listing did not
pass before its result limit; unknown never means empty or zero. A count of known spans reads nothing
(`Dataset.PlanRows` with no columns, then `Plan.Count`). A fold (`FoldRows`) reduces the projected columns at
those positions with the caller's function; unless asked to check keys, it decodes no key page it was not asked
to project. The [counting guide](guides/counting.md) shows the workflow, the fallback for unknown boundaries,
and what each step reads.

## Pagination

A **cursor** marks where a page ended. A **row cursor** is a key and an offset; a **prefix cursor** is a
common prefix that a listing returned. Repeating the same query with the cursor of the last entry of each page
returns the next page. The pages, joined, equal the unpaginated result exactly, with no gaps and no repeats
([PAGE-2](../spec/format-1.md#page-2)). This is exact because the dataset is immutable.

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Reader
    C->>R: query, limit 2
    R-->>C: entries 1-2
    Note over C: cursor = entry 2's cursor
    C->>R: same query with that cursor
    R-->>C: entries 3-4
    Note over C: cursor = entry 4's cursor
    C->>R: same query with that cursor
    R-->>C: empty page
    Note over C: an empty page ends the results
```

With repeated keys, a page can end inside a key group. Take keys `a`, `a`, `a`, `b`, read with a result limit
of 2:

| Page | Rows (key, offset) | Cursor of the last row |
|---|---|---|
| 1 | (`a`, 0), (`a`, 1) | (`a`, 1) |
| 2 | (`a`, 2), (`b`, 0) | (`b`, 0) |
| 3 | none | |

For listing keys `a/`, `a/`, `a/b` with an empty prefix and delimiter `/`, candidate filtering also
decides the exact row ([LIST-8](../spec/format-1.md#list-8)):

| Cursor | Entry | Exact row (key, offset) |
|---|---|---|
| none | common prefix `a/` | (`a/`, 0) |
| row (`a/`, 0) | common prefix `a/` | (`a/`, 1) |
| row (`a/`, 1) | common prefix `a/` | none; only `a/b` remains a candidate |
| prefix `a/` | none | |

The rules ([PAGE-1](../spec/format-1.md#page-1), [LIST-5](../spec/format-1.md#list-5),
[LIST-6](../spec/format-1.md#list-6)):

- A row comes after the row cursor (`k`, `n`) when its key is greater than `k`, or equal to `k` with an
  offset greater than `n`.
- A prefix cursor skips every key under its common prefix, so the prefix is not returned again. A prefix
  cursor in a range read is an invalid request ([QUERY-1](../spec/format-1.md#query-1)).
- A common prefix appears whenever a candidate row rolls up to it, even if it sorts before a row cursor's key.
  After a row cursor, the row stored at the prefix itself may be excluded from the candidates; the prefix then comes
  back without an exact row.
- A cursor carries a position, not the identity of a dataset or query. A well-formed cursor applied to
  another query or dataset is not an error: the reader compares keys and does not check that the position
  exists.

Stopping on an empty page is always safe. The format allows a page to hold fewer entries than the result
limit (it returns "at most" that many); the current Go and Java readers fill each page to the result limit
unless the results are exhausted.

A **cursor token** is a cursor written as one line of text, for an API that hands cursors to clients:
`spc1.r.<key>.<offset>` or `spc1.p.<prefix>` ([cursor token, version 1](../spec/cursor-token-1.md), a stable
protocol encoding, not part of the format). The current Go and Java readers implement it, and each reads the
other's tokens.

## How a read finds its rows

The format defines results, not an access path ([§6](../spec/format-1.md#6-queries)). It does give the rule
for where a seek may start ([ROUTE-1](../spec/format-1.md#route-1)), and it requires the page index that makes
seeking possible. The diagram is the access path of the Go and Java readers in this repository.

```mermaid
flowchart TD
    A["Manifest bounds, in memory since open:<br/>which parts can hold the keys"] --> B
    B["First touch of each part:<br/>read the footer at the end of the file,<br/>check the part (CHECK-1)"] --> C
    C["Routing probes: for each row group probed,<br/>load its key page index and decode<br/>its first key page to learn its first key"] --> D
    D["In the chosen row group, use ColumnIndex bounds<br/>and OffsetIndex locations to find the first<br/>key page that can hold the start key"] --> E
    E["Decode candidate key pages,<br/>checking each (CHECK-2)"] --> F
    F{"Projected value column<br/>has an OffsetIndex?"}
    F -- yes --> G["Read the value pages<br/>of the returned rows"]
    F -- no --> H["Walk the column's page headers<br/>to find those pages"]
```

This diagram shows logical dependencies, not a fixed number of storage rounds. Routing may probe several row
groups. A Go listing over a non-local Source that seeks forward past a common prefix makes no probe when the
key page indexes it holds prove which row group the seek lands in ([`forward`](../go/scan.go)). What the
reader already holds, speculative reads, and how the storage batches requests all change the requests a read
needs. The readers retain checked footers, key indexes and first keys within their
[limits](reference/limits.md): a **cold** read is the first operation on a freshly
opened dataset; a **warm** read repeats a similar operation on the same open dataset and reuses the footers,
key page indexes and first keys it already loaded.

Shortened page bounds are valid, may overlap, and need not be monotone
([RG-5](../spec/format-1.md#rg-5), [RG-6](../spec/format-1.md#rg-6)). When bounds cannot tell neighboring
pages apart, a seek can decode many pages, up to a whole row group. A broad read can scan all key pages
and projected values in the dataset.

A **tail read** reads the end of a part, where Parquet keeps the footer. A **logical read** is one byte range
the reader asks its storage for; a **physical request** is what the storage sends over the network, which
may merge or split logical reads. A **round** is one set of requests that must finish before the next can
start.

## What is checked, and when

A reader checks what it reads. It does not certify what it skips
([§7](../spec/format-1.md#7-what-readers-check-and-when)).

```mermaid
flowchart LR
    subgraph lifecycle ["Reads through keys"]
        O["Open:<br/>the manifest<br/>(CHECK-1)"] --> T["First touch of a part:<br/>size, footer, stamps,<br/>key column, sorting<br/>(CHECK-1)"]
        T --> R["Read through keys:<br/>key page indexes used,<br/>each key page decoded<br/>(CHECK-2)"]
    end
    subgraph optional ["Called separately, when you choose"]
        V["Verify:<br/>every part now<br/>(CHECK-3)"]
        S["Validate structural"] --> P["Validate profile"] --> F["Validate full"]
        D["Validate digest<br/>(no prerequisite)"]
    end
```

| Stage | Kind | Checks | Does not show |
|---|---|---|---|
| Open | format rule ([CHECK-1](../spec/format-1.md#check-1)) | the manifest is valid and its version pair is supported | anything about the parts |
| First touch | format rule ([CHECK-1](../spec/format-1.md#check-1)) | once per file, however many entries name it: the part exists, has the manifest's size and row count (`file_rows` for a sliced entry), a readable self-contained footer, matching stamps, a valid key column, consistent columns across checked parts, and `sorting_columns` on every non-empty row group | anything inside its pages |
| Read through keys | format rule ([CHECK-2](../spec/format-1.md#check-2)) | each key page index it uses; each key page it decodes: row count, non-empty keys, UTF-8 where KEY-6 applies, order within and across decoded pages, within the page's bounds; every key on a decoded page, the keys of unselected rows included; at the end of a sliced entry, the entry's bound and, when the page also holds the row across the cut, [PART-8](../spec/format-1.md#part-8) | rows it does not decode ([CHECK-4](../spec/format-1.md#check-4)) |
| Verify | optional ([CHECK-3](../spec/format-1.md#check-3)); implementation behavior: Go `Dataset.Verify`, Java `Dataset.verify` | every part now, as first touch would; then each non-empty row group's key page index and first key page, and each part's last key page; each part's first and last key against the manifest; Go: of a sliced entry, the rows just outside its range ([PART-8](../spec/format-1.md#part-8)) | every row; values; digests |
| Validate | a separate procedure ([§8](../spec/format-1.md#8-validation)); Go only | the scope of the requested level: structural metadata and the key pages' indexed headers; every key at profile, with every entry's bounds and [PART-8](../spec/format-1.md#part-8); every stored column at full; declared digests at digest, once per file ([VAL-2](../spec/format-1.md#val-2)) | anything outside that level's scope; how the dataset was published ([VAL-3](../spec/format-1.md#val-3)) |

A **check** is what a read does as it goes. **Verify** checks every part when you call it. **Validate**
checks the scope of a level; see [validating](guides/validating.md).

## Four kinds of error

| Kind | What it establishes | Go | Java |
|---|---|---|---|
| **Refusal** | a fault the reader found in the data, or a dataset version pair the reader does not support (`unsupported_version`); it carries a stable [refusal code](reference/refusal-codes.md) | `*RefusalError` | `RefusalException` |
| **Unsupported** | the reader met a feature it does not implement. It does not certify that the rest of the dataset is valid: the reader may stop before checking anything else | `*UnsupportedError` | `UnsupportedFeatureException` |
| **Limit** | the data or result exceeds a [limit](reference/limits.md) you set, or a capacity of the reader. No fault of the data | `*LimitError` | `LimitExceededException` |
| **Environment** | storage failed, the request was cancelled or invalid, or the dataset was closed. No fault of the data | the storage's or context's error, `ErrObjectChanged`, `ErrInvalidRequest`, `ErrClosed` | `StorageException`, `CancellationException`, `IllegalArgumentException`, `IllegalStateException` |

Go `ErrObjectChanged` and Java `StorageException` caused by `storage.PartChangedException` mean a part's
stored object changed while it was open. This is an environment error, never a refusal; reopen the dataset
([CHECK-6](../spec/format-1.md#check-6)).

[Troubleshooting](guides/troubleshooting.md) says what to do about each code.

## Storage

A reader reads a dataset through a small storage interface: Go `Source`, which opens files by path, and Java
`DatasetStorage`, which reads the manifest and opens parts. A local directory is one implementation; an object
store is another that you write. The format requires a reader never to combine bytes of two versions of a
part, and makes the storage layer responsible for serving one stable version of each object across reads and
retries ([CHECK-6](../spec/format-1.md#check-6)). The Go and Java readers rely on their storage
implementation for that.

### Go reader I/O

The reader selects logical ranges; storage executes physical requests, retries, and byte caching.
Reader metadata reuse and storage caching are separate layers.
See [storage Sources](guides/storage-sources.md) to implement storage,
[remote I/O](guides/remote-io.md) to measure and tune reads, and
the [limits reference](reference/limits.md) for defaults and resource bounds.

## Glossary

- <a id="absent"></a>**absent**: A projected column the row's part does not have. Not null ([COL-2](../spec/format-1.md#col-2)).
- <a id="cache-budget"></a>**cache budget**: A memory bound that never fails an operation; past it the reader evicts cached bytes or stops keeping what it loads. Go `PageIndexCacheMemory` evicts raw page index bytes from the least recently used part. Compare [limit](#limit).
- <a id="candidate-row"></a>**candidate row**: In a listing, a row under the prefix, before the end and after the cursor.
- <a id="check"></a>**check**: What a reader examines as it reads: the manifest on open, a part on first touch, pages as they are decoded (§7).
- <a id="cold"></a>**cold**: The first operation on a freshly opened dataset, before any part has been touched.
- <a id="common-prefix"></a>**common prefix**: A listing entry that stands for every candidate key under it, up to and including the delimiter.
- <a id="cursor"></a>**cursor**: Where a page ended: a row cursor (key and offset) or a prefix cursor (a common prefix).
- <a id="cursor-token"></a>**cursor token**: A cursor as one line of text, `spc1.r.` or `spc1.p.`.
- <a id="dataset"></a>**dataset**: A manifest and the parts it lists: one immutable snapshot.
- <a id="exact-row"></a>**exact row**: The row a common prefix carries when the first candidate row rolling up to it has the prefix as its key ([LIST-8](../spec/format-1.md#list-8)).
- <a id="first-touch"></a>**first touch**: The first operation that uses a part; the part is checked then.
- <a id="key"></a>**key**: A non-empty byte string in the key column, compared in unsigned byte order.
- <a id="key-group"></a>**key group**: Consecutive rows with equal keys, when keys repeat.
- <a id="key-page-index"></a>**key page index**: The page index of the key column: ColumnIndex and OffsetIndex.
- <a id="limit"></a>**limit**: A resource bound that fails the operation exceeding it. Not a refusal. See [limits](reference/limits.md).
- <a id="list-index"></a>**list index**: An optional in-memory structure the Go and Java readers can build to answer wide listings. Not part of the format.
- <a id="logical-read"></a>**logical read**: One byte range the reader asks its storage for.
- <a id="manifest"></a>**manifest**: `manifest.json`: the dataset's commit, listing its part entries with exact bounds, rows and sizes.
- <a id="offset"></a>**offset**: A row's zero-based position in its whole key group.
- <a id="page-index"></a>**page index**: Parquet's ColumnIndex (bounds per page) and OffsetIndex (location and first row per page).
- <a id="part"></a>**part**: One Parquet file of a dataset. Unless sliced entries name it, it covers a key range disjoint from the other parts'.
- <a id="part-entry"></a>**part entry**: One element of the manifest's `parts`: the rows it selects of one part file, with their exact bounds and count.
- <a id="physical-request"></a>**physical request**: What the storage sends over the network for one or more logical reads.
- <a id="refusal"></a>**refusal**: The reader's report, with a stable code, of a fault in the data or of a dataset version it does not support.
- <a id="result-limit"></a>**result limit**: The most entries one query returns. Not a resource [limit](#limit).
- <a id="round"></a>**round**: A set of requests that must complete before the next can start.
- <a id="row-entry"></a>**row entry**: A listing entry that is one row.
- <a id="row-group"></a>**row group**: Parquet's horizontal slice of a part.
- <a id="row-position"></a>**row position**: A dataset-bound boundary before a row, or at the dataset's end; unknown for the zero Go `RowPosition`.
- <a id="row-span"></a>**row span**: Rows between an inclusive start position and an exclusive end position.
- <a id="sliced-entry"></a>**sliced entry**: A part entry that selects a contiguous range of its file's rows, with `first_row` and `file_rows` (draft revision 2).
- <a id="speculative-read"></a>**speculative read**: A read made before it is known to be needed, such as a tail read or listing read-ahead.
- <a id="tail-read"></a>**tail read**: A read of the end of a part, which holds its footer.
- <a id="unsupported"></a>**unsupported**: A feature, in the data or a request, that the reader does not implement. Says nothing about the rest of the data.
- <a id="validate"></a>**validate**: The separate procedure that checks the scope of one of four levels (§8). Go only.
- <a id="value-only-scan"></a>**value-only scan**: A scan of projected columns at planned row positions, without implicit key decoding or equal-key offsets.
- <a id="verify"></a>**verify**: Check every part now ([CHECK-3](../spec/format-1.md#check-3)): Go `Dataset.Verify`, Java `Dataset.verify`.
- <a id="warm"></a>**warm**: An operation on a dataset that earlier operations already loaded footers and key page indexes for.

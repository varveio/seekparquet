# Operate a reader

Reuse a `Dataset` for an immutable snapshot, and size the process for the parts it touches.
The [limits reference](../reference/limits.md) owns defaults; the
[statistics reference](../reference/read-stats.md) owns counter definitions.
Examples are in Go; each section ends with how the Java reader differs, and the
[parity table](../reference/parity.md) maps the names.

## Keep a dataset open for a snapshot

Share a dataset across goroutines; completed part checks and decoded indexes are shared
([`Dataset`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset)). Close it when the snapshot leaves service.
A new version of a dataset is a new manifest: open it as another `Dataset`, by `OpenOptions.ManifestPath` when it
is not `manifest.json` ([replacing a key range](replacing.md#store-the-manifest-and-open-it)).

| Retained state | Lifetime and accounting |
|---|---|
| Open part files and checked footers | Retained until close; size for every successfully checked part touched ([implementation](../../go/reader.go)) |
| Key page indexes and row-group first-key bytes | `Limits.IndexMemory`; an admission failure reports `LimitError` |
| Decoded projected OffsetIndex locations | `Limits.OffsetIndexMemory`; beyond this cache budget, operations load locations without retaining them |
| Raw page index bytes from tail reads | `Limits.PageIndexCacheMemory`; eviction affects subsequent logical reads |
| Storage byte cache | Owned and accounted by your Source, outside reader cache budgets |

See [`Limits`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Limits) for exclusions. There is no aggregate bound on dataset metadata.
Footers and open part files have no eviction policy; index budgets do not bound them.
An `OpenDir` dataset holds one file descriptor per retained part file, however many entries name it, and its root.
`Verify` touches all parts. A broad scan or verification can exhaust descriptors even when each part is small
([part ownership](../../go/reader.go), [local files](../../go/dir.go)).
Size for the largest touched-part set; opening a fresh dataset for the same broad operation does not reduce that set.
No limit refuses such a pass early, and nothing is evicted: this is a known limitation.

**Java:** the same holds. `storage.LocalStorage` keeps a file channel per touched part, and on POSIX systems a
directory handle too. There is no counterpart of `PageIndexCacheMemory`: Java keeps no raw page index bytes.

## Choose resource limits

Set limits from your producer's geometry, expected result size, and acceptable service concurrency.
These illustrative profiles are accepted at open; they are not universal deployment presets.

**Go**

<!-- snippet: go/example_reading_test.go#ExampleLimits_untrusted -->
```go
// Illustrative admission profiles. Match them to your producer and workload.
profiles := []struct {
	name   string
	limits seekparquet.Limits
}{
	{"local trusted", seekparquet.Limits{}},
	{"remote untrusted", seekparquet.Limits{ManifestBytes: 1 << 20, Parts: 100, FooterBytes: 1 << 20, PageBytes: 4 << 20, PageValues: 1 << 16, PageMemory: 16 << 20, IndexMemory: 16 << 20}},
	{"memory tight", seekparquet.Limits{PageBytes: 1 << 20, PageValues: 1 << 14, PageMemory: 4 << 20, IndexMemory: 4 << 20, OffsetIndexMemory: 1, PageIndexCacheMemory: 1}},
}
for _, profile := range profiles {
	d, err := seekparquet.OpenDir(context.Background(), "../conformance/datasets/multipart", seekparquet.OpenOptions{Limits: profile.limits})
	if err != nil {
		log.Fatal(err)
	}
	_, err = d.Rows(context.Background(), seekparquet.Query{Limit: 1}, nil)
	closeErr := d.Close()
	if err != nil {
		log.Fatal(err)
	}
	if closeErr != nil {
		log.Fatal(closeErr)
	}
	fmt.Println(profile.name, "read succeeds")
}
// Output:
// local trusted read succeeds
// remote untrusted read succeeds
// memory tight read succeeds
```
<!-- /snippet -->

| Profile | What to decide |
|---|---|
| Local trusted | Whether defaults fit your producer; broad reads still retain touched-part metadata and handles |
| Remote untrusted | Accepted manifest, footer, page, and decoded-page sizes; maximum parts and admitted concurrent operations |
| Memory tight | Smaller decoded pages and index retention; small positive cache budgets trade reuse for reads |

Zero fields select defaults. A negative field is an invalid request, before any read, when opening, validating or
parsing a manifest ([`Limits`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Limits)).
A zero cache budget does not disable retention. Small positive values constrain admission.
A `LimitError` reports reader policy or capacity, rather than a format refusal.
See [troubleshooting](troubleshooting.md) before raising a limit.

Treat a remote or third-party dataset as untrusted input. Every size a file declares (manifest, footer, page
index, page header, page, value count) is checked against `Limits` before anything is allocated for it, and
Thrift structures are walked with a bounded decoder, nesting included, before they are decoded. Every page
the reader decodes is one it located itself, through a checked OffsetIndex entry or by walking page headers.
A page must decompress to exactly its declared size, and the value counts its encodings declare are checked
against its header before decoders allocate. A panic inside parquet-go on a hostile footer or page is
reported as `invalid_footer` or `invalid_parquet` as a last line of defense. Dataset row positions are signed
64-bit, so opening fails with a `LimitError` (`LimitDatasetRows`) when the manifest's row counts sum past
2^63-1; this fixed capacity does not make the manifest invalid.

**Java:** limits are built with `Limits.builder()`; a negative setting is `IllegalArgumentException` when
built, not at open. The same bounded decoding and fixed capacities apply.

## Account for per-operation memory

Use `Limits.PageMemory` as a per-page estimate, then allow for scratch, windows, results, and concurrency.
The estimates below come from [`Limits`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Limits) and the
[page accounting implementation](../../go/limits.go).

| Component | Estimate or sizing method |
|---|---|
| Required scalar page | Decoded value slots × value count + decoded byte payload |
| Optional scalar page | Slots for non-null values and row-aligned values + decoded byte payload |
| Key page | Byte payload plus offsets or dictionary indexes; `PageMemory` uses the conservative scalar estimate |
| Projected scratch | High-water capacity retained per projected column until the operation ends; allow for header and dictionary buffers too |
| Fetched, undecoded windows | See [`ReadPolicy`](https://pkg.go.dev/github.com/varveio/seekparquet/go#ReadPolicy) for the retention bound and exclusions |
| Parts fetched ahead by planning, `Verify` or `BuildListIndex` over a Source | Up to 64 parts' ends, `ReadPolicy.MetadataPrefetchBytes` each (128 MiB at the default 2 MiB), and as many open files, until each part is checked; for each such operation running, though operations over the same unchecked parts share them |
| Owning rows and values | Result cardinality × actual key/value sizes; use `Scan` to process borrowed batches |
| Concurrent operations or shards | Sum their independent scratch, decoded pages, windows, and results |

The estimate counts 24 bytes per decoded value, which takes 8; the optional-page estimate allows two slots per value
([`Limits`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Limits)). Use this as accounting guidance, not a total-heap formula.
`PageMemory` does not bound an operation's high-water scratch, or the dataset's total memory.
Bound admitted concurrency and owning result sizes in your application too.

Not guaranteed: a process memory ceiling from any single `Limits` field, or lower wire traffic from a smaller reader cache.
Storage caching and request execution have their own accounting.

Buffer reuse is per call. `Dataset.Scan` and `Plan.Scan` decode key pages into one buffer set of their own,
each page overwriting the one before once the callbacks borrowing it have returned; every other read (`Rows`,
`Get`, `List`, routing and planning probes, `Verify`, the list index) decodes each key page into storage of its
own. Projected value pages reuse buffers within each call, across row groups, and the call keeps each
projection slot's largest buffers until it returns. Page header buffers can hold up to 16 MiB, bounded by
`MetadataMemory`. No scratch is shared between calls.

**Java:** the limits have Go's defaults, but Java estimates decoding memory its own way, so the two readers
need not refuse the same pages. Java's `pageMemory` counts a slot per value by representation (boolean 1,
int 4, long 8, byte array 24 bytes), a null flag per row for an optional column, the bytes of a byte-array
arena, and 80 bytes per entry plus its bytes twice for a byte-array dictionary; at the default, a byte-array
dictionary near both `pageValues` and `pageBytes` can exceed it. `metadataMemory` is charged as the Thrift
decoder reads, before each allocation: 96 bytes per structure (48 for an OffsetIndex and its page locations),
32 per unknown enum value recorded, 16 per list element (32 per map entry), 48 plus the length of each binary,
and 48 plus twice the encoded length of each string. Each projected column slot can keep up to about
4 × `pageBytes` of byte buffers per request (decompressed page, V2 levels, a delta arena and dictionary
output), each at its high-water capacity until the request ends; at the default 64 MiB that is about 256 MiB
per column. `offsetIndexMemory` charges 32 bytes per kept page and 64 per kept chunk, as Go does.

## Verify before serving reads

Call [`Dataset.Verify`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset.Verify) when you want checks across all parts before serving queries.
It checks part metadata, key page indexes, row-group first key pages, and part endpoints
([CHECK-3](../../spec/format-1.md#check-3)). It performs concurrent fetching with checks reported in manifest and row-group order.
Account for all touched footers and files before calling it.
Reads can run concurrently with verification; they share the checked metadata ([`Dataset`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset)).

Not guaranteed: verification of every row or digest. Use [validation](validating.md) for those tasks
([CHECK-4](../../spec/format-1.md#check-4), [PART-5](../../spec/format-1.md#part-5)).

## Build a list index for wide listings

Call `BuildListIndex` when slash-delimited listings justify decoding the dataset's keys to retain prefix-run anchors.

**Go**

<!-- snippet: go/example_reading_test.go#ExampleDataset_BuildListIndex -->
```go
ctx := context.Background()
d, err := seekparquet.OpenDir(ctx, "../conformance/datasets/multipart", seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
built, err := d.BuildListIndex(ctx, seekparquet.ListIndexOptions{MaxBytes: 1 << 20, Workers: 1, MaxChangesPerPage: 8})
if err != nil {
	log.Fatal(err)
}
fmt.Println("has index:", built.HasIndex)
fmt.Println("within cache budget:", built.Bytes <= built.Options.MaxBytes)
entries, err := d.List(ctx, seekparquet.ListQuery{Prefix: []byte("logs/2026/"), Delimiter: '/', Limit: 4}, nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println("entries:", len(entries))
// Output:
// has index: true
// within cache budget: true
// entries: 3
```
<!-- /snippet -->

The build is optional and separate from open. `MaxBytes` bounds retained list-index storage;
`Workers` bounds concurrently decoded row groups; `MaxChangesPerPage` omits boundaries from denser pages.
The accounting formula lives on [`ListIndexOptions`](https://pkg.go.dev/github.com/varveio/seekparquet/go#ListIndexOptions).
Inspect `HasIndex`, `BudgetExhausted`, `GroupsSkipped`, `GroupsFailed`, and `PartsFailed` after the build
([`ListIndexStats`](https://pkg.go.dev/github.com/varveio/seekparquet/go#ListIndexStats)). Whole row groups are admitted in dataset order until the next exceeds the cache budget.
Data refusals and unsupported features omit affected row groups; storage failures and resource limits fail the attempt.
Cancellation discards the attempt. See [`Dataset.BuildListIndex`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset.BuildListIndex) for retry and publication semantics.

A nonempty successful build is reused by later calls. Compare `Options` and `OptionsMismatch` before assuming a different configuration took effect.
Listings still use their ordinary checks and fall back when an index entry cannot answer safely.
Export `ListIndexSkips` alongside `ListIndexDelimiter`, `ListIndexMissingGroup`, `ListIndexDensePage`, and `ListIndexUnsafeRun` to explain declines.

`MaxBytes` bounds the retained index, not the build's peak memory. Allow roughly
`Workers` × 2 × `MaxBytes` for candidate buffers and compaction, plus the retained index, one page's boundary
expansion per worker, transient page indexes, decoding buffers and part footers under the ordinary limits.
Oversized single keys or pages can exceed that estimate. Build-only page indexes and first keys are transient
and never consume `Limits.IndexMemory`. With an index built, `/` listings do not read ahead, including in a
row group the index declines; other delimiters read ahead as usual.

Whether the default `MaxChangesPerPage` helps depends on your key shapes:

- **Common prefixes that span many pages:** few pages hold more boundaries than the limit, and the index answers
  most skips.
- **Many small common prefixes per page:** when every key page under the listed prefix is over the limit, every
  skip declines (`ListIndexDensePage`). The listing then decodes the same key pages as without an index.

Raising `MaxChangesPerPage` lets the second kind of listing skip too, down to one key page in the listings we
checked. Two costs come with it:

- **Memory grows with the number of boundaries kept.** At 2,000, the index of one inventory of 10.9 million keys
  took 215 MiB by `ListIndexStats.Bytes`, and needed `MaxBytes` raised with it (checked with `go/v0.5.0`,
  December 2026). Under the default budget most of its row groups stayed unindexed (`BudgetExhausted`), and the
  listing gained nothing.
- **Some listings get slower.** Searching the kept boundaries can cost more than decoding the pages it saves.
  Paging through thousands of common prefixes of about two keys each was slower with the raised limit than with
  no index, though it decoded fewer key pages.

Measure with `ReadStats` and elapsed time on your own key shapes before raising the limit or the budget.

Not guaranteed: an index for every row group, a decode-free listing, or reduced latency for your workload.
Benchmark build cost and steady-state listings separately ([benchmark recipes](../dev/benchmarks.md#list-index)).

**Java:** `Dataset.buildListIndex(ListIndexOptions, Cancellation)` builds the same index with the same
defaults and byte accounting. It returns its `ListIndexStats` and delivers no `ReadStats`; a failed build
reports nothing.

## Coordinate concurrency, cancellation, and close

Give concurrent operations their own contexts, scratch in callbacks, and result destinations.
See [`Dataset`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset) and [`ReadStats`](https://pkg.go.dev/github.com/varveio/seekparquet/go#ReadStats) for concurrency contracts.
Your Source governs physical scheduling, connection limits, retries, and storage-specific observation.
The reader's internal scheduling is not a caller-configured concurrency limit.

See [`ContextBinder`](https://pkg.go.dev/github.com/varveio/seekparquet/go#ContextBinder) and [`RangeReader`](https://pkg.go.dev/github.com/varveio/seekparquet/go#RangeReader) for operation-context contracts.

On shutdown, stop admitting work, close the dataset, then release your Source.
See [`Dataset.Close`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset.Close) for shutdown semantics and [`Dataset.Scan`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset.Scan) for callback restrictions.

**Java:** `Dataset` is safe for concurrent requests from many threads; footers and checked page indexes are
shared and immutable once loaded, and concurrent first touches of a part wait for one check. Queries,
results, `Bytes`, `Manifest` and `Value`s are immutable; query builders are not thread-safe. Cancellation is
an explicit `Cancellation`, passed in `ReadOptions` and to every storage read, plus thread interruption;
either ends the request with `CancellationException`. `Dataset.close()` cancels the requests in progress,
waits for them to return, then closes the part sources; closing from inside a request's own visitor fails
with `IllegalStateException`.

## Monitor reader work and storage work separately

Export operation duration, errors by class/code, `PartsOpened`, `SourceReads`, `SourceBytes`,
`KeyPagesDecoded`, and `ValuePagesDecoded`. Add `IndexLoads`, `MetadataHitBytes`, and `RequestMemoHitBytes` when investigating reuse.
Use `ReadAheadUnused` and `ReadAheadUnusedBytes` to assess speculative listing reads.
Record labels with bounded cardinality; avoid putting arbitrary keys into metric labels.

Instrument physical requests, wire bytes, retries, queueing, and byte-cache hits in your Source.
A logical batch count does not establish a physical request count.
See [remote I/O](remote-io.md) for a measurement workflow and
[read statistics](../reference/read-stats.md) for exact counter scope.

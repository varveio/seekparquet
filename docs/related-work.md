# Related work

SeekParquet does not invent sorted Parquet, page-index seeks, or SSTables. It packages established techniques
as a portable, engine-neutral contract with a shared conformance suite. This page lists the closest work and
how SeekParquet differs, so you can choose the right tool.

## Parquet itself

Parquet's [page index](https://github.com/apache/parquet-format/blob/master/PageIndex.md) (ColumnIndex and
OffsetIndex) and the `sorting_columns` field already allow a reader to navigate a sorted column. They are
optional, they stop at the edge of one file, and nothing guarantees that a file which declares sorting is
sorted. SeekParquet requires them on the key column, defines the dataset across files, and defines what a
reader checks.

Several engines read the page index for a predicate on a sorted key, so a lookup in them decodes a few pages
instead of a row group. We checked these versions in December 2026:

| For a key predicate | Checked |
|---|---|
| Prune pages with the page index | DuckDB 2.0.1 (by default; 2.0.0 does not), ClickHouse 26.12, DataFusion 56.1.0, Doris 4.2.0, parquet-java 1.18.2, and Trino 484 and Spark 4.3.0 on a key annotated as a string |
| Prune by row-group statistics only | pyarrow 27.0.0, Polars 2.2.0, Daft 0.7.26 |

A reader that knows the profile adds three operations that use the key order. Over the same files, in the plain
queries we checked:

- **Stopping an ordered range at its limit.** DuckDB, ClickHouse, Trino and Doris read on past the rows that
  `ORDER BY key LIMIT 100` returns. DataFusion plans an ordered scan without a sort, but its limit did not stop
  page reads.
- **Listing with a delimiter.** The grouped queries read every key under the prefix. A SeekParquet listing
  skips the pages wholly under each common prefix.
- **Counting a key range from row positions.** DuckDB, ClickHouse, Trino, Spark and Doris decode the keys of
  the range. DataFusion with filter pushdown counts whole row groups from metadata and decodes the others.

These describe plain queries, not what is possible. A client that picks the files itself, sends one query per
step or reads page bounds can recover part of this in some engines. A purpose-built reader on arrow-rs or
parquet-java can skip the same pages.

An analytical engine reading the same files is often the better tool for whole-table scans and for aggregates
with a selective filter on a value column. It prunes on value-column statistics and scans in parallel; the
SeekParquet reader prunes by key only. One statement that looks up hundreds of keys can also beat a loop of
single lookups, depending on the engine and the data. Compare them on your own queries.

## Profiles on Parquet

[GeoParquet](https://github.com/opengeospatial/geoparquet) is the model for a profile: plain Parquet plus
metadata conventions, readable by any Parquet reader, with a specification, example files and validators.
SeekParquet follows the same approach for key order.

## Engines that store sorted Parquet internally

- [GreptimeDB](https://docs.greptime.com/contributor-guide/datanode/storage-engine/) stores immutable Parquet
  SST files ordered by primary key and time, with per-file key ranges in its manifest.
- [NamiDB](https://github.com/namidb/namidb/blob/main/docs/rfc/002-sst-format.md) stores node SSTs as Parquet
  sorted by node id, uses the page index for point lookups, and records key ranges in its manifest.
- [HoraeDB](https://github.com/apache/horaedb) has used Parquet SSTs with page-index pruning.
- [merutable](https://github.com/salesforce-misc/merutable) is an embeddable LSM engine whose SSTs are Parquet
  files, with an Iceberg view for analytics.

These are storage engines. Their files belong to the engine: levels overlap and are merged on read, rows carry
versions or tombstones, and reading the files directly can show duplicates or deleted rows. A SeekParquet
dataset is a snapshot. Every selected row is live. See [keys and order](concepts.md#keys-and-order) for
uniqueness and repeated keys. With an unsliced snapshot, you can read its listed files directly to get the
dataset's rows. With [sliced entries](concepts.md#row-range-entries), reading whole files can include
unselected rows. Scanning the entire root can also include files from other snapshots. There is no engine to
run.

## External indexes over Parquet

[Random Access Parquet](https://engineering.atspotify.com/2026/7/indexing-the-data-lake-for-online-point-queries)
(Spotify) keeps an external index that maps lookup keys to files and rows in ordinary Parquet. It works on
existing, unsorted files and supports several lookup keys. SeekParquet needs no separate index to build or
keep in sync, because its index is standard Parquet metadata inside each file, but it requires the data to be
sorted by one key. Prefer an external index for point lookups over data you cannot rewrite.

Published projects near this approach, as of December 2026:

- [Pique](https://github.com/state-vector/pique-rs) (checked at 0.1.7) builds a sorted key index in sidecar
  files beside the Parquet files. Its API ships exact-key lookup, without ranges, listings or counts.
- [Infino](https://infino.ai/) (checked at 1.4.4) is a search engine that embeds its indexes in valid Parquet
  files listed by a manifest. Data is ingested into its own files.
- [parquet_aramid](https://crates.io/crates/parquet_aramid) (checked at 0.4.1) reads existing Parquet files as a
  key-value store, using file, row-group and page indexes. It did not prune on a byte-string key, and has no
  ranges or listings.

## SSTables on other containers

Hadoop's `MapFile` (a sorted SequenceFile plus a separate index file) and Avro's `SortedKeyValueFile` (a
sorted data file plus an index file) apply the same idea to row-oriented containers. HBase's
[HFile](https://hbase.apache.org/docs/hfile-format/) keeps its block index inside the file. All three are
row-oriented and are not read directly by today's analytics engines; Parquet stores data by column and is.

## Table formats

Apache Iceberg, Delta Lake and Apache Hudi manage tables: snapshots, schema evolution, deletes, catalogs.
Their sort orders are advisory and their metadata prunes whole files; page-level skipping, where it happens,
is up to the engine reading the [Parquet files](#parquet-itself). They solve a
broader problem, and no table format guarantees key order across files or defines listing semantics.
SeekParquet files are valid Parquet data files, so a table format can reference them, as long as nothing
rewrites them outside the profile.

## What SeekParquet adds

The combination: an engine-neutral profile with standard page indexes, a multi-part dataset committed by a
manifest with exact key bounds, S3-style prefix and delimiter listing, explicit refusal behavior, and a small
reader. We found no published project combining these, which is not a claim that none exists.

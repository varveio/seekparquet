# SeekParquet

**A sorted-key profile for Apache Parquet.**

[Read & list](#read-list-and-count) · [Produce](#produce-a-dataset) · [Validate](#check-a-dataset-or-an-implementation) · [Spec](spec/format-1.md) · [Go](go/README.md) · [Java](java/README.md) · [Varve](https://github.com/varveio/varve)

[![CI](https://github.com/varveio/seekparquet/actions/workflows/ci.yml/badge.svg)](https://github.com/varveio/seekparquet/actions/workflows/ci.yml)
[![Go release](https://img.shields.io/github/v/release/varveio/seekparquet?label=Go%20release&color=143c44)](https://github.com/varveio/seekparquet/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/varveio/seekparquet/go.svg)](https://pkg.go.dev/github.com/varveio/seekparquet/go)
[![Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-143c44)](LICENSE)

A SeekParquet dataset is a snapshot of rows from ordinary Parquet files, sorted by one byte-string key column.
Its [manifest](spec/format-1.md#3-the-manifest) commits key-disjoint entries in key order with exact key bounds,
and every file carries a Parquet page index on its key column. Built at [Varve](https://github.com/varveio/varve)
for large immutable keyspaces on object storage (such as multi-million-object S3 inventories), a reader that
knows the profile can query byte ranges without running a query engine or catalog:

- **Direct key, range and delimiter reads:** Look up a key, scan a range or prefix, list a prefix with a delimiter S3 style, or resume scans and listings from a cursor, reading only the manifest, touched footers and page indexes, and candidate pages (broad reads can still scan the dataset).
- **Prefix counts and folds:** Count rows under a prefix from row positions without decoding value columns; the Go reader also folds matching columns with your own function.
- **Plain Parquet compatibility:** Read an unsliced snapshot's listed files as a normal table in DuckDB, Spark, pyarrow or Trino (with [sliced entries](docs/concepts.md#row-range-entries), reading whole files can include unselected rows; use a manifest-aware reader or rewrite into unsliced parts).
- **Pluggable storage:** A local directory implementation ships; an object store is an implementation you write. For S3, GCS and Azure Blob, [Swath](https://github.com/varveio/swath) publishes one ([storage](docs/guides/storage-sources.md#use-a-published-object-store-source)).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/seekparquet-lookup-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/images/seekparquet-lookup-light.svg">
  <img alt="SeekParquet lookup path from snapshot manifest to Parquet page index to candidate pages" src="docs/images/seekparquet-lookup-light.svg">
</picture>

<!-- generated: status -->
> **Pre-release.** Format 1 is a draft: draft revision 2, stored on disk as `format_version` 0 so that a draft file is never mistaken for a final one. The conformance suite is at revision `0.1.0-draft.7`. The Go module has version 0 releases ([changelog](go/CHANGELOG.md)); the Java reader has none. This documentation describes `main`, which may be ahead of the latest release. See [compatibility](docs/reference/compatibility.md) for what is stable.
<!-- /generated -->

## Read, list and count

Add the Go reader module:

```sh
go get github.com/varveio/seekparquet/go@v0.5.0
```

From `go/` in a repository checkout, this example opens a conformance-suite fixture, reads the first keys under a prefix, then lists its subfolders two per page:

<!-- snippet: go/example_docs_test.go#Example_readme -->
```go
ctx := context.Background()
d, err := seekparquet.OpenDir(ctx, "../conformance/datasets/multipart", seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()

// The first three keys under a prefix.
q := seekparquet.Query{Selection: seekparquet.Selection{Span: seekparquet.PrefixSpan([]byte("logs/2026/01/"))}, Limit: 3}
rows, err := d.Rows(ctx, q, nil)
if err != nil {
	log.Fatal(err)
}
for _, row := range rows {
	fmt.Printf("row %s\n", row.Key)
}

// Common prefixes under logs/2026/, two per page, resuming from a cursor.
list := seekparquet.ListQuery{Prefix: []byte("logs/2026/"), Delimiter: '/', Limit: 2}
for page := 1; ; page++ {
	entries, err := d.List(ctx, list, nil)
	if err != nil {
		log.Fatal(err)
	}
	if len(entries) == 0 {
		break
	}
	for _, e := range entries {
		fmt.Printf("page %d: %s\n", page, e.Bytes())
	}
	list.Cursor = entries[len(entries)-1].Cursor()
}
// Output:
// row logs/2026/01/f000.gz
// row logs/2026/01/f001.gz
// row logs/2026/01/f002.gz
// page 1: logs/2026/01/
// page 1: logs/2026/02/
// page 2: logs/2026/03/
```
<!-- /snippet -->

- Run it in five minutes: [quickstart](docs/quickstart.md).
- Go: [README](go/README.md) and the [reading guide](docs/guides/reading.md). For counts and folds by prefix,
  [counting](docs/guides/counting.md).
- Java: the [Java README](java/README.md) has the same example and states what the Java reader lacks.
- From an object store: [storage](docs/guides/storage-sources.md) and [remote I/O](docs/guides/remote-io.md).

## Produce a dataset

Sort rows by key, write parts with the profile's metadata, then publish the manifest last. Go's `write` and
`local` packages enforce the profile; other languages follow the recipe, for example with pyarrow.

- [Producing datasets](docs/guides/producing.md): the recipe, the Go writer, geometry and a pyarrow recipe.
- [Replacing a key range](docs/guides/replacing.md): a new version of a dataset that reuses the earlier files.

## Check a dataset or an implementation

Validate a dataset at the specification's four levels with the Go command, from the repository root (`-C go`
runs inside the Go module, so the path is relative to `go/`):

```sh
go -C go run ./cmd/seekparquet validate ../conformance/datasets/multipart
```

Qualify an implementation with the language-neutral conformance suite and its adapter protocol:

```sh
python3 conformance/harness/run.py --adapter "go -C go run ./internal/cmd/conformance"
```

- [Validating datasets](docs/guides/validating.md): levels, exit status, the report.
- [Conformance suite](conformance/README.md): targets, fixtures, writing an adapter.
- [Troubleshooting](docs/guides/troubleshooting.md): every refusal, unsupported and limit code.

## What it adds to Parquet

| Parquet offers | SeekParquet requires |
|---|---|
| `sorting_columns`, an optional per-row-group sort declaration | one key column, declared in `sorting_columns` and sorted in unsigned byte order across the whole dataset: strictly ascending when the manifest declares keys unique, otherwise in key groups of equal keys that never cross parts |
| an optional page index | a ColumnIndex and OffsetIndex on the key column of every non-empty row group |
| nothing across files | key-disjoint parts, in order, committed by a manifest with exact bounds, row counts and sizes |
| no query semantics | range, prefix and delimited-listing semantics, pagination, and named refusal codes when a dataset does not meet the profile |

SeekParquet is for immutable, listing-shaped snapshots: inventories, and derived or cross-store listings that
carry extra columns. It does not update or delete in place, and it is neither a query engine nor a table
format. [Workload fit](docs/background/workload-fit.md) says when to use something else, and
[related work](docs/related-work.md) compares it with alternatives.

## Specification and implementations

- [Specification](spec/format-1.md), the only normative text, with the [implementer's guide](spec/IMPLEMENTING.md)
  and [proposals](spec/proposals/).
- [Concepts](docs/concepts.md): the model in plain terms, and every page in the [documentation index](docs/README.md).

| | Go | Java |
|---|---|---|
| Module | `github.com/varveio/seekparquet/go` | `io.varve:seekparquet`, built from source |
| Format | draft revisions 1 and 2 | draft revision 1 |
| Requires | Go 1.26 or later | JDK 21 or later |
| Reads, lists, plans, verifies | yes | yes |
| Planned selection counts | yes | yes |
| Counts by row position and folds | yes | no |
| Writes and validates | yes | no |
| Conformance | `reader` and the four validator targets | `reader` |

[swath](https://github.com/varveio/swath), a parallel object-store and filesystem lister, writes its listings
in this format, and [varve](https://github.com/varveio/varve) uses it to browse and query saved storage
inventories; SeekParquet grew out of that work.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md); specification changes go through [proposals](spec/proposals/).
Security reports: [SECURITY.md](SECURITY.md). Contact: oss@varve.io. Licensed under the Apache License 2.0
([LICENSE](LICENSE), [NOTICE](NOTICE)).

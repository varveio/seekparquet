# Replace a key range

This guide is for code that makes a new version of a dataset in which the rows of some key ranges are
replaced. The new version reuses the files of the old one: you write only the new rows and a manifest. The
model is in [row-range entries](../concepts.md#row-range-entries); the rules are in the
[specification](../../spec/format-1.md#33-parts).

Replacing is Go only, and its result is usually format 1, draft revision 2 (on disk `format_version` 0,
`draft_revision` 2). The Java reader reads draft revision 1 only; see [compatibility](#compatibility).

## The workflow

1. **Write the new rows** of the key ranges as one or more part files under the dataset root, in key order,
   with the existing writer.
2. **Call [`Dataset.ReplaceSpans`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Dataset.ReplaceSpans)**
   with the key spans and the files. It returns the manifest of the next
   version and writes nothing.
3. **Store the manifest** as the dataset's next snapshot, under its digest, and point `CURRENT` at it
   ([publish a snapshot](#publish-a-snapshot)), so that every reader that opens the root reads it. Or store it
   under a name of your own and open it with
   [`OpenOptions.ManifestPath`](https://pkg.go.dev/github.com/varveio/seekparquet/go#OpenOptions).

The earlier manifest and every file stay as they are. Keeping or deleting them is yours, within
[SNAPSHOT-8](../../spec/format-1.md#snapshot-8).

## Replace the rows under a prefix

Write the new rows with `write.NewPart`, publish the file, then pass a `PrefixSpan` and the file's path to
`ReplaceSpans`.

**Go**

<!-- snippet: go/example_rowrange_test.go#ExampleDataset_ReplaceSpans -->
```go
ctx := context.Background()
// A dataset of one part, data/part-00000.parquet, with four rows of size 1.
dir, root, remove := newLogs()
defer remove()

// 1. Write the new rows of logs/2026/03/ as a part file under the root,
// with the dataset's key and schema id, and publish it durably.
f, err := root.Create("data/replace-00001.parquet.tmp")
if err != nil {
	log.Fatal(err)
}
schema := parquet.SchemaOf(new(logEvent))
w, err := write.NewPart(f, schema, write.PartOptions{Key: logKey, SchemaID: logSchemaID})
if err != nil {
	log.Fatal(err)
}
for _, k := range []string{"logs/2026/03/a.gz", "logs/2026/03/b.gz", "logs/2026/03/c.gz"} {
	row := logEvent{Key: []byte(k), Size: 2}
	if _, err := w.WriteRows([]parquet.Row{schema.Deconstruct(nil, &row)}); err != nil {
		log.Fatal(err)
	}
}
part, err := w.Seal()
if err != nil {
	log.Fatal(err)
}
part.File.Path = "data/replace-00001.parquet"
if err := local.PublishPart(local.Ops{Root: root}, "data/replace-00001.parquet.tmp", part.File.Path); err != nil {
	log.Fatal(err)
}

// 2. Ask the dataset for the manifest of its next version.
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
var st seekparquet.ReadStats
m, err := d.ReplaceSpans(ctx,
	[]seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))},
	[]seekparquet.Replacement{{Path: part.File.Path, SHA256: part.File.SHA256}},
	&st)
if err != nil {
	log.Fatal(err)
}
fmt.Println("draft revision", m.Version.DraftRevision)
for _, e := range m.Parts {
	fmt.Printf("%s rows %d to %d of %d, sliced %t\n", e.File.Path, e.FirstRow, e.FirstRow+e.Rows, e.File.Rows, e.Sliced())
}
fmt.Println("value pages read:", st.ValuePagesDecoded)
// Output:
// draft revision 2
// data/part-00000.parquet rows 0 to 1 of 4, sliced true
// data/replace-00001.parquet rows 0 to 3 of 3, sliced false
// data/part-00000.parquet rows 3 to 4 of 4, sliced true
// value pages read: 0
```
<!-- /snippet -->

**Java:** not available.

Here `newLogs` writes a dataset of one part in a new temporary directory with `local.WriteDir`, as in
[producing datasets](producing.md#write-a-dataset-from-sorted-rows), and `remove` deletes it; `logEvent` is a
struct with a `[]byte` field tagged `parquet:"key"` and an `int64` field tagged `parquet:"size"`. `logKey` and
`logSchemaID` are the dataset's key declaration and schema id ([source](../../go/example_rowrange_test.go)).

Each file must be a valid part file under the dataset root, opened through the dataset's `Source`. Its stamps
give the dataset's schema id and key declaration ([STAMP-1](../../spec/format-1.md#stamp-1)). Every row of
every file must lie in some span.

For each span, the dataset's rows in the span are dropped and the files' rows in the span take their place.
The result lists, in key order:

- the dataset's entries outside every span, unchanged;
- the entries a span's edge cuts, as sliced entries of the rows that remain, with their exact first and last
  keys and their extensions;
- each file's rows in each span, as entries of that file.

Entries wholly inside a span are left out. Entries of one file whose ranges end up next to each other are
joined when their extensions are equal. An entry that selects its whole file is not sliced, like the
replacement file's entry above. The result keeps the dataset's key, schema id and extensions.

`Replacement.SHA256` is optional. `ReplaceSpans` copies it onto that file's entries without reading the file
([PART-5](../../spec/format-1.md#part-5)); pass the digest `PartWriter.Seal` returned. Entries kept from the
dataset keep their own digests.

## Choose the spans

A span is a `Span`: `KeySpan` for one key, `PrefixSpan` for the keys under a prefix, or `Start` and `End` for
a range. Pass several spans in ascending key order, without overlap: one file may hold the rows of several
of them. Pass several files when the new rows are cut into several, as a writer that bounds the size of
its part files cuts them: in ascending key order, without overlap. Pass no files to delete the rows of the
spans.

**Go**

<!-- snippet: go/example_rowrange_test.go#ExampleDataset_ReplaceSpans_spans -->
```go
ctx := context.Background()
dir, root, remove := newLogs()
defer remove()
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
show := func(m seekparquet.Manifest) {
	for _, e := range m.Parts {
		fmt.Printf("  %s rows %d to %d: %s to %s\n", e.File.Path, e.FirstRow, e.FirstRow+e.Rows, e.MinKey, e.MaxKey)
	}
}

// A single key: the file holds the key's new rows.
one, err := writeLogPart(root, "data/replace-00001.parquet", 2, "logs/2026/03/b.gz")
if err != nil {
	log.Fatal(err)
}
m, err := d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.KeySpan([]byte("logs/2026/03/b.gz"))},
	[]seekparquet.Replacement{{Path: one.File.Path}}, nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println("one key:")
show(m)

// Several spans, in ascending key order and not overlapping: one file
// holds the new rows of all of them.
two, err := writeLogPart(root, "data/replace-00002.parquet", 2, "logs/2026/02/a.gz", "logs/2026/04/b.gz")
if err != nil {
	log.Fatal(err)
}
m, err = d.ReplaceSpans(ctx, []seekparquet.Span{
	seekparquet.PrefixSpan([]byte("logs/2026/02/")),
	seekparquet.PrefixSpan([]byte("logs/2026/04/")),
}, []seekparquet.Replacement{{Path: two.File.Path}}, nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println("two spans:")
show(m)

// Several files, in ascending key order and not overlapping, as a
// writer that cuts its output into parts of a bounded size writes them:
// the files hold the new rows of one span in turn.
first, err := writeLogPart(root, "data/replace-00003.parquet", 2, "logs/2026/03/a.gz", "logs/2026/03/b.gz")
if err != nil {
	log.Fatal(err)
}
second, err := writeLogPart(root, "data/replace-00004.parquet", 2, "logs/2026/03/c.gz", "logs/2026/03/d.gz")
if err != nil {
	log.Fatal(err)
}
m, err = d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))},
	[]seekparquet.Replacement{{Path: first.File.Path}, {Path: second.File.Path}}, nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println("two files:")
show(m)

// No files: the rows of the spans are deleted.
m, err = d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))}, nil, nil)
if err != nil {
	log.Fatal(err)
}
fmt.Println("deleted:")
show(m)
// Output:
// one key:
//   data/part-00000.parquet rows 0 to 2: logs/2026/02/a.gz to logs/2026/03/a.gz
//   data/replace-00001.parquet rows 0 to 1: logs/2026/03/b.gz to logs/2026/03/b.gz
//   data/part-00000.parquet rows 3 to 4: logs/2026/04/a.gz to logs/2026/04/a.gz
// two spans:
//   data/replace-00002.parquet rows 0 to 1: logs/2026/02/a.gz to logs/2026/02/a.gz
//   data/part-00000.parquet rows 1 to 3: logs/2026/03/a.gz to logs/2026/03/b.gz
//   data/replace-00002.parquet rows 1 to 2: logs/2026/04/b.gz to logs/2026/04/b.gz
// two files:
//   data/part-00000.parquet rows 0 to 1: logs/2026/02/a.gz to logs/2026/02/a.gz
//   data/replace-00003.parquet rows 0 to 2: logs/2026/03/a.gz to logs/2026/03/b.gz
//   data/replace-00004.parquet rows 0 to 2: logs/2026/03/c.gz to logs/2026/03/d.gz
//   data/part-00000.parquet rows 3 to 4: logs/2026/04/a.gz to logs/2026/04/a.gz
// deleted:
//   data/part-00000.parquet rows 0 to 1: logs/2026/02/a.gz to logs/2026/02/a.gz
//   data/part-00000.parquet rows 3 to 4: logs/2026/04/a.gz to logs/2026/04/a.gz
```
<!-- /snippet -->

**Java:** not available.

A span with no rows in any file is emptied, as `logs/2026/04/a.gz` is above. Spans select whole key groups,
so a cut never divides one ([PART-8](../../spec/format-1.md#part-8)). The files must not divide one either:
the last key of each file with rows is below the first key of the next file with rows. With repeated keys,
one file holds every row of a replaced key that the new version keeps.

## Store the manifest and open it

Marshal the result with `MarshalManifest`, store it atomically, and open it with `OpenOptions.ManifestPath`.

**Go**

<!-- snippet: go/example_rowrange_test.go#ExampleOpenOptions_manifestPath -->
```go
ctx := context.Background()
dir, root, remove := newLogs()
defer remove()
part, err := writeLogPart(root, "data/replace-00001.parquet", 2, "logs/2026/03/a.gz", "logs/2026/03/b.gz", "logs/2026/03/c.gz")
if err != nil {
	log.Fatal(err)
}
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
m, err := d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))},
	[]seekparquet.Replacement{{Path: part.File.Path, SHA256: part.File.SHA256}}, nil)
if err != nil {
	log.Fatal(err)
}

// Marshal the manifest and store it atomically under a name of your
// own: write a temporary file, sync it, rename it, sync the directory.
raw, err := seekparquet.MarshalManifest(m)
if err != nil {
	log.Fatal(err)
}
const name = "manifest-00001.json"
f, err := root.Create(name + ".tmp")
if err != nil {
	log.Fatal(err)
}
_, err = f.Write(raw)
if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
	log.Fatal(err)
}
if err := root.Rename(name+".tmp", name); err != nil {
	log.Fatal(err)
}
rootDir, err := root.Open(".")
if err != nil {
	log.Fatal(err)
}
if err := errors.Join(rootDir.Sync(), rootDir.Close()); err != nil {
	log.Fatal(err)
}

// Open the new version by its manifest's path.
next, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{ManifestPath: name})
if err != nil {
	log.Fatal(err)
}
defer next.Close()
fmt.Println(name)
printRows(next)

// manifest.json is unchanged: it still opens and returns its own rows.
earlier, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer earlier.Close()
fmt.Println(seekparquet.ManifestName)
printRows(earlier)
// Output:
// manifest-00001.json
//   logs/2026/02/a.gz size=1
//   logs/2026/03/a.gz size=2
//   logs/2026/03/b.gz size=2
//   logs/2026/03/c.gz size=2
//   logs/2026/04/a.gz size=1
// manifest.json
//   logs/2026/02/a.gz size=1
//   logs/2026/03/a.gz size=1
//   logs/2026/03/b.gz size=1
//   logs/2026/04/a.gz size=1
```
<!-- /snippet -->

**Java:** not available.

Publishing the manifest is a commit, as for any dataset: every file it names is complete and durable first,
and the manifest appears atomically ([COMMIT-1](../../spec/format-1.md#commit-1)). The example writes a
temporary file, syncs it, renames it and syncs the directory. On an object store, use a write of the whole
object that is atomic.

`ManifestPath` is a path under the root, held to the rules of a part path
([PART-1](../../spec/format-1.md#part-1)). Part paths stay relative to the root, wherever the manifest is.
A path pins that file: `CURRENT` is not read. Empty, with no `SnapshotDigest`, means the current snapshot. A
`Source`'s `ManifestReader` reads `manifest.json` only: a manifest at another path is opened as a file of the
`Source`.

Do not replace `manifest.json` itself: it is the dataset's first snapshot, kept for the root's lifetime
([SNAPSHOT-7](../../spec/format-1.md#snapshot-7)). Publish a later snapshot instead.

To validate a stored manifest, pass its path as `ValidateOptions.ManifestPath`. The `seekparquet` command
validates the current snapshot: the one `CURRENT` names, or `manifest.json`.

## Publish a snapshot

A dataset root holds its first snapshot, `manifest.json`, and may hold later snapshots, each at
`manifests/<digest>.json`, named by the SHA-256 of its bytes. The file `CURRENT` names the current one
([§2.1](../../spec/format-1.md#21-snapshots-of-a-dataset)). Publish a snapshot in three steps: the parts it
names are complete and durable; the manifest is installed at its digest's name, complete and without replacing
a file there; then `CURRENT` is replaced atomically ([SNAPSHOT-5](../../spec/format-1.md#snapshot-5)).

**Go**

<!-- snippet: go/example_snapshot_test.go#ExampleOpenOptions_snapshots -->
```go
ctx := context.Background()
dir, root, remove := newLogs()
defer remove()
part, err := writeLogPart(root, "data/replace-00001.parquet", 2, "logs/2026/03/a.gz", "logs/2026/03/b.gz", "logs/2026/03/c.gz")
if err != nil {
	log.Fatal(err)
}
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
m, err := d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))},
	[]seekparquet.Replacement{{Path: part.File.Path, SHA256: part.File.SHA256}}, nil)
if err != nil {
	log.Fatal(err)
}
raw, err := seekparquet.MarshalManifest(m)
if err != nil {
	log.Fatal(err)
}
sum := sha256.Sum256(raw)
digest := hex.EncodeToString(sum[:])

// Install the manifest at manifests/<digest>.json complete, never
// replacing a file there (SNAPSHOT-5): Link fails when the name exists.
name := seekparquet.SnapshotPath(digest)
if err := root.MkdirAll(path.Dir(name), 0o755); err != nil {
	log.Fatal(err)
}
if err := writeSynced(root, name+".tmp", raw); err != nil {
	log.Fatal(err)
}
if err := errors.Join(root.Link(name+".tmp", name), root.Remove(name+".tmp"), syncDir(root, path.Dir(name))); err != nil {
	log.Fatal(err)
}

// Replace CURRENT atomically. This example is the root's only writer;
// writers that run at once must compare and replace CURRENT in one
// step (SNAPSHOT-6).
if err := writeSynced(root, seekparquet.CurrentName+".tmp", []byte(digest+"\n")); err != nil {
	log.Fatal(err)
}
if err := errors.Join(root.Rename(seekparquet.CurrentName+".tmp", seekparquet.CurrentName), syncDir(root, ".")); err != nil {
	log.Fatal(err)
}

// A plain open reads the current snapshot and keeps it until closed.
current, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer current.Close()
fmt.Println("current is the new snapshot:", current.Metadata().ManifestSHA256 == digest)
printRows(current)

// manifest.json is the first snapshot, kept for the root's lifetime.
first, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{ManifestPath: seekparquet.ManifestName})
if err != nil {
	log.Fatal(err)
}
defer first.Close()
fmt.Println(seekparquet.ManifestName)
printRows(first)
// Output:
// current is the new snapshot: true
//   logs/2026/02/a.gz size=1
//   logs/2026/03/a.gz size=2
//   logs/2026/03/b.gz size=2
//   logs/2026/03/c.gz size=2
//   logs/2026/04/a.gz size=1
// manifest.json
//   logs/2026/02/a.gz size=1
//   logs/2026/03/a.gz size=1
//   logs/2026/03/b.gz size=1
//   logs/2026/04/a.gz size=1
```
<!-- /snippet -->

**Java:** not available. The Java reader reads `manifest.json` and does not read `CURRENT`.

What the reader does:

- `OpenDir` and `OpenDataset` with zero options read `CURRENT` once. Without it, they open `manifest.json`;
  with it, the snapshot it names, refused unless its bytes hash to its name. A root without `CURRENT` costs
  one more request to open than before.
- A `Dataset` reads the snapshot it opened until it is closed, whatever `CURRENT` names later. Open the root
  again to read a newer one.
- A malformed `CURRENT` is refused with `invalid_current`, a snapshot that does not exist with
  `missing_manifest`, and one whose bytes do not match its name with `manifest_mismatch`. None of them falls
  back to `manifest.json`, which may be an old snapshot; nor does a directory named `CURRENT`. An error reading
  `CURRENT` from storage is returned as it is; a custom `Source` must report a file that does not exist with an
  error that wraps `fs.ErrNotExist`, and only then.
- `OpenOptions.SnapshotDigest` opens one snapshot by its digest, without reading `CURRENT`.
  `Metadata.ManifestSHA256` is the digest of whatever manifest was opened. The first snapshot has a digest
  but no file under `manifests/`: open it with `ManifestPath: seekparquet.ManifestName`.
- `ValidateOptions` select the manifest to validate the same way, reading `CURRENT` once.

What the writer must do, beyond the example:

- When several writers may publish at once, each states what it expects `CURRENT` to be, absent or one
  digest, and compares and replaces it in one step: a conditional create, then conditional replacements on an
  object store, or a lock around both ([SNAPSHOT-6](../../spec/format-1.md#snapshot-6)). Reading `CURRENT`
  and then writing it unconditionally can lose a snapshot.
- On an object store, the store must replace `CURRENT` atomically. A reader that can read a snapshot, through
  `CURRENT` or by its digest, must be able to read every part it names, and one that sees the new `CURRENT`
  must be able to read the snapshot.
- Keep `manifest.json` and its parts. Keeping every snapshot is the simple policy; to remove one, follow
  [SNAPSHOT-8](../../spec/format-1.md#snapshot-8).

## Count rows and stored bytes

`Manifest.Parts` lists entries, and `Manifest.Files` lists each file once. Count rows from the entries, and
stored bytes from the files.

**Go**

<!-- snippet: go/example_rowrange_test.go#ExampleManifest_Files -->
```go
ctx := context.Background()
dir, root, remove := newLogs()
defer remove()
part, err := writeLogPart(root, "data/replace-00001.parquet", 2, "logs/2026/03/a.gz", "logs/2026/03/b.gz", "logs/2026/03/c.gz")
if err != nil {
	log.Fatal(err)
}
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
m, err := d.ReplaceSpans(ctx, []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))},
	[]seekparquet.Replacement{{Path: part.File.Path}}, nil)
if err != nil {
	log.Fatal(err)
}

// The dataset's rows are the rows its entries select.
var rows int64
for _, e := range m.Parts {
	rows += e.Rows
}
// Its files are counted once each, however many entries name them.
var fileRows int64
for _, f := range m.Files() {
	fileRows += f.Rows
}
fmt.Printf("%d entries select %d rows of %d files holding %d rows\n", len(m.Parts), rows, len(m.Files()), fileRows)
// Output:
// 3 entries select 5 rows of 2 files holding 7 rows
```
<!-- /snippet -->

**Java:** not available.

An entry's `Rows` is the number of rows it selects; its `File.Rows` is its file's row count, and `File.Bytes`
the file's size. Rows that no entry selects still occupy storage, as above: two of the seven rows stored.
`Metadata.Files` gives the same of an open dataset.

## What is refused

`ReplaceSpans` checks the request and the file before it returns a manifest.

| Condition | Error |
|---|---|
| no spans; a span that selects no keys; spans not in ascending order, or overlapping | `ErrInvalidRequest` |
| a row of a file outside every span | `ErrInvalidRequest` |
| files not in ascending key order, overlapping, or dividing a group of equal keys between two of them | `ErrInvalidRequest` |
| a path the manifest already names in an entry outside the spans | `ErrInvalidRequest` |
| a path the manifest names inside the spans, with another size, row count, or digest | `ErrInvalidRequest` |
| a `Replacement` without a path; a path given twice; a path that is not a valid part path or not UTF-8; a digest that is not 64 lowercase hexadecimal digits | `ErrInvalidRequest` |
| a file that is missing or not a valid part file, or is stamped with another schema id or key declaration | the `*RefusalError` a read would give, such as `missing_part` or `stamp_mismatch` |
| a column of a file whose physical type, repetition or nesting differs from the same column of the file the call compares it with, as below ([COL-5](../../spec/format-1.md#col-5)) | `*RefusalError` with `inconsistent_column` |
| more rows in all than a signed 64-bit count holds | `*LimitError` for `DatasetRows`, wrapping `ErrLimitExceeded` |

**Go**

<!-- snippet: go/example_rowrange_test.go#ExampleDataset_ReplaceSpans_refused -->
```go
ctx := context.Background()
dir, root, remove := newLogs()
defer remove()
part, err := writeLogPart(root, "data/replace-00001.parquet", 2, "logs/2026/03/a.gz", "logs/2026/05/a.gz")
if err != nil {
	log.Fatal(err)
}
d, err := seekparquet.OpenDir(ctx, dir, seekparquet.OpenOptions{})
if err != nil {
	log.Fatal(err)
}
defer d.Close()
march := []seekparquet.Span{seekparquet.PrefixSpan([]byte("logs/2026/03/"))}

// A row of the file, logs/2026/05/a.gz, lies outside every span.
_, err = d.ReplaceSpans(ctx, march, []seekparquet.Replacement{{Path: part.File.Path}}, nil)
fmt.Println("row outside the spans:", errors.Is(err, seekparquet.ErrInvalidRequest))

// The manifest names the file in an entry outside the spans.
_, err = d.ReplaceSpans(ctx, march, []seekparquet.Replacement{{Path: "data/part-00000.parquet"}}, nil)
fmt.Println("file named outside the spans:", errors.Is(err, seekparquet.ErrInvalidRequest))

// The file stores size as INT32; the part the result keeps, as INT64.
type narrowEvent struct {
	Key  []byte `parquet:"key"`
	Size int32  `parquet:"size"`
}
schema := parquet.SchemaOf(new(narrowEvent))
row := schema.Deconstruct(nil, &narrowEvent{Key: []byte("logs/2026/03/a.gz"), Size: 2})
narrow, err := writePart(root, "data/replace-00002.parquet", schema, []parquet.Row{row})
if err != nil {
	log.Fatal(err)
}
_, err = d.ReplaceSpans(ctx, march, []seekparquet.Replacement{{Path: narrow.File.Path}}, nil)
fmt.Println("another column type:", seekparquet.RefusalCodeOf(err))
// Output:
// row outside the spans: true
// file named outside the spans: true
// another column type: inconsistent_column
```
<!-- /snippet -->

**Java:** not available.

The reasons:

- A row outside every span is a row the request does not replace. Widen the spans to cover it.
- The files are the request's: each is valid on its own, and their order is the caller's, so files out of
  order are an invalid request. A file whose own keys break the order the reader routed by is refused with
  `bounds_mismatch`, as below.
- A file named by sliced entries is not also named by an unsliced one
  ([PART-1](../../spec/format-1.md#part-1)), and its entries agree on its size, row count and digest
  ([PART-7](../../spec/format-1.md#part-7)). A file the manifest already names is accepted only when every entry naming it lies inside the spans, for example when the same
  content-addressed file replaces the same span again. Only the declared size, row count and digest are
  compared, so without digests a changed file of the same size and row count is not detected.
- A reader checks column consistency across the files it touches, so a result that mixes column types would be
  refused when read.

`ReplaceSpans` also reads the keys on both sides of each cut, in the dataset and in each file, and fails with
`bounds_mismatch` if they are equal ([PART-8](../../spec/format-1.md#part-8)), or if the keys it reads of one
file are out of order ([KEY-3](../../spec/format-1.md#key-3)).

It reads a file's first and last keys and the keys at its cuts, not every key, so it does not prove that the
file's rows are in key order between them. A file that breaks key order is the writer's fault: a read that
decodes its pages refuses it ([CHECK-2](../../spec/format-1.md#check-2)), as does validation at the profile
level. If you do not trust the writer, validate the result before publishing it.

## What it reads

`ReplaceSpans` reads each file's footer and the keys of its first and last rows, opening the files one at a
time. A file whose first and last keys lie in one span costs nothing more. It finds each other cut as a read seeking that key would, opening the dataset's files at the cuts and decoding
key pages of the dataset and of the files. It reads no value page. Its reads do not grow with the number of
files the dataset names. Pass a `*ReadStats` to see what it read, as the first example does.

Each column of each file with rows is compared with the first file that has it: one file the result keeps,
then the new files in order. The kept file is the first the dataset has already checked, such as the file at a
cut, or else the first it keeps, checked as a first touch does. The files of a valid dataset agree with each
other ([COL-5](../../spec/format-1.md#col-5)), so that file stands for the dataset's others in the columns it
has. A column that only other files of the dataset have is compared by the first read that touches such a
file and a new one, which refuses the later of the two, as for any dataset whose files disagree.

## What it does not do

- It writes nothing. Storing the manifest is yours.
- It removes nothing. The earlier manifest, its files, and rows that no entry selects stay where they are.
- It does not decide retention. Keeping or deleting earlier snapshots and files is yours, within
  [SNAPSHOT-8](../../spec/format-1.md#snapshot-8). Delete a file only when no manifest that may still be
  read names it ([COMMIT-2](../../spec/format-1.md#commit-2)).
- It does not compact. Each replacement leaves the replaced rows in their files. To reclaim that storage,
  write a new dataset from the dataset's rows.
- It does not coordinate writers. Two replacements of the same dataset each return a manifest without the
  other's rows.
- It does not check the replacement digest against the file ([PART-5](../../spec/format-1.md#part-5)).

## Compatibility

- The result is draft revision 2 when an entry is sliced or a file is stamped draft revision 2. Otherwise it
  keeps the dataset's revision: a replacement of a draft revision 1 dataset that leaves no entry sliced stays
  draft revision 1, as [VER-3](../../spec/format-1.md#ver-3) recommends.
- A reader that supports only draft revision 1 refuses a draft revision 2 manifest with `unsupported_version`,
  even one without a sliced entry ([VER-3](../../spec/format-1.md#ver-3)). The Java reader is one: it reads
  draft revision 1 only.
- Snapshots add nothing to a manifest: a snapshot of draft revision 1 is read by a draft revision 1 reader
  when it is opened by path. A reader that does not read `CURRENT`, the Java reader among them, reads
  `manifest.json`, the first snapshot.
- Part files are the same in both revisions. The writer stamps draft revision 1, which a draft revision 2
  manifest accepts ([STAMP-2](../../spec/format-1.md#stamp-2)).
- A tool that reads every Parquet file under the root, without the manifest, also reads the rows no entry
  selects, and the rows of earlier versions ([§4](../../spec/format-1.md#4-commit-and-immutability)). Such a tool
  must read the manifest.

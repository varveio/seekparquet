// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Windows has no directory sync in Go: there, local publishes only with
// AllowUnsynced, which the examples do not set.

//go:build !windows

package seekparquet_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/parquet-go/parquet-go"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/local"
	"github.com/varveio/seekparquet/go/write"
)

// The examples in this file are embedded in docs/guides/replacing.md by
// go/internal/tools/docgen: change them there and here together by running
// go -C go run ./internal/tools/docgen -w.

// logEvent is one row of the examples' datasets: the key and one value
// column.
type logEvent struct {
	Key  []byte `parquet:"key"`
	Size int64  `parquet:"size"`
}

// logKey and logSchemaID declare the examples' datasets.
var logKey = seekparquet.Key{Column: "key", Unique: true}

const logSchemaID = "example/logs/v1"

// logEvents returns one event per key, each of size size.
func logEvents(size int64, keys ...string) []parquet.Row {
	schema := parquet.SchemaOf(new(logEvent))
	rows := make([]parquet.Row, len(keys))
	for i, k := range keys {
		rows[i] = schema.Deconstruct(nil, &logEvent{Key: []byte(k), Size: size})
	}
	return rows
}

// newLogs writes, in a new temporary directory, a dataset of one part,
// data/part-00000.parquet, with one event of size 1 for each of four keys,
// and returns its directory, its root and a function that closes the root
// and removes the directory.
func newLogs() (dir string, root *os.Root, remove func()) {
	parent, err := os.MkdirTemp("", "seekparquet-example-")
	if err != nil {
		log.Fatal(err)
	}
	dir = filepath.Join(parent, "logs")
	rows := logEvents(1, "logs/2026/02/a.gz", "logs/2026/03/a.gz", "logs/2026/03/b.gz", "logs/2026/04/a.gz")
	reader := parquet.RowReaderFunc(func(buf []parquet.Row) (int, error) {
		n := copy(buf, rows)
		rows = rows[n:]
		if len(rows) == 0 {
			return n, io.EOF
		}
		return n, nil
	})
	err = local.WriteDir(context.Background(), dir, parquet.SchemaOf(new(logEvent)), reader, local.DatasetOptions{
		Part: write.PartOptions{Key: logKey, SchemaID: logSchemaID},
	})
	if err == nil {
		root, err = os.OpenRoot(dir)
	}
	if err != nil {
		_ = os.RemoveAll(parent)
		log.Fatal(err)
	}
	return dir, root, func() {
		_ = root.Close()
		_ = os.RemoveAll(parent)
	}
}

// writeLogPart writes a part file at path under root with one event of
// size size per key, keys in order, and returns its entry.
func writeLogPart(root *os.Root, path string, size int64, keys ...string) (seekparquet.PartEntry, error) {
	return writePart(root, path, parquet.SchemaOf(new(logEvent)), logEvents(size, keys...))
}

// writePart writes rows of schema, in key order, as a part file at path
// under root, as the replacing guide's first example does, and returns its
// entry.
func writePart(root *os.Root, path string, schema *parquet.Schema, rows []parquet.Row) (seekparquet.PartEntry, error) {
	f, err := root.Create(path + ".tmp")
	if err != nil {
		return seekparquet.PartEntry{}, err
	}
	w, err := write.NewPart(f, schema, write.PartOptions{Key: logKey, SchemaID: logSchemaID})
	if err != nil {
		return seekparquet.PartEntry{}, errors.Join(err, f.Close())
	}
	if _, err := w.WriteRows(rows); err != nil {
		return seekparquet.PartEntry{}, errors.Join(err, w.Abort())
	}
	part, err := w.Seal()
	if err != nil {
		return seekparquet.PartEntry{}, err
	}
	part.File.Path = path
	return part, local.PublishPart(local.Ops{Root: root}, path+".tmp", path)
}

// printRows prints the key and size of every row of d.
func printRows(d *seekparquet.Dataset) {
	rows, err := d.Rows(context.Background(), seekparquet.Query{Limit: 100, Columns: []string{"size"}}, nil)
	if err != nil {
		log.Fatal(err)
	}
	for _, row := range rows {
		fmt.Printf("  %s size=%v\n", row.Key, row.Values[0])
	}
}

// Replace the rows under one prefix with the rows of a new part file.
func ExampleDataset_ReplaceSpans() {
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
}

// Store the new manifest under a name of your own and open it; the
// earlier manifest still opens and returns its own rows.
func ExampleOpenOptions_manifestPath() {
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
}

// Replace a single key, several spans with one file, one span with several
// files, and delete a span with no files.
func ExampleDataset_ReplaceSpans_spans() {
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
}

// Count a dataset's rows from its entries, and its stored bytes from its
// files.
func ExampleManifest_Files() {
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
}

// What ReplaceSpans refuses.
func ExampleDataset_ReplaceSpans_refused() {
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
}

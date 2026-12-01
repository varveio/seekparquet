// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Windows has no directory sync in Go: the example syncs directories.

//go:build !windows

package seekparquet_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path"

	seekparquet "github.com/varveio/seekparquet/go"
)

// Publish a replacement as the dataset's next snapshot: store the manifest
// under its digest, then point CURRENT at it. A plain open reads the
// current snapshot; manifest.json stays the first.
func ExampleOpenOptions_snapshots() {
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
}

// writeSynced writes data to a new file at name under root and syncs it.
func writeSynced(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

// syncDir syncs the directory at name under root.
func syncDir(root *os.Root, name string) error {
	d, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

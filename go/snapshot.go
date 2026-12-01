// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"

	"github.com/varveio/seekparquet/go/internal/manifest"
)

// This file selects the manifest an open reads (§2.1): a pinned path, a
// snapshot named by its digest, or the current snapshot that CURRENT names.

const (
	// CurrentName is the file in a dataset root that names its current
	// snapshot (SNAPSHOT-2): 64 lowercase hexadecimal digits of a SHA-256
	// and a line feed.
	CurrentName = "CURRENT"
	// currentSize is the exact size of a well-formed CURRENT.
	currentSize = sha256.Size*2 + 1
)

// SnapshotPath returns the path, under a dataset root, of the snapshot
// whose manifest bytes have the given lowercase hexadecimal SHA-256:
// manifests/<digest>.json (SNAPSHOT-1). It does not check the digest.
func SnapshotPath(digest string) string {
	return "manifests/" + digest + ".json"
}

// selection is the manifest an open reads: the file at path, read with no
// pointer and no digest check; the snapshot named by digest; or, with both
// empty, the current snapshot.
type selection struct {
	path   string
	digest string
}

// selectManifest checks a caller's manifest path and snapshot digest before
// any I/O. Its error wraps ErrInvalidRequest.
func selectManifest(path, digest string) (selection, error) {
	if path != "" && digest != "" {
		return selection{}, invalidRequest("a manifest path and a snapshot digest are both set")
	}
	if path != "" {
		if err := manifest.CheckPath(path); err != nil {
			return selection{}, invalidRequest("manifest path %q: %v", path, err)
		}
	}
	if digest != "" && !isDigest([]byte(digest)) {
		return selection{}, invalidRequest("snapshot digest %q: not 64 lowercase hexadecimal digits", digest)
	}
	return selection{path: path, digest: digest}, nil
}

// isDigest reports whether b is 64 lowercase hexadecimal digits.
func isDigest(b []byte) bool {
	if len(b) != sha256.Size*2 {
		return false
	}
	for _, c := range b {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// resolve returns sel with the current snapshot resolved: it reads
// CURRENT once when sel names neither a path nor a digest (SNAPSHOT-3).
// Only a definite absence of CURRENT selects manifest.json; a malformed
// CURRENT is refused, and an error of the storage is returned as it is.
func resolve(ctx context.Context, src Source, sel selection) (selection, error) {
	if sel.path != "" || sel.digest != "" {
		return sel, nil
	}
	digest, ok, err := readCurrent(ctx, src)
	if err != nil {
		return selection{}, err
	}
	if !ok {
		return selection{path: ManifestName}, nil
	}
	return selection{digest: digest}, nil
}

// readCurrent reads CURRENT: its digest and true, or false when the root
// has no CURRENT (the Source's error wraps fs.ErrNotExist).
func readCurrent(ctx context.Context, src Source) (string, bool, error) {
	f, err := src.Open(ctx, CurrentName)
	if err != nil {
		switch {
		case errors.Is(err, errCurrentNotFile):
			return "", false, refuse(CodeInvalidCurrent, "%s is not a regular file", CurrentName)
		case errors.Is(err, fs.ErrNotExist) && !errors.Is(err, ErrObjectChanged):
			return "", false, nil
		}
		return "", false, err
	}
	defer func() { _ = f.Close() }()

	if size := f.Size(); size != currentSize {
		return "", false, refuse(CodeInvalidCurrent, "%s is %d bytes, not %d", CurrentName, size, currentSize)
	}
	raw := make([]byte, currentSize)
	// A failure to read the bytes is the storage's, never a refusal of a
	// part, whatever it wraps.
	at := storageReader{r: bind(ctx, f), op: operationOf(ctx), name: CurrentName, unclassified: true}
	if err := at.readFull(raw, 0); err != nil {
		return "", false, fmt.Errorf("read %s: %w", CurrentName, err)
	}
	if raw[currentSize-1] != '\n' || !isDigest(raw[:currentSize-1]) {
		return "", false, refuse(CodeInvalidCurrent, "%s is not 64 lowercase hexadecimal digits and a line feed", CurrentName)
	}
	return string(raw[:currentSize-1]), true, nil
}

// loadManifest reads the manifest a resolved selection names, whole
// within limit, and returns it with its storage identity: a snapshot's
// bytes are checked against its digest (SNAPSHOT-3, SNAPSHOT-4).
func loadManifest(ctx context.Context, src Source, sel selection, limit int64) ([]byte, string, error) {
	if sel.digest == "" {
		return readManifest(ctx, src, sel.path, limit, CodeNoManifest)
	}
	name := SnapshotPath(sel.digest)
	raw, identity, err := readManifest(ctx, src, name, limit, CodeMissingManifest)
	if err != nil {
		return nil, "", err
	}
	if got := sha256Hex(raw); got != sel.digest {
		return nil, "", refuse(CodeManifestMismatch, "the SHA-256 of %s is %s", name, got)
	}
	return raw, identity, nil
}

// sha256Hex returns the lowercase hexadecimal SHA-256 of b.
func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

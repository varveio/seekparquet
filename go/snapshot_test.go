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
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// snapshotRoot is a dataset root with a first snapshot, manifest.json, of
// three parts of 20 rows each (keys 0 to 118 even), and a later snapshot
// in which the keys [40, 80) are replaced by the odd keys of [41, 61).
type snapshotRoot struct {
	dir string
	// first and later model the rows of the two snapshots.
	first, later *replaceModel
	// laterRaw is the later snapshot's manifest, and laterDigest its name.
	laterRaw    []byte
	laterDigest string
}

// newSnapshotRoot writes a snapshotRoot. The later snapshot is stored
// under manifests/ only: CURRENT is not written.
func newSnapshotRoot(t testing.TB) *snapshotRoot {
	t.Helper()
	dir, first := writeReplaceDataset(t, false, evenKeys(0, 40), evenKeys(40, 80), evenKeys(80, 120))
	keys := replaceKeys(nil, 41, 61, 2, false)
	writePatch(t, dir, "data/later.parquet", false, "", keys)
	d := open(t, dir, OpenOptions{})
	m, err := d.ReplaceSpans(ctx, []Span{keySpan(40, 80)}, replacing("data/later.parquet"), nil)
	must(t, err)
	raw, err := MarshalManifest(m)
	must(t, err)
	r := &snapshotRoot{dir: dir, first: first, later: first.replace(t, []Span{keySpan(40, 80)}, "data/later.parquet", keys), laterRaw: raw}
	r.laterDigest = storeSnapshot(t, dir, raw)
	return r
}

// storeSnapshot stores raw under dir at its digest's name and returns the
// digest.
func storeSnapshot(t testing.TB, dir string, raw []byte) string {
	t.Helper()
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	writeFile(t, dir, SnapshotPath(digest), raw)
	return digest
}

// writeFile writes data at the slash-separated path under dir.
func writeFile(t testing.TB, dir, path string, data []byte) {
	t.Helper()
	to := filepath.Join(dir, filepath.FromSlash(path))
	must(t, os.MkdirAll(filepath.Dir(to), 0o755))
	must(t, os.WriteFile(to, data, 0o644))
}

// setCurrent writes CURRENT naming digest.
func setCurrent(t testing.TB, dir, digest string) {
	t.Helper()
	writeFile(t, dir, CurrentName, []byte(digest+"\n"))
}

// TestSnapshotSelection opens a root at its current snapshot through
// CURRENT, at manifest.json without CURRENT, and at a pinned path or a
// digest, and reads every row of each against its model.
func TestSnapshotSelection(t *testing.T) {
	r := newSnapshotRoot(t)
	first, err := os.ReadFile(filepath.Join(r.dir, ManifestName))
	must(t, err)
	firstDigest := sha256Hex(first)

	// No CURRENT: the first snapshot, though manifests/ holds a later one.
	d := open(t, r.dir, OpenOptions{})
	scanModel(t, d, r.first)
	if got := d.Metadata().ManifestSHA256; got != firstDigest {
		t.Fatalf("ManifestSHA256 of manifest.json: got %s, want %s", got, firstDigest)
	}

	setCurrent(t, r.dir, r.laterDigest)
	d = open(t, r.dir, OpenOptions{})
	scanModel(t, d, r.later)
	if got := d.Metadata().ManifestSHA256; got != r.laterDigest {
		t.Fatalf("ManifestSHA256 through CURRENT: got %s, want %s", got, r.laterDigest)
	}
	must(t, d.Verify(ctx, nil))

	// A pinned path reads its file, not CURRENT.
	scanModel(t, open(t, r.dir, OpenOptions{ManifestPath: ManifestName}), r.first)
	// A digest reads its snapshot, not CURRENT.
	setCurrent(t, r.dir, strings.Repeat("0", 64))
	scanModel(t, open(t, r.dir, OpenOptions{SnapshotDigest: r.laterDigest}), r.later)

	// The first snapshot has no digest-named file, unless a writer stored a
	// copy there to make it current again (SNAPSHOT-2, SNAPSHOT-4).
	if err := openErr(r.dir, OpenOptions{SnapshotDigest: firstDigest}); RefusalCodeOf(err) != CodeMissingManifest {
		t.Fatalf("the first snapshot by digest: got %v, want missing_manifest", err)
	}
	setCurrent(t, r.dir, storeSnapshot(t, r.dir, first))
	d = open(t, r.dir, OpenOptions{})
	scanModel(t, d, r.first)
	if got := d.Metadata().ManifestSHA256; got != firstDigest {
		t.Fatalf("ManifestSHA256 of the copy: got %s, want %s", got, firstDigest)
	}
}

// TestSnapshotKeepsOpened checks that a Dataset reads the snapshot it
// opened after CURRENT moves to another, and that a new open reads the new
// one (SNAPSHOT-3). No part is touched before CURRENT moves.
func TestSnapshotKeepsOpened(t *testing.T) {
	r := newSnapshotRoot(t)
	setCurrent(t, r.dir, r.laterDigest)
	d := open(t, r.dir, OpenOptions{})

	first, err := os.ReadFile(filepath.Join(r.dir, ManifestName))
	must(t, err)
	setCurrent(t, r.dir, storeSnapshot(t, r.dir, first))

	scanModel(t, d, r.later)
	scanModel(t, open(t, r.dir, OpenOptions{}), r.first)
}

// TestSnapshotPartPathsFromRoot reads a snapshot whose part paths, taken
// relative to manifests/, would name decoys: copies of a part file it does
// not name, at manifests/data/ (SNAPSHOT-1, LAYOUT-2).
func TestSnapshotPartPathsFromRoot(t *testing.T) {
	r := newSnapshotRoot(t)
	// The later snapshot does not name part 1, whose rows it replaced.
	decoy, err := os.ReadFile(partFile(r.dir, 1))
	must(t, err)
	for _, f := range r.laterFiles(t) {
		writeFile(t, r.dir, "manifests/"+f, decoy)
	}
	setCurrent(t, r.dir, r.laterDigest)
	d := open(t, r.dir, OpenOptions{})
	must(t, d.Verify(ctx, nil))
	scanModel(t, d, r.later)
}

// laterFiles returns the paths of the later snapshot's part files.
func (r *snapshotRoot) laterFiles(t testing.TB) []string {
	t.Helper()
	m, err := ParseManifest(r.laterRaw, Limits{})
	must(t, err)
	var out []string
	for _, f := range m.Files() {
		out = append(out, f.Path)
	}
	return out
}

// TestSnapshotRefusals checks each fault of CURRENT and of a snapshot: an
// open refuses it with its code, never falling back to the valid
// manifest.json beside it, and validation fails its structural and digest
// levels with the same code.
func TestSnapshotRefusals(t *testing.T) {
	r := newSnapshotRoot(t)
	cases := []struct {
		name    string
		current string // CURRENT's exact bytes; "" for none
		digest  string // SnapshotDigest
		snap    []byte // stored at the digest the case names, when not nil
		code    RefusalCode
	}{
		{name: "uppercase", current: strings.ToUpper(r.laterDigest) + "\n", code: CodeInvalidCurrent},
		{name: "no line feed", current: r.laterDigest, code: CodeInvalidCurrent},
		{name: "carriage return", current: r.laterDigest + "\r\n", code: CodeInvalidCurrent},
		{name: "63 digits", current: r.laterDigest[:63] + "\n", code: CodeInvalidCurrent},
		{name: "65 digits", current: r.laterDigest + "0\n", code: CodeInvalidCurrent},
		{name: "empty", current: "\x00", code: CodeInvalidCurrent},
		{name: "byte after the line feed", current: r.laterDigest + "\n\n", code: CodeInvalidCurrent},
		{name: "not hexadecimal", current: strings.Repeat("g", 64) + "\n", code: CodeInvalidCurrent},
		{name: "missing snapshot", current: strings.Repeat("ab", 32) + "\n", code: CodeMissingManifest},
		{name: "byte changed", current: "=", snap: changed(r.laterRaw), code: CodeManifestMismatch},
		{name: "line feed added", current: "=", snap: append(append([]byte(nil), r.laterRaw...), '\n'), code: CodeManifestMismatch},
		{name: "missing by digest", digest: strings.Repeat("cd", 32), code: CodeMissingManifest},
		{name: "byte changed by digest", digest: "=", snap: changed(r.laterRaw), code: CodeManifestMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			copyTree(t, r.dir, dir)
			digest := r.laterDigest
			if c.snap != nil {
				// A file at the later snapshot's name whose bytes are not
				// those its name hashes.
				writeFile(t, dir, SnapshotPath(digest), c.snap)
			}
			switch c.current {
			case "":
			case "=":
				setCurrent(t, dir, digest)
			case "\x00":
				writeFile(t, dir, CurrentName, nil)
			default:
				writeFile(t, dir, CurrentName, []byte(c.current))
			}
			opt := OpenOptions{}
			vopt := ValidateOptions{Level: LevelStructural}
			if c.digest != "" {
				if c.digest != "=" {
					digest = c.digest
				}
				opt.SnapshotDigest, vopt.SnapshotDigest = digest, digest
			}
			if _, err := OpenDir(ctx, dir, opt); RefusalCodeOf(err) != c.code {
				t.Fatalf("open: got %v, want %s", err, c.code)
			}
			for _, level := range []ValidationLevel{LevelStructural, LevelDigest} {
				vopt.Level = level
				report, err := ValidateDir(ctx, dir, vopt)
				must(t, err)
				lr, _ := report.Level(level)
				if lr.Result != ResultFailed || lr.Failure.Code != c.code {
					t.Fatalf("%s validation: got %s %+v, want failed %s", level, lr.Result, lr.Failure, c.code)
				}
			}
		})
	}
}

// changed returns raw with one byte inside its first string changed.
func changed(raw []byte) []byte {
	out := append([]byte(nil), raw...)
	i := strings.Index(string(out), "seekparquet")
	out[i] = 'S'
	return out
}

// copyTree copies the regular files under from into to.
func copyTree(t testing.TB, from, to string) {
	t.Helper()
	must(t, filepath.WalkDir(from, func(path string, e os.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		writeFile(t, to, filepath.ToSlash(rel), raw)
		return nil
	}))
}

// probeSource counts the opens of each path through a Source, and
// fails CURRENT's with fail when it is set.
type probeSource struct {
	Source
	fail  error
	opens map[string]*atomic.Int64
}

func newProbeSource(t testing.TB, dir string) *probeSource {
	return &probeSource{Source: dirOf(t, dir), opens: map[string]*atomic.Int64{CurrentName: {}, ManifestName: {}}}
}

func (s *probeSource) Open(ctx context.Context, path string) (SourceFile, error) {
	if n, ok := s.opens[path]; ok {
		n.Add(1)
	}
	if path == CurrentName && s.fail != nil {
		return nil, s.fail
	}
	return s.Source.Open(ctx, path)
}

func (s *probeSource) total() int64 {
	var n int64
	for _, c := range s.opens {
		n += c.Load()
	}
	return n
}

// TestSnapshotCurrentReadOnce checks that an open reads CURRENT once and
// that validation reads it once for every level it runs; that a storage
// error reading CURRENT is returned, not taken for its absence; and that
// invalid selections are refused before any I/O.
func TestSnapshotCurrentReadOnce(t *testing.T) {
	r := newSnapshotRoot(t)
	setCurrent(t, r.dir, r.laterDigest)

	src := newProbeSource(t, r.dir)
	d, err := OpenDataset(ctx, src, OpenOptions{})
	must(t, err)
	scanModel(t, d, r.later)
	must(t, d.Close())
	if n := src.opens[CurrentName].Load(); n != 1 {
		t.Fatalf("open and scan read CURRENT %d times, want 1", n)
	}

	src = newProbeSource(t, r.dir)
	report, err := Validate(ctx, src, ValidateOptions{Level: LevelFull})
	must(t, err)
	if report.Result() != ResultComplete {
		t.Fatalf("validation: %+v", report.Levels)
	}
	if n := src.opens[CurrentName].Load(); n != 1 {
		t.Fatalf("validation of three levels read CURRENT %d times, want 1", n)
	}
	src = newProbeSource(t, r.dir)
	report, err = Validate(ctx, src, ValidateOptions{Level: LevelDigest})
	must(t, err)
	if lr, _ := report.Level(LevelDigest); lr.Result != ResultComplete || src.opens[CurrentName].Load() != 1 {
		t.Fatalf("digest validation: %+v, CURRENT read %d times, want complete and 1", lr, src.opens[CurrentName].Load())
	}

	broken := errors.New("storage unavailable")
	src = newProbeSource(t, r.dir)
	src.fail = broken
	if _, err := OpenDataset(ctx, src, OpenOptions{}); !errors.Is(err, broken) || RefusalCodeOf(err) != "" {
		t.Fatalf("open with CURRENT unreadable: got %v, want the storage error", err)
	}
	if n := src.opens[ManifestName].Load(); n != 0 {
		t.Fatalf("open with CURRENT unreadable read manifest.json %d times", n)
	}
	report, err = Validate(ctx, src, ValidateOptions{Level: LevelStructural})
	must(t, err)
	if lr, _ := report.Level(LevelStructural); lr.Result != ResultIncomplete || !errors.Is(lr.Err, broken) {
		t.Fatalf("validation with CURRENT unreadable: %+v", lr)
	}

	for _, opt := range []OpenOptions{
		{SnapshotDigest: strings.ToUpper(r.laterDigest)},
		{SnapshotDigest: r.laterDigest[:63]},
		{SnapshotDigest: r.laterDigest, ManifestPath: ManifestName},
	} {
		src := newProbeSource(t, r.dir)
		if _, err := OpenDataset(ctx, src, opt); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("open %+v: got %v, want ErrInvalidRequest", opt, err)
		}
		if _, err := Validate(ctx, src, ValidateOptions{ManifestPath: opt.ManifestPath, SnapshotDigest: opt.SnapshotDigest}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("validate %+v: got %v, want ErrInvalidRequest", opt, err)
		}
		if n := src.total(); n != 0 {
			t.Fatalf("%+v: %d opens before the request was refused", opt, n)
		}
	}
}

// TestReplaceSpansOnCurrentSnapshot replaces a span of the snapshot a
// dataset was opened at through CURRENT: the result builds on that
// snapshot, not on manifest.json.
func TestReplaceSpansOnCurrentSnapshot(t *testing.T) {
	r := newSnapshotRoot(t)
	setCurrent(t, r.dir, r.laterDigest)
	d := open(t, r.dir, OpenOptions{})

	keys := replaceKeys(nil, 81, 91, 2, false)
	writePatch(t, r.dir, "data/next.parquet", false, "", keys)
	m, err := d.ReplaceSpans(ctx, []Span{keySpan(80, 100)}, replacing("data/next.parquet"), nil)
	must(t, err)
	want := r.later.replace(t, []Span{keySpan(80, 100)}, "data/next.parquet", keys)
	checkManifest(t, r.dir, d.Metadata(), m, want)

	raw, err := MarshalManifest(m)
	must(t, err)
	setCurrent(t, r.dir, storeSnapshot(t, r.dir, raw))
	next := open(t, r.dir, OpenOptions{})
	must(t, next.Verify(ctx, nil))
	scanModel(t, next, want)
}

// TestSnapshotCurrentNotAFile checks that a directory at CURRENT is
// refused as invalid_current by an open and by validation, never taken for
// a root without CURRENT, though a valid manifest.json is beside it.
func TestSnapshotCurrentNotAFile(t *testing.T) {
	r := newSnapshotRoot(t)
	must(t, os.Mkdir(filepath.Join(r.dir, CurrentName), 0o755))

	if _, err := OpenDir(ctx, r.dir, OpenOptions{}); RefusalCodeOf(err) != CodeInvalidCurrent {
		t.Fatalf("open: got %v, want invalid_current", err)
	}
	for _, level := range []ValidationLevel{LevelStructural, LevelDigest} {
		report, err := ValidateDir(ctx, r.dir, ValidateOptions{Level: level})
		must(t, err)
		if lr, _ := report.Level(level); lr.Result != ResultFailed || lr.Failure.Code != CodeInvalidCurrent {
			t.Fatalf("%s validation: got %s %+v, want failed invalid_current", level, lr.Result, lr.Failure)
		}
	}
}

// brokenCurrent is a Source whose CURRENT opens, 65 bytes long, and fails
// every read with err.
type brokenCurrent struct {
	Source
	err error
}

func (s brokenCurrent) Open(ctx context.Context, path string) (SourceFile, error) {
	if path == CurrentName {
		return brokenFile{s.err}, nil
	}
	return s.Source.Open(ctx, path)
}

type brokenFile struct{ err error }

func (f brokenFile) ReadAt([]byte, int64) (int, error) { return 0, f.err }
func (f brokenFile) Size() int64                       { return currentSize }
func (f brokenFile) Close() error                      { return nil }

// TestSnapshotCurrentReadError checks that a failure reading CURRENT's
// bytes, once it opened, is the storage's error, returned as it is and
// leaving validation incomplete, though it wraps fs.ErrNotExist: never a
// refusal of a part, nor the absence of CURRENT.
func TestSnapshotCurrentReadError(t *testing.T) {
	r := newSnapshotRoot(t)
	backend := errors.New("backend unavailable")
	src := brokenCurrent{Source: dirOf(t, r.dir), err: fmt.Errorf("read: %w", errors.Join(backend, fs.ErrNotExist))}

	_, err := OpenDataset(ctx, src, OpenOptions{})
	if !errors.Is(err, backend) || RefusalCodeOf(err) != "" {
		t.Fatalf("open: got %v (code %q), want the storage error", err, RefusalCodeOf(err))
	}
	for _, level := range []ValidationLevel{LevelStructural, LevelDigest} {
		report, err := Validate(ctx, src, ValidateOptions{Level: level})
		must(t, err)
		if lr, _ := report.Level(level); lr.Result != ResultIncomplete || !errors.Is(lr.Err, backend) {
			t.Fatalf("%s validation: got %s %+v, want incomplete with the storage error", level, lr.Result, lr.Failure)
		}
	}
}

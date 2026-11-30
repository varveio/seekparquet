// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"bytes"
	"encoding/base64"
	"errors"
	"math/rand"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// slicedOutcomes reads the manifest at name of ds the three ways that
// check a sliced entry's ends, and returns each one's refusal code, ""
// for none: a scan of every row, Verify, and validation.
func slicedOutcomes(t *testing.T, ds *slicedDataset, name string) (scan, verify, validate RefusalCode) {
	t.Helper()
	d := open(t, ds.dir, OpenOptions{Manifest: name})
	err := d.Scan(ctx, Query{}, nil, func(*Batch) error { return nil })
	if scan = RefusalCodeOf(err); err != nil && scan == "" {
		t.Fatalf("scan: %v", err)
	}
	d = open(t, ds.dir, OpenOptions{Manifest: name})
	err = d.Verify(ctx, nil)
	if verify = RefusalCodeOf(err); err != nil && verify == "" {
		t.Fatalf("verify: %v", err)
	}
	report, err := ValidateDir(ctx, ds.dir, ValidateOptions{Manifest: name})
	must(t, err)
	for _, lr := range report.Levels {
		if lr.Result == ResultIncomplete && lr.Err != nil {
			t.Fatalf("validation level %s: %v", lr.Level, lr.Err)
		}
		if lr.Failure != nil && validate == "" {
			validate = lr.Failure.Code
		}
	}
	return scan, verify, validate
}

// TestSlicedBoundsRefused refuses a sliced entry whose bounds are not the
// keys of its first and last selected rows (bounds_mismatch), wherever a
// read decodes them.
func TestSlicedBoundsRefused(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(5)), 200, true, 0)
	ds := buildSliced(t, rand.New(rand.NewSource(5)), true, []slicedSegment{
		{groups: g[:20], file: 0}, {groups: g[20:90], file: 0, selected: true}, {groups: g[90:120], file: 1, selected: true},
		{groups: g[120:180], file: 0, selected: true}, {groups: g[180:], file: 0},
	})
	if scan, verify, validate := slicedOutcomes(t, ds, ds.manifest); scan != "" || verify != "" || validate != "" {
		t.Fatalf("the valid dataset is refused: %q, %q, %q", scan, verify, validate)
	}
	for name, edit := range map[string]func(parts []map[string]any){
		// The second row's key as the minimum, the row before the last as the maximum.
		"min_key": func(parts []map[string]any) {
			parts[2]["min_key_base64"] = base64.StdEncoding.EncodeToString(ds.files[0][ds.entries[2].first+1].Key)
		},
		"max_key": func(parts []map[string]any) {
			e := ds.entries[0]
			parts[0]["max_key_base64"] = base64.StdEncoding.EncodeToString(ds.files[0][e.first+e.rows-2].Key)
		},
		// A key between the rows before and after the cut, that no row has.
		"min_key of no row": func(parts []map[string]any) {
			parts[0]["min_key_base64"] = base64.StdEncoding.EncodeToString(append(bytes.Clone(ds.files[0][ds.entries[0].first-1].Key), '!'))
		},
	} {
		t.Run(name, func(t *testing.T) {
			ds.writeManifestWith(t, "manifests/"+name+".json", ds.entries, edit)
			scan, verify, validate := slicedOutcomes(t, ds, "manifests/"+name+".json")
			if scan != CodeBoundsMismatch || verify != CodeBoundsMismatch || validate != CodeBoundsMismatch {
				t.Fatalf("scan %q, verify %q, validate %q: want bounds_mismatch from each", scan, verify, validate)
			}
		})
	}
}

// TestSlicedGroupCutRefused refuses a sliced entry that begins or ends
// inside a group of equal keys of its file (PART-8, bounds_mismatch): by
// any read that decodes the key page of the cut when the rows on both
// sides are in it, and by Verify and validation also when the cut falls
// between two key pages.
func TestSlicedGroupCutRefused(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(9)), 120, false, 0)
	ds := buildSlicedWith(t, false, []slicedSegment{{groups: g, file: 0, selected: true}}, func(int) testutil.Part {
		return testutil.Part{PageBytes: 96, GroupRows: 50}
	})
	rows := ds.files[0]
	n := int64(len(rows))

	// The key pages of the file, to place cuts inside one and between two.
	d := open(t, ds.dir, OpenOptions{Manifest: ds.manifest})
	must(t, d.Verify(ctx, nil))
	pageStart := map[int64]bool{}
	file := d.r.files[0]
	for i, physical := range file.physicals {
		for _, page := range file.index[physical].Load().pages {
			pageStart[file.starts[i]+page.first] = true
		}
	}
	inPage, betweenPages := int64(-1), int64(-1)
	for c := int64(1); c < n; c++ {
		if !bytes.Equal(rows[c-1].Key, rows[c].Key) {
			continue
		}
		if pageStart[c] && betweenPages < 0 {
			betweenPages = c
		}
		if !pageStart[c] && inPage < 0 {
			inPage = c
		}
	}
	if inPage < 0 || betweenPages < 0 {
		t.Fatalf("the fixture has no group of equal keys inside a key page (%d) and across two (%d)", inPage, betweenPages)
	}

	for _, tc := range []struct {
		name  string
		entry slicedEntry
		scan  RefusalCode // a scan decodes only the pages of selected rows
	}{
		{"begins inside a page", slicedEntry{first: inPage, rows: n - inPage}, CodeBoundsMismatch},
		{"ends inside a page", slicedEntry{first: 0, rows: inPage}, CodeBoundsMismatch},
		{"begins between pages", slicedEntry{first: betweenPages, rows: n - betweenPages}, ""},
		{"ends between pages", slicedEntry{first: 0, rows: betweenPages}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := "manifests/cut.json"
			ds.writeManifest(t, name, []slicedEntry{tc.entry})
			scan, verify, validate := slicedOutcomes(t, ds, name)
			if scan != tc.scan || verify != CodeBoundsMismatch || validate != CodeBoundsMismatch {
				t.Fatalf("scan %q (want %q), verify %q, validate %q (want bounds_mismatch)", scan, tc.scan, verify, validate)
			}
		})
	}
}

// TestSlicedFileRowsRefused refuses a file whose footer row count differs
// from its entries' file_rows (part_mismatch), on the first read that
// touches it.
func TestSlicedFileRowsRefused(t *testing.T) {
	g := slicedGroups(rand.New(rand.NewSource(3)), 90, true, 0)
	ds := buildSliced(t, rand.New(rand.NewSource(3)), true, []slicedSegment{
		{groups: g[:30], file: 0, selected: true}, {groups: g[30:60], file: 0}, {groups: g[60:], file: 0, selected: true},
	})
	name := "manifests/file-rows.json"
	ds.writeManifestWith(t, name, ds.entries, func(parts []map[string]any) {
		for _, part := range parts {
			part["file_rows"] = len(ds.files[0]) + 1
		}
	})
	d := open(t, ds.dir, OpenOptions{Manifest: name})
	if _, err := d.Get(ctx, g[70][0].Key, nil); RefusalCodeOf(err) != CodePartMismatch {
		t.Fatalf("a read of a file with another row count: %v, want part_mismatch", err)
	}
	if err := d.Verify(ctx, nil); RefusalCodeOf(err) != CodePartMismatch {
		t.Fatalf("Verify of a file with another row count: %v, want part_mismatch", err)
	}
	if _, _, validate := slicedOutcomes(t, ds, name); validate != CodePartMismatch {
		t.Fatalf("validation of a file with another row count: %q, want part_mismatch", validate)
	}
}

// TestSlicedManifestOption opens the manifest OpenOptions.Manifest names,
// and refuses a path that a part path could not be.
func TestSlicedManifestOption(t *testing.T) {
	dir := write(t, testutil.Dataset{Parts: []testutil.Part{{Rows: testutil.Rows("a", "b", "c")}}})
	for _, name := range []string{"/manifest.json", "../manifest.json", "a//b.json", "a/./b.json", `a\b.json`} {
		if _, err := OpenDir(ctx, dir, OpenOptions{Manifest: name}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("Manifest %q: %v, want an invalid request", name, err)
		}
	}
	if _, err := OpenDir(ctx, dir, OpenOptions{Manifest: "other/manifest.json"}); RefusalCodeOf(err) != CodeNoManifest {
		t.Fatalf("a manifest that does not exist: %v, want no_manifest", err)
	}
	d := open(t, dir, OpenOptions{Manifest: ManifestName})
	rows, err := d.Rows(ctx, Query{Limit: 10}, nil)
	must(t, err)
	if len(rows) != 3 {
		t.Fatalf("%d rows through the named default manifest, want 3", len(rows))
	}
}

// TestSlicedStampRevisions reads a part stamped seekparquet.draft_revision
// 1 or 2 under manifests of draft revisions 1 and 2: a revision 2 manifest
// accepts both stamps, and a revision 1 manifest refuses a part stamped 2
// (STAMP-2), on a scan and in validation.
func TestSlicedStampRevisions(t *testing.T) {
	cases := []struct {
		name     string
		manifest int
		stamp    string
		code     RefusalCode
	}{
		{"revision 2 manifest, part stamped 2", 2, "2", ""},
		{"revision 2 manifest, part stamped 1", 2, "1", ""},
		{"revision 1 manifest, part stamped 2", 1, "2", CodeStampMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := write(t, stamped(map[string]string{testutil.StampDraftRevision: c.stamp}))
			editManifest(t, dir, func(m map[string]any) { m["draft_revision"] = c.manifest })

			rows := 0
			err := open(t, dir, OpenOptions{}).Scan(ctx, Query{}, nil, func(b *Batch) error {
				rows += b.Len()
				return nil
			})
			if code := RefusalCodeOf(err); code != c.code || err != nil && code == "" {
				t.Fatalf("scan: %v, want %q", err, c.code)
			}
			if c.code == "" && rows != 8 {
				t.Fatalf("scan: %d rows, want 8", rows)
			}

			report, err := ValidateDir(ctx, dir, ValidateOptions{})
			must(t, err)
			var failure RefusalCode
			for _, lr := range report.Levels {
				if lr.Failure != nil && failure == "" {
					failure = lr.Failure.Code
				}
			}
			if failure != c.code {
				t.Fatalf("validation fails with %q, want %q", failure, c.code)
			}
		})
	}
}

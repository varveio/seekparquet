// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package manifest

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
)

const validManifest = `{
  "format": "seekparquet",
  "format_version": 0,
  "draft_revision": 1,
  "schema_id": "example/objects/v1",
  "key": {"column": "key", "unique": true},
  "parts": [
    {"path": "data/part-00000.parquet", "rows": 3, "bytes": 1843,
     "min_key_base64": "bG9ncy8yMDI2LzAxL2EuZ3o=", "max_key_base64": "bG9ncy8yMDI2LzAxL3ouZ3o=",
     "sha256": "0000000000000000000000000000000000000000000000000000000000000000"},
    {"path": "data/part-00001.parquet", "rows": 2, "bytes": 1790,
     "min_key_base64": "bG9ncy8yMDI2LzAyL2EuZ3o=", "max_key_base64": "bG9ncy8yMDI2LzAyL2IuZ3o=",
     "extensions": {"example-producer": {"batch": [1, {"n": 2.50}]}, "seekparquet": {"unknown": {"version": 99}}}}
  ],
  "extensions": {"example-producer": {"source": "s3://example-bucket/logs/", "complete": true}}
}`

const partExtensions = `{"example-producer": {"batch": [1, {"n": 2.50}]}, "seekparquet": {"unknown": {"version": 99}}}`

func TestParseValid(t *testing.T) {
	m, err := Parse([]byte(validManifest), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != (Version{0, 1}) || m.SchemaID != "example/objects/v1" || len(m.Parts) != 2 {
		t.Fatalf("%+v", m)
	}
	if string(m.Parts[0].MinKey) != "logs/2026/01/a.gz" || m.Parts[1].File.SHA256 != "" || m.Parts[0].Rows != 3 {
		t.Fatalf("%+v", m.Parts)
	}
	if !bytes.Contains(m.Extensions, []byte(`"complete": true`)) {
		t.Fatalf("extensions %s", m.Extensions)
	}
	if m.Parts[0].Extensions != nil || string(m.Parts[1].Extensions) != partExtensions {
		t.Fatalf("part extensions %q, %q", m.Parts[0].Extensions, m.Parts[1].Extensions)
	}
	empty, err := Parse([]byte(`{"format":"seekparquet","format_version":0,"draft_revision":1,"schema_id":"x","key":{"column":"key","unique":true},"parts":[]}`), 1000)
	if err != nil || len(empty.Parts) != 0 || empty.Extensions != nil {
		t.Fatalf("empty dataset: %+v, %v", empty, err)
	}
}

// edit replaces the first occurrence of old in validManifest.
func edit(old, new string) string {
	return editIn(validManifest, old, new)
}

// editIn replaces the first occurrence of old in base.
func editIn(base, old, new string) string {
	if !strings.Contains(base, old) {
		panic("no " + old)
	}
	return strings.Replace(base, old, new, 1)
}

// slicedManifest is a draft revision 2 manifest whose entries select row
// ranges: data/a.parquet in three entries, interleaved with two entries of
// data/b.parquet, then an entry that is not sliced and a sliced entry that
// selects every row of its file.
const slicedManifest = `{
  "format": "seekparquet",
  "format_version": 0,
  "draft_revision": 2,
  "schema_id": "example/objects/v1",
  "key": {"column": "key", "unique": false},
  "parts": [
    {"path": "data/a.parquet", "rows": 2, "bytes": 100, "first_row": 0, "file_rows": 10,
     "min_key_base64": "YQ==", "max_key_base64": "Yg==",
     "sha256": "1111111111111111111111111111111111111111111111111111111111111111"},
    {"path": "data/b.parquet", "rows": 4, "bytes": 200, "first_row": 3, "file_rows": 8,
     "min_key_base64": "Yw==", "max_key_base64": "ZA=="},
    {"path": "data/a.parquet", "rows": 3, "bytes": 100, "first_row": 4, "file_rows": 10,
     "min_key_base64": "ZQ==", "max_key_base64": "Zg==",
     "sha256": "1111111111111111111111111111111111111111111111111111111111111111"},
    {"path": "data/b.parquet", "rows": 1, "bytes": 200, "first_row": 7, "file_rows": 8,
     "min_key_base64": "Zw==", "max_key_base64": "Zw=="},
    {"path": "data/a.parquet", "rows": 1, "bytes": 100, "first_row": 9, "file_rows": 10,
     "min_key_base64": "aA==", "max_key_base64": "aA==",
     "sha256": "1111111111111111111111111111111111111111111111111111111111111111"},
    {"path": "data/c.parquet", "rows": 6, "bytes": 300,
     "min_key_base64": "aQ==", "max_key_base64": "ag=="},
    {"path": "data/d.parquet", "rows": 5, "bytes": 400, "first_row": 0, "file_rows": 5,
     "min_key_base64": "aw==", "max_key_base64": "bA=="}
  ]
}`

// editSliced replaces the first occurrence of old in slicedManifest.
func editSliced(old, new string) string {
	return editIn(slicedManifest, old, new)
}

func TestParseSliced(t *testing.T) {
	m, err := Parse([]byte(slicedManifest), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != (Version{0, 2}) || len(m.Parts) != 7 {
		t.Fatalf("%+v", m)
	}
	type span struct {
		first, rows, file int64
		ranged            bool
	}
	want := []span{{0, 2, 10, true}, {3, 4, 8, true}, {4, 3, 10, true}, {7, 1, 8, true}, {9, 1, 10, true}, {0, 6, 6, false}, {0, 5, 5, true}}
	for i, p := range m.Parts {
		if got := (span{p.FirstRow, p.Rows, p.File.Rows, p.Ranged}); got != want[i] {
			t.Errorf("part %d: %+v, want %+v", i, got, want[i])
		}
	}

	for _, c := range []struct{ name, raw string }{
		{"revision 2 without a sliced entry", edit(`"draft_revision": 1,`, `"draft_revision": 2,`)},
		{"adjacent ranges of one file", editSliced(`"first_row": 4, "file_rows": 10`, `"first_row": 2, "file_rows": 10`)},
		{"one sliced entry", editIn(edit(`"draft_revision": 1,`, `"draft_revision": 2,`),
			`"rows": 3, "bytes": 1843,`, `"rows": 3, "bytes": 1843, "first_row": 7, "file_rows": 10,`)},
		{"largest range", editSliced(`"rows": 5, "bytes": 400, "first_row": 0, "file_rows": 5`,
			`"rows": 1, "bytes": 400, "first_row": 9223372036854775806, "file_rows": 9223372036854775807`)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := Parse([]byte(c.raw), 1000); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParseRefusals(t *testing.T) {
	cases := []struct {
		name, raw, code string
	}{
		{"not json", `{"format":`, CodeInvalidManifest},
		{"not an object", `[]`, CodeInvalidManifest},
		{"null", `null`, CodeInvalidManifest},
		{"trailing data", validManifest + `{}`, CodeInvalidManifest},
		{"bom", "\xef\xbb\xbf" + validManifest, CodeInvalidManifest},
		{"not utf-8", edit(`example/objects/v1`, "example/\xff"), CodeInvalidManifest},
		{"unpaired surrogate", edit(`example/objects/v1`, `example\ud800x`), CodeInvalidManifest},
		{"lone low surrogate", edit(`example/objects/v1`, `\udc00`), CodeInvalidManifest},
		{"surrogate in extensions", edit(`"complete": true`, `"complete": "\ud83d"`), CodeInvalidManifest},
		{"duplicate member", edit(`"schema_id": "example/objects/v1",`, `"schema_id": "a", "schema_id": "b",`), CodeInvalidManifest},
		{"duplicate escaped member", edit(`"schema_id": "example/objects/v1",`, `"schema_id": "a", "schema_id": "b",`), CodeInvalidManifest},
		{"duplicate in part", edit(`"rows": 3,`, `"rows": 3, "rows": 3,`), CodeInvalidManifest},
		{"duplicate in extensions", edit(`"complete": true`, `"complete": true, "complete": false`), CodeInvalidManifest},
		{"wrong format", edit(`"seekparquet"`, `"parquet"`), CodeInvalidManifest},
		{"no format", edit(`"format": "seekparquet",`, ``), CodeInvalidManifest},
		{"no format_version", edit(`"format_version": 0,`, ``), CodeInvalidManifest},
		{"fractional format_version", edit(`"format_version": 0,`, `"format_version": 0.0,`), CodeInvalidManifest},
		{"string format_version", edit(`"format_version": 0,`, `"format_version": "0",`), CodeInvalidManifest},
		{"draft without revision", edit(`"draft_revision": 1,`, ``), CodeInvalidManifest},
		{"draft revision zero", edit(`"draft_revision": 1,`, `"draft_revision": 0,`), CodeInvalidManifest},
		{"draft revision 3", edit(`"draft_revision": 1,`, `"draft_revision": 3,`), CodeUnsupportedVersion},
		{"format_version 1", edit(`"format_version": 0,
  "draft_revision": 1,`, `"format_version": 1,`), CodeUnsupportedVersion},
		{"format_version 1 with a draft revision", edit(`"format_version": 0,`, `"format_version": 1,`), CodeInvalidManifest},
		{"format_version 2 with new members", edit(`"format_version": 0,
  "draft_revision": 1,`, `"format_version": 2, "new_member": true,`), CodeUnsupportedVersion},
		{"missing key", edit(`"key": {"column": "key", "unique": true},`, ``), CodeInvalidManifest},
		{"null key", edit(`{"column": "key", "unique": true}`, `null`), CodeInvalidManifest},
		{"missing unique", edit(`, "unique": true`, ``), CodeInvalidManifest},
		{"string unique", edit(`"unique": true`, `"unique": "true"`), CodeInvalidManifest},
		{"null unique", edit(`"unique": true`, `"unique": null`), CodeInvalidManifest},
		{"empty key column", edit(`"column": "key"`, `"column": ""`), CodeInvalidManifest},
		{"control key column", edit(`"column": "key"`, `"column": "bad\u007f"`), CodeInvalidManifest},
		{"extra key field", edit(`"unique": true`, `"unique": true, "other": 1`), CodeInvalidManifest},
		{"undefined member", edit(`"parts"`, `"created_at": "now", "parts"`), CodeInvalidManifest},
		{"undefined part member", edit(`"rows": 3,`, `"rows": 3, "checksum": "x",`), CodeInvalidManifest},
		{"no parts", `{"format":"seekparquet","format_version":0,"draft_revision":1,"schema_id":"x"}`, CodeInvalidManifest},
		{"parts not an array", edit(`"parts": [`, `"parts": {"a": [`) + "}", CodeInvalidManifest},
		{"empty schema_id", edit(`"example/objects/v1"`, `""`), CodeInvalidManifest},
		{"control in schema_id", edit(`"example/objects/v1"`, `"a\u0007"`), CodeInvalidManifest},
		{"extensions not an object", edit(`"extensions": {`, `"extensions": [{`) + "]", CodeInvalidManifest},
		{"empty namespace", edit(`"example-producer"`, `""`), CodeInvalidManifest},
		{"part extensions not an object", edit(partExtensions, `"x"`), CodeInvalidManifest},
		{"part extensions null", edit(partExtensions, `null`), CodeInvalidManifest},
		{"part extensions array", edit(partExtensions, `[]`), CodeInvalidManifest},
		{"part empty namespace", edit(`"seekparquet": {"unknown"`, `"": {"unknown"`), CodeInvalidManifest},
		{"duplicate in part extensions", edit(`{"version": 99}`, `{"version": 99, "version": 99}`), CodeInvalidManifest},
		{"duplicate part extensions", edit(`"extensions": {"example-producer": {"batch"`, `"extensions": {}, "extensions": {"example-producer": {"batch"`), CodeInvalidManifest},
		{"surrogate in part extensions", edit(`{"version": 99}`, `{"version": "\udfff"}`), CodeInvalidManifest},
		{"undefined part member beside extensions", edit(`"extensions": {"example-producer": {"batch"`, `"checksum": "x", "extensions": {"example-producer": {"batch"`), CodeInvalidManifest},
		{"rows zero", edit(`"rows": 3`, `"rows": 0`), CodeInvalidManifest},
		{"rows negative", edit(`"rows": 3`, `"rows": -3`), CodeInvalidManifest},
		{"rows exponent", edit(`"rows": 3`, `"rows": 3e0`), CodeInvalidManifest},
		{"rows fraction", edit(`"rows": 3`, `"rows": 3.0`), CodeInvalidManifest},
		{"rows leading zero", edit(`"rows": 3`, `"rows": 03`), CodeInvalidManifest},
		{"rows string", edit(`"rows": 3`, `"rows": "3"`), CodeInvalidManifest},
		{"bytes beyond 2^63-1", edit(`"bytes": 1843`, `"bytes": 9223372036854775808`), CodeInvalidManifest},
		{"no bytes", edit(`"bytes": 1843,`, ``), CodeInvalidManifest},
		{"no min key", edit(`"min_key_base64": "bG9ncy8yMDI2LzAxL2EuZ3o=",`, ``), CodeInvalidManifest},
		{"empty key", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `""`), CodeInvalidManifest},
		{"unpadded key", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `"bG9ncy8yMDI2LzAxL2EuZ3o"`), CodeInvalidManifest},
		{"url alphabet key", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `"_w=="`), CodeInvalidManifest},
		{"non-canonical bits", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `"YR=="`), CodeInvalidManifest},
		{"key with newline", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `"bG9ncy8y\nMDI2LzAxL2EuZ3o="`), CodeInvalidManifest},
		{"bad sha256", edit(`"0000000000000000000000000000000000000000000000000000000000000000"`, `"ABCD"`), CodeInvalidManifest},
		{"uppercase sha256", edit(`"0000000000000000000000000000000000000000000000000000000000000000"`, `"`+strings.Repeat("A", 64)+`"`), CodeInvalidManifest},
		{"absolute path", edit(`"data/part-00000.parquet"`, `"/data/part-00000.parquet"`), CodeInvalidManifest},
		{"escaping path", edit(`"data/part-00000.parquet"`, `"../outside.parquet"`), CodeInvalidManifest},
		{"dot segment", edit(`"data/part-00000.parquet"`, `"data/./part.parquet"`), CodeInvalidManifest},
		{"empty segment", edit(`"data/part-00000.parquet"`, `"data//part.parquet"`), CodeInvalidManifest},
		{"trailing slash", edit(`"data/part-00000.parquet"`, `"data/"`), CodeInvalidManifest},
		{"backslash", edit(`"data/part-00000.parquet"`, `"data\\part.parquet"`), CodeInvalidManifest},
		{"control character", edit(`"data/part-00000.parquet"`, `"data/\u007fpart.parquet"`), CodeInvalidManifest},
		{"duplicate path", edit(`"data/part-00001.parquet"`, `"data/part-00000.parquet"`), CodeInvalidManifest},
		{"min above max", edit(`"bG9ncy8yMDI2LzAxL2EuZ3o="`, `"enp6"`), CodeInvalidManifest},
		{"parts overlap", edit(`"bG9ncy8yMDI2LzAyL2EuZ3o="`, `"bG9ncy8yMDI2LzAxL3ouZ3o="`), CodeInvalidManifest},
		{"first_row in revision 1", edit(`"rows": 3,`, `"rows": 3, "first_row": 0, "file_rows": 3,`), CodeInvalidManifest},
		{"file_rows in revision 1", edit(`"rows": 3,`, `"rows": 3, "file_rows": 3,`), CodeInvalidManifest},
		{"sliced manifest as revision 1", editSliced(`"draft_revision": 2,`, `"draft_revision": 1,`), CodeInvalidManifest},
		{"first_row without file_rows", editSliced(`"first_row": 3, "file_rows": 8`, `"first_row": 3`), CodeInvalidManifest},
		{"file_rows without first_row", editSliced(`"first_row": 3, "file_rows": 8`, `"file_rows": 8`), CodeInvalidManifest},
		{"first_row negative", editSliced(`"first_row": 3,`, `"first_row": -3,`), CodeInvalidManifest},
		{"first_row fraction", editSliced(`"first_row": 3,`, `"first_row": 3.0,`), CodeInvalidManifest},
		{"first_row string", editSliced(`"first_row": 3,`, `"first_row": "3",`), CodeInvalidManifest},
		{"first_row null", editSliced(`"first_row": 3,`, `"first_row": null,`), CodeInvalidManifest},
		{"file_rows zero", editSliced(`"rows": 5, "bytes": 400, "first_row": 0, "file_rows": 5`,
			`"rows": 5, "bytes": 400, "first_row": 0, "file_rows": 0`), CodeInvalidManifest},
		{"file_rows beyond 2^63-1", editSliced(`"file_rows": 8`, `"file_rows": 9223372036854775808`), CodeInvalidManifest},
		{"range past file_rows", editSliced(`"first_row": 9, "file_rows": 10`, `"first_row": 10, "file_rows": 10`), CodeInvalidManifest},
		{"rows above file_rows", editSliced(`"rows": 5, "bytes": 400, "first_row": 0, "file_rows": 5`,
			`"rows": 6, "bytes": 400, "first_row": 0, "file_rows": 5`), CodeInvalidManifest},
		{"range end overflows", editSliced(`"first_row": 9, "file_rows": 10`,
			`"first_row": 9223372036854775807, "file_rows": 10`), CodeInvalidManifest},
		{"range end overflows at the largest file", editSliced(`"rows": 5, "bytes": 400, "first_row": 0, "file_rows": 5`,
			`"rows": 5, "bytes": 400, "first_row": 9223372036854775807, "file_rows": 9223372036854775807`), CodeInvalidManifest},
		{"sliced path also not sliced", editSliced(`"path": "data/c.parquet"`, `"path": "data/a.parquet"`), CodeInvalidManifest},
		{"not sliced path also sliced", editSliced(`"path": "data/d.parquet"`, `"path": "data/c.parquet"`), CodeInvalidManifest},
		{"two unsliced entries in revision 2", editSliced(`"path": "data/a.parquet", "rows": 2, "bytes": 100, "first_row": 0, "file_rows": 10,`,
			`"path": "data/c.parquet", "rows": 2, "bytes": 100,`), CodeInvalidManifest},
		{"bytes differ", editSliced(`"rows": 3, "bytes": 100,`, `"rows": 3, "bytes": 101,`), CodeInvalidManifest},
		{"file_rows differ", editSliced(`"first_row": 4, "file_rows": 10`, `"first_row": 4, "file_rows": 11`), CodeInvalidManifest},
		{"sha256 differs", editSliced(`"max_key_base64": "Zg==",
     "sha256": "1111111111111111111111111111111111111111111111111111111111111111"`, `"max_key_base64": "Zg==",
     "sha256": "2222222222222222222222222222222222222222222222222222222222222222"`), CodeInvalidManifest},
		{"sha256 on some entries only", editSliced(`"max_key_base64": "Zg==",
     "sha256": "1111111111111111111111111111111111111111111111111111111111111111"`, `"max_key_base64": "Zg=="`), CodeInvalidManifest},
		{"row ranges descend", editSliced(`"first_row": 9, "file_rows": 10`, `"first_row": 1, "file_rows": 10`), CodeInvalidManifest},
		{"row ranges overlap", editSliced(`"first_row": 4, "file_rows": 10`, `"first_row": 1, "file_rows": 10`), CodeInvalidManifest},
		{"row ranges repeat", editSliced(`"rows": 3, "bytes": 100, "first_row": 4,`, `"rows": 2, "bytes": 100, "first_row": 0,`), CodeInvalidManifest},
		{"sliced bounds out of order", editSliced(`"min_key_base64": "ZQ=="`, `"min_key_base64": "ZA=="`), CodeInvalidManifest},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(c.raw), 1000)
			var e *Error
			if !errors.As(err, &e) || e.Code != c.code {
				t.Fatalf("got %v, want %s", err, c.code)
			}
		})
	}
}

func TestPathsAreLiteral(t *testing.T) {
	for _, ok := range []string{"a", "data/part%2F1.parquet", "é/x.parquet", "..a/b", "a./.b", "A/a"} {
		if err := CheckPath(ok); err != nil {
			t.Fatalf("%q: %v", ok, err)
		}
	}
}

// FuzzParse requires Parse never to panic, and every manifest it accepts
// to satisfy the rules it is meant to have checked.
func FuzzParse(f *testing.F) {
	f.Add([]byte(validManifest))
	f.Add([]byte(edit(`{"column": "key", "unique": true}`, `{"column": "object.id", "unique": false}`)))
	f.Add([]byte(`{"format":"seekparquet","format_version":0,"draft_revision":1,"schema_id":"x","key":{"column":"key","unique":true},"parts":[]}`))
	f.Add([]byte(`{"format":"seekparquet","format_version":7,"parts":[]}`))
	f.Add([]byte(slicedManifest))
	f.Add([]byte(`{"a":"𐀀","a":1}`))
	f.Add([]byte(`{"format":"seekparquet","format_version":1e999999999}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		m, err := Parse(raw, 1000)
		if err != nil {
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("not a manifest refusal: %v", err)
			}
			return
		}
		if !slices.Contains(Supported, m.Version) || m.SchemaID == "" || m.KeyColumn == "" || hasControl(m.KeyColumn) {
			t.Fatalf("accepted %+v", m)
		}
		last := map[string]Part{}
		for i, p := range m.Parts {
			if CheckPath(p.File.Path) != nil || p.Rows < 1 || p.File.Bytes < 1 || len(p.MinKey) == 0 || bytes.Compare(p.MinKey, p.MaxKey) > 0 {
				t.Fatalf("accepted part %d %+v", i, p)
			}
			if p.Ranged && (!slicing(m.Version) || p.FirstRow < 0 || p.FirstRow > p.File.Rows-p.Rows) {
				t.Fatalf("accepted sliced part %d %+v", i, p)
			}
			if !p.Ranged && (p.FirstRow != 0 || p.File.Rows != p.Rows) {
				t.Fatalf("accepted an entry of part of a file without first_row and file_rows: part %d %+v", i, p)
			}
			if prev, dup := last[p.File.Path]; dup {
				if !prev.Ranged || !p.Ranged || prev.File != p.File || prev.FirstRow+prev.Rows > p.FirstRow {
					t.Fatalf("accepted part %d %+v after %+v", i, p, prev)
				}
			}
			if i > 0 && bytes.Compare(m.Parts[i-1].MaxKey, p.MinKey) >= 0 {
				t.Fatalf("accepted overlapping parts")
			}
			last[p.File.Path] = p
		}
	})
}

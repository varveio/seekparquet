#!/usr/bin/env python3
"""Write the pyarrow-produced SeekParquet fixtures.

Every dataset starts as a rows document in ``generators/rows/<name>.json``
(keys in base64, column values typed as in ``protocol.md``, plus the part
layout and writer settings). This script first (re)writes those documents from
the deterministic definitions below, then reads them back and writes the
Parquet parts and ``manifest.json`` with pyarrow, so the bytes on disk derive
from the text rows. Expected query answers are later computed from the same
rows by ``oracle.py``.

pyarrow writes everything the profile needs natively: the footer key-value
stamps (via Arrow schema metadata), ``sorting_columns``, the page index and
small key pages (``max_rows_per_page``). The resulting physical structure is
asserted after each write rather than assumed.

Some invalid datasets are also written natively here (rows out of order with
sorting metadata claimed, an empty key, a nullable or INT64 key, missing or
wrong stamps, missing sorting metadata, a key long enough that pyarrow drops
the ColumnIndex). Their fault and expected refusal are recorded in
``fixtures.lock.json``.

Run through ``generators/regenerate.py``.
"""

from __future__ import annotations

import io
import shutil
import struct

import pyarrow as pa
import pyarrow.parquet as pq

import parquet_meta as pm
from common import (CONF, DATASETS, DEFAULT_KEY, DRAFT_REVISION, FORMAT_VERSION, ROWS, b64d, b64e, dumps, hex_f32,
                    hex_f64, load_rows, manifest, part_entry, write_json, write_text)

PRODUCER = f"pyarrow {pa.__version__}"
COMMAND = "python generators/regenerate.py"


class LCG:
    """Tiny deterministic generator, so fixtures do not depend on the random module."""

    def __init__(self, seed):
        self.s = seed & 0xFFFFFFFFFFFFFFFF

    def next(self, n):
        self.s = (self.s * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        return (self.s >> 33) % n


def W(mrpp, compression="none", dictionary=False, page_version="1.0", key_encoding=None, **extra):
    """Writer settings. extra: format_version ("1.0"/"2.6"), column_encoding {col: enc},
    column_compression {col: codec}, decimal_as_integer, expect_encodings {col: [data page encodings]},
    expect_codecs {col: codec name}."""
    w = {"max_rows_per_page": mrpp, "compression": compression, "use_dictionary": dictionary,
         "data_page_version": page_version}
    if key_encoding:
        w["key_encoding"] = key_encoding
    w.update(extra)
    return w


def I(n):
    return {"int": str(n)}


def S(s):
    return {"bytes_base64": b64e(s.encode("utf-8") if isinstance(s, str) else s)}


NULL = {"null": True}


def split_parts(rows, sizes):
    out, off = [], 0
    for n in sizes:
        out.append(rows[off:off + n])
        off += n
    assert off == len(rows)
    return out


def rows_of(keys, values_fn):
    keys = sorted(keys)
    assert len(set(keys)) == len(keys)
    return [{"key_base64": b64e(k), "values": values_fn(i, k)} for i, k in enumerate(keys)]


# --------------------------------------------------------------------------
# Dataset definitions (source rows)

def def_basic():
    keys = [b"a/1.txt", b"a/2.txt", b"a/b/3.txt", b"alpha", b"b", b"bravo", b"c/", b"c/d", b"charlie",
            b"delta", b"echo", b"foxtrot"]
    rows = rows_of(keys, lambda i, k: {"size": I(100 + i * 7),
                                       "etag": NULL if i % 4 == 3 else S(f"etag-{i:02d}")})
    return {
        "dataset": "basic",
        "description": "One part, two row groups of six rows, key pages of two rows; uncompressed PLAIN v1 pages.",
        "schema_id": "conformance/objects/v1",
        "key_type": "binary",
        "columns": [{"name": "size", "type": "int64", "nullable": False},
                    {"name": "etag", "type": "string", "nullable": True}],
        "parts": [{"path": "data/part-00000.parquet", "row_groups": [6, 6], "writer": W(2), "rows": rows}],
    }


def def_multipart():
    keys = [b"README"]
    keys += [b"app/v1/obj-%03d" % i for i in range(10)]
    for month, n in ((1, 30), (2, 40), (3, 30)):
        keys += [b"logs/2026/%02d/f%03d.gz" % (month, i) for i in range(n)]
    keys += [b"logs/2027/01/f%03d.gz" % i for i in range(20)]
    keys += [b"tmp/", b"tmp/x", b"zz-last"]
    rng = LCG(7)
    classes = ["STANDARD", "STANDARD", "GLACIER", None]

    def vals(i, k):
        sc = classes[rng.next(4)]
        return {"size": I(rng.next(1 << 40)),
                "storage_class": NULL if sc is None else S(sc),
                "mtime": NULL if rng.next(9) == 0 else I(1767225600 + rng.next(10**7))}

    rows = rows_of(keys, vals)
    p0, p1, p2 = split_parts(rows, [45, 45, len(rows) - 90])
    return {
        "dataset": "multipart",
        "description": ("Three parts listed out of file-name order, several row groups and pages each, "
                        "leading/interior/trailing empty row groups, SNAPPY/ZSTD/GZIP, dictionary and "
                        "DELTA_BYTE_ARRAY keys, data page v1 and v2, sha256 in the manifest, an extension, "
                        "and a stray Parquet file under the root that is not part of the dataset."),
        "schema_id": "conformance/objects/v1",
        "key_type": "binary",
        "columns": [{"name": "size", "type": "int64", "nullable": False},
                    {"name": "storage_class", "type": "string", "nullable": True},
                    {"name": "mtime", "type": "int64", "nullable": True}],
        "manifest": {"sha256": True, "extensions": {"conformance": {"synthetic": True, "note": "ignored by readers"}}},
        "parts": [
            {"path": "shards/c.parquet", "row_groups": [0, 16, 16, 0, 13],
             "writer": W(4, "snappy", True, "1.0"), "rows": p0},
            {"path": "shards/a.parquet", "row_groups": [15, 15, 15],
             "writer": W(5, "zstd", False, "2.0", key_encoding="DELTA_BYTE_ARRAY"), "rows": p1},
            {"path": "shards/b.parquet", "row_groups": [20, len(p2) - 20, 0],
             "writer": W(3, "gzip", True, "2.0"), "rows": p2},
        ],
    }


LONG_L = b"L" * 120
FF80 = b"\xff" * 80


def def_binary_keys():
    keys = [b"\x00", b"\x00\x00", b"\x00\x01", b"\x01", b"\x1f", b" ", b"A", b"a", b"a\x00", b"a\x00\x00",
            b"a\x01", b"ab", b"abc", b"abd", b"p", b"pq", b"pqr", b"pqrs", b"\x7e", b"\x7f", b"\x7f\xff",
            b"\x80", b"\x80\x00", b"\xc3\x28", b"\xc3\xa9", b"\xe2\x82", b"\xef\xbd\x9e",
            b"\xf0\x9f\x98\x80", b"\xfe", b"\xff", b"\xff\x00", b"\xff\xfe", b"\xff\xff", b"\xff\xff\xff",
            FF80 + b"\x01", FF80 + b"\x02", b"\xff" * 81]
    keys += [LONG_L + b"%02d" % i for i in range(7)]
    keys += [b"M" * 70 + b"\xff" * 10 + b"\x01", b"M" * 70 + b"\xff" * 10 + b"\x02"]
    rows = rows_of(keys, lambda i, k: {"v": I(i)})
    n0 = 24
    return {
        "dataset": "binary-keys",
        "description": ("Keys exercising unsigned byte order: NUL, 0x7F/0x80, 0xFF, invalid UTF-8, "
                        "UTF-8 whose UTF-16 order differs, prefix chains, keys longer than 64 bytes "
                        "(pyarrow does not shorten bounds), and long keys of 0xFF bytes. Pages of 3 rows."),
        "schema_id": "conformance/binary/v1",
        "key_type": "binary",
        "columns": [{"name": "v", "type": "int32", "nullable": False}],
        "parts": [
            {"path": "data/part-00000.parquet", "row_groups": [12, 12],
             "writer": W(3, "zstd", False, "1.0", key_encoding="DELTA_BYTE_ARRAY"), "rows": rows[:n0]},
            {"path": "data/part-00001.parquet", "row_groups": [9, len(rows) - n0 - 9],
             "writer": W(3, "snappy", True, "2.0"), "rows": rows[n0:]},
        ],
    }


def def_projection():
    keys = [b"row-%02d" % i for i in range(18)]
    # Exact IEEE 754 bits: 1.5, -0.0, +inf, -inf, quiet NaN, NaN with payload, signalling NaN, negative NaN,
    # largest finite, smallest subnormal.
    f32s = ["3fc00000", "80000000", "7f800000", "ff800000", "7fc00000", "7fc00001", "7f800001", "ffc00000",
            "7f7fffff", "00000001"]
    f64s = ["3ff8000000000000", "8000000000000000", "7ff0000000000000", "7ff8000000000000",
            "7ff8000000000001", "7ff0000000000001", "fff8000000000000", "7fefffffffffffff",
            "0000000000000001", "3fb999999999999a"]
    u32s = [0, 1, 2147483648, 4294967295]
    u64s = [0, 1, 9223372036854775808, 18446744073709551615]
    i32s = [0, -1, 2147483647, -2147483648, 42]
    i64s = [0, -1, 9223372036854775807, -9223372036854775808, 1 << 40]

    def vals(i, k):
        nul = i % 5 == 4
        allnull = i == 9
        return {
            "flag": NULL if nul or allnull else {"bool": i % 3 == 0},
            "i32": NULL if nul or allnull else I(i32s[i % len(i32s)]),
            "i64": NULL if (i % 7 == 6) or allnull else I(i64s[i % len(i64s)]),
            "f32": NULL if nul or allnull else {"float32": f32s[i % len(f32s)]},
            "f64": NULL if (i % 6 == 5) or allnull else {"float64": f64s[i % len(f64s)]},
            # Unsigned annotations are ignored: values are reported as the signed physical integer.
            "u32": I(u32s[i % 4] - (1 << 32) if u32s[i % 4] >= 1 << 31 else u32s[i % 4]),
            "u64": NULL if allnull else I(u64s[i % 4] - (1 << 64) if u64s[i % 4] >= 1 << 63 else u64s[i % 4]),
            "a.b": I(i * 3),
            "name": NULL if nul or allnull else S(["", "plain", "café", "日本", "x" * 40][i % 5]),
            "blob": NULL if (i % 4 == 2) or allnull else S(bytes([0, 255, i, 128])[: 1 + i % 4]),
            "fx": NULL if nul or allnull else S(bytes([i, 0, 255, 127])),
            "req": I(1000 - i),
            "extra": I(-i),
            "meta": NULL if nul else {"json": {"a": i}},
            "tags": NULL if nul else {"json": ["t%d" % j for j in range(i % 3)]},
        }

    rows = rows_of(keys, vals)
    allc = ["flag", "i32", "i64", "f32", "f64", "u32", "u64", "a.b", "name", "blob", "fx", "req", "meta", "tags"]
    return {
        "dataset": "projection",
        "description": ("Projected values of every mandatory physical type with nulls, special floats given by exact bits "
                        "(signed zero, infinities, NaN payloads), unsigned-annotated INT32/INT64 reported as signed "
                        "physical values, and a top-level column literally named a.b; "
                        "the key column carries the STRING annotation; part 1 lacks columns f64 and req, "
                        "only part 2 has column extra; meta (struct) and tags (list) are nested."),
        "schema_id": "conformance/projection/v1",
        "key_type": "string",
        "columns": [{"name": "flag", "type": "bool", "nullable": True},
                    {"name": "i32", "type": "int32", "nullable": True},
                    {"name": "i64", "type": "int64", "nullable": True},
                    {"name": "f32", "type": "float32", "nullable": True},
                    {"name": "f64", "type": "float64", "nullable": True},
                    {"name": "u32", "type": "uint32", "nullable": False},
                    {"name": "u64", "type": "uint64", "nullable": True},
                    {"name": "a.b", "type": "int64", "nullable": False},
                    {"name": "name", "type": "string", "nullable": True},
                    {"name": "blob", "type": "binary", "nullable": True},
                    {"name": "fx", "type": "fixed:4", "nullable": True},
                    {"name": "req", "type": "int64", "nullable": False},
                    {"name": "extra", "type": "int32", "nullable": False},
                    {"name": "meta", "type": "struct<a:int32>", "nullable": True},
                    {"name": "tags", "type": "list<string>", "nullable": True}],
        "parts": [
            {"path": "data/part-00000.parquet", "columns": allc, "row_groups": [3, 3],
             "writer": W(2, "gzip", False, "1.0"), "rows": rows[0:6]},
            {"path": "data/part-00001.parquet", "columns": [c for c in allc if c not in ("f64", "req")],
             "row_groups": [3, 3], "writer": W(2, "snappy", True, "2.0"), "rows": rows[6:12]},
            {"path": "data/part-00002.parquet", "columns": allc + ["extra"], "row_groups": [6],
             "writer": W(2, "none", False, "1.0"), "rows": rows[12:18]},
        ],
    }


def def_delimiter():
    keys = [b"/", b"//", b"//x", b"/a", b"/a/b", b"a", b"a/", b"a//", b"a//b", b"a///", b"a/b", b"a/b/",
            b"a/b/c", b"a/b/c/", b"a/b/c/d", b"a/b/d", b"a/bc", b"a/c", b"a0", b"ab", b"b", b"b/", b"b/x",
            b"caf\xc3\xa9", b"caf\xc3\xa9/x", b"caf\xc3\xa9\xc3\xa9", b"caf\xc3\xa9\xc3\xa9z",
            b"x\xffy", b"x\xffy\xffz", b"x\xff\xff", b"x\xffz",
            b"\xff", b"\xff/a", b"\xff/b/c", b"\xff\xff", b"\xff\xff/a", b"\xff\xff\xff/x"]
    rows = rows_of(keys, lambda i, k: {"size": I(i * 10)})
    sk = sorted(keys)
    cut0 = sk.index(b"a/b/c") + 1  # the common prefix a/b/ spans parts 0 and 1
    cut1 = sk.index(b"caf\xc3\xa9\xc3\xa9") + 1
    return {
        "dataset": "delimiter",
        "description": ("Folder-like keys: keys equal to prefixes, trailing and repeated delimiters, a delimiter "
                        "at the start, non-ASCII bytes used as delimiters, keys beginning with 0xFF, and the "
                        "common prefix a/b/ spanning a part boundary. Pages of 2 rows."),
        "schema_id": "conformance/objects/v1",
        "key_type": "binary",
        "columns": [{"name": "size", "type": "int64", "nullable": False}],
        "parts": [
            {"path": "data/part-00000.parquet", "row_groups": [cut0], "writer": W(2), "rows": rows[:cut0]},
            {"path": "data/part-00001.parquet", "row_groups": [4, cut1 - cut0 - 4], "writer": W(2, "snappy"),
             "rows": rows[cut0:cut1]},
            {"path": "data/part-00002.parquet", "row_groups": [len(rows) - cut1], "writer": W(2),
             "rows": rows[cut1:]},
        ],
    }


def def_list_bounds():
    rows = rows_of([b"a/a", b"a/z", b"b/1", b"b/2", b"c"], lambda i, k: {"size": I(i)})
    return {"dataset": "list-bounds",
            "description": "Keys a/a, a/z, b/1, b/2, c: the worked example of LIST-7 (bounds apply to candidate keys).",
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [5], "writer": W(2), "rows": rows}]}


def def_non_utf8_keys():
    keys = [b"k00", b"k00\xc3", b"k01", b"k02", b"k02\x80", b"k03", b"k04", b"k05", b"k06"]
    rows = rows_of(keys, lambda i, k: {"size": I(i)})
    return {"dataset": "non-utf8-keys",
            "description": ("An unannotated key column holding keys that are not valid UTF-8 (allowed, KEY-6). "
                            "Each invalid key is in the middle of a 3-row page, so every page bound is valid UTF-8."),
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [9], "writer": W(3), "rows": rows}]}


def def_inconsistent(name, desc, override):
    r0 = [{"key_base64": b64e(b"k%02d" % i), "values": {"size": I(i)}} for i in range(4)]
    r1 = [{"key_base64": b64e(b"k%02d" % i), "values": {"size": I(i)}} for i in range(4, 8)]
    return {"dataset": name, "description": desc, "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [4], "writer": W(2), "rows": r0},
                      {"path": "data/part-00001.parquet", "row_groups": [4], "writer": W(2), "rows": r1,
                       "column_overrides": {"size": override}}]}


def def_annotated():
    days = [-719162, -1, 0, 1, 19000, 20454, 2932896, None]
    ts_ms = [-62135596800000, -1, 0, 1, 1767225600123, 253402300799999, None, 42]
    ts_us = [0, 1767225600123456, -1, None, 9223372036854775807, -9223372036854775808, 5, 6]
    d9 = [0, 1, -1, 999999999, -999999999, 12345, None, 7]
    d18 = [0, 999999999999999999, -999999999999999999, 1, None, -5, 10 ** 17, 3]
    d30 = [0, 10 ** 30 - 1, -(10 ** 30 - 1), -1, 1, None, 123456789012345678901234567890, -256]
    strs = ["", "plain", "caf\u00e9", None, "\u65e5\u672c", "z", "a" * 20, "end"]
    flba = decimal_flba_len(30)

    def N(x, f):
        return NULL if x is None else f(x)

    def vals(i, k):
        return {"d": N(days[i], I), "ts_ms": N(ts_ms[i], I), "ts_utc": N(ts_us[i], I), "dec9": N(d9[i], I),
                "dec18": N(d18[i], I),
                "dec30": N(d30[i], lambda u: S(u.to_bytes(flba, "big", signed=True))),
                "s": N(strs[i], S)}

    rows = rows_of([b"ann-%d" % i for i in range(8)], vals)
    return {"dataset": "annotated",
            "description": ("Columns with logical annotations whose physical values the protocol reports: DATE "
                            "(INT32 days), TIMESTAMP millis and micros/UTC (INT64), DECIMAL stored as INT32, INT64 "
                            "and FIXED_LEN_BYTE_ARRAY(13) (unscaled two's complement), STRING (BYTE_ARRAY)."),
            "schema_id": "conformance/annotated/v1", "key_type": "binary",
            "columns": [{"name": "d", "type": "date32", "nullable": True},
                        {"name": "ts_ms", "type": "timestamp:ms", "nullable": True},
                        {"name": "ts_utc", "type": "timestamp:us:UTC", "nullable": True},
                        {"name": "dec9", "type": "decimal:9:2", "nullable": True},
                        {"name": "dec18", "type": "decimal:18:4", "nullable": True},
                        {"name": "dec30", "type": "decimal:30:5", "nullable": True},
                        {"name": "s", "type": "string", "nullable": True}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [8],
                       "writer": W(4, decimal_as_integer=True,
                                   expect_physical={"d": ("INT32", None), "ts_ms": ("INT64", None),
                                                    "ts_utc": ("INT64", None), "dec9": ("INT32", None),
                                                    "dec18": ("INT64", None),
                                                    "dec30": ("FIXED_LEN_BYTE_ARRAY", flba),
                                                    "s": ("BYTE_ARRAY", None)}),
                       "rows": rows}]}


def def_encodings():
    rng = LCG(11)
    keys = [b"enc/%03d" % i for i in range(24)]

    def vals(i, k):
        return {"i32": NULL if i % 7 == 3 else I(rng.next(1 << 31) - (1 << 30)),
                "i64": I((rng.next(1 << 62) - (1 << 61)) * (-1 if i % 2 else 1)),
                "s": NULL if i % 5 == 4 else S(["alpha", "beta", "gamma", "", "delta-" + "x" * i][i % 5])}

    rows = rows_of(keys, vals)
    return {"dataset": "encodings",
            "description": ("Data pages that use the remaining mandatory encodings: part 0 is written as Parquet "
                            "format 1.0 with dictionaries, so key and value data pages are PLAIN_DICTIONARY; part 1 "
                            "uses DELTA_BINARY_PACKED for INT32 and INT64 and DELTA_LENGTH_BYTE_ARRAY for BYTE_ARRAY "
                            "columns (including the key), with data page v2. Asserted from the page headers."),
            "schema_id": "conformance/encodings/v1", "key_type": "binary",
            "columns": [{"name": "i32", "type": "int32", "nullable": True},
                        {"name": "i64", "type": "int64", "nullable": False},
                        {"name": "s", "type": "string", "nullable": True}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [6, 6],
                       "writer": W(3, "none", True, "1.0", format_version="1.0",
                                   expect_encodings={c: ["PLAIN_DICTIONARY"] for c in ("key", "i32", "i64", "s")}),
                       "rows": rows[:12]},
                      {"path": "data/part-00001.parquet", "row_groups": [12],
                       "writer": W(4, "snappy", False, "2.0",
                                   column_encoding={"key": "DELTA_LENGTH_BYTE_ARRAY", "i32": "DELTA_BINARY_PACKED",
                                                    "i64": "DELTA_BINARY_PACKED", "s": "DELTA_LENGTH_BYTE_ARRAY"},
                                   expect_encodings={"key": ["DELTA_LENGTH_BYTE_ARRAY"], "i32": ["DELTA_BINARY_PACKED"],
                                                     "i64": ["DELTA_BINARY_PACKED"], "s": ["DELTA_LENGTH_BYTE_ARRAY"]}),
                       "rows": rows[12:]}]}


def def_optional_codecs():
    rows = rows_of([b"opt-%02d" % i for i in range(6)],
                   lambda i, k: {"size": I(i), "lz4col": I(i * 1000), "brcol": S("brotli-%d" % i)})
    return {"dataset": "optional-codecs",
            "description": ("Valid. Value column brcol is BROTLI, outside the ENC-1 baseline: a reader or validator "
                            "may support it or report it unsupported, but not when a request does not need it. "
                            "Value column lz4col is LZ4_RAW, in the baseline. The key and size columns are SNAPPY."),
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False},
                        {"name": "lz4col", "type": "int64", "nullable": False},
                        {"name": "brcol", "type": "string", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [6],
                       "writer": W(2, "snappy", column_compression={"lz4col": "lz4", "brcol": "brotli"},
                                   expect_codecs={"key": "SNAPPY", "size": "SNAPPY", "lz4col": "LZ4_RAW",
                                                  "brcol": "BROTLI"}),
                       "rows": rows}]}


def def_brotli_key():
    rows = rows_of([b"brk/%02d" % i for i in range(8)], lambda i, k: {"size": I(i * 3)})
    return {"dataset": "brotli-key",
            "description": ("Valid, but the key column is BROTLI, outside the ENC-1 baseline; the size column is "
                            "SNAPPY. Structural validation needs no decompression and completes; a reader or "
                            "validator without BROTLI answers requests, profile and full validation unsupported or "
                            "incomplete."),
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [4, 4],
                       "writer": W(2, "snappy", column_compression={"key": "brotli"},
                                   expect_codecs={"key": "BROTLI", "size": "SNAPPY"}),
                       "rows": rows}]}


def def_lz4_raw():
    keys = [b"lz4/%03d/%s" % (i, b"x" * (i % 7)) for i in range(40)]
    rows = rows_of(keys, lambda i, k: {"n": I(i * 7919 - 100000), "s": NULL if i % 6 == 5 else S("value-%d-" % i + "z" * i),
                                       "f": {"float64": struct.pack(">d", i / 8).hex()}})
    codecs = {"key": "LZ4_RAW", "n": "LZ4_RAW", "s": "LZ4_RAW", "f": "LZ4_RAW"}
    return {"dataset": "lz4-raw",
            "description": ("Every column, the key included, is LZ4_RAW (ENC-1 baseline, codec 7, not the legacy LZ4). "
                            "Part 0 has data page v1 with dictionaries, part 1 data page v2 without; several key "
                            "pages per row group."),
            "schema_id": "conformance/lz4-raw/v1", "key_type": "binary",
            "columns": [{"name": "n", "type": "int64", "nullable": False},
                        {"name": "s", "type": "string", "nullable": True},
                        {"name": "f", "type": "float64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [10, 10],
                       "writer": W(4, "lz4", True, "1.0", expect_codecs=codecs), "rows": rows[:20]},
                      {"path": "data/part-00001.parquet", "row_groups": [20],
                       "writer": W(6, "lz4", False, "2.0", expect_codecs=codecs), "rows": rows[20:]}]}


def def_inconsistent_width():
    r0 = [{"key_base64": b64e(b"k%02d" % i), "values": {"h": S(bytes([i] * 4))}} for i in range(4)]
    r1 = [{"key_base64": b64e(b"k%02d" % i), "values": {"h": S(bytes([i] * 8))}} for i in range(4, 8)]
    return {"dataset": "inconsistent-column-width",
            "description": "Column h is FIXED_LEN_BYTE_ARRAY(4) in part 0 and FIXED_LEN_BYTE_ARRAY(8) in part 1.",
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "h", "type": "fixed:4", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [4], "writer": W(2), "rows": r0},
                      {"path": "data/part-00001.parquet", "row_groups": [4], "writer": W(2), "rows": r1,
                       "column_overrides": {"h": {"type": "fixed:8"}}}]}


def def_empty():
    return {"dataset": "empty", "description": "A committed dataset with no parts.",
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}], "parts": []}


# Invalid data written natively ------------------------------------------------

def _simple(name, desc, keys, row_groups, mrpp=2, ordered=False):
    """A one-part dataset whose rows are stored exactly in the given order."""
    if ordered:
        keys = sorted(keys)
    rows = [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys)]
    return {"dataset": name, "description": desc, "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": row_groups, "writer": W(mrpp),
                       "rows": rows}]}


def def_invalid_native():
    base = [b"k%02d" % i for i in range(12)]
    docs = []
    # Pages hold 2 rows: rows 0-1, 2-3, 4-5, ...; row groups hold 6 rows.
    docs.append(_simple("key-order-within-page", "Rows 2 and 3 (one page) are stored in descending order.",
                        [b"k00", b"k01", b"k03", b"k02"] + base[4:], [6, 6]))
    docs.append(_simple("key-order-duplicate", "Key k04 is stored twice in one page (rows 4 and 5).",
                        base[:4] + [b"k04", b"k04"] + base[6:], [6, 6]))
    docs.append(_simple("key-order-across-pages",
                        "Page 1 ends with k04 and page 2 starts with k03; each page is internally ascending.",
                        [b"k00", b"k01", b"k02", b"k04", b"k03", b"k05"] + base[6:], [6, 6]))
    docs.append(_simple("key-order-across-row-groups",
                        "Row group 0 ends with k06 and row group 1 starts with k05.",
                        [b"k00", b"k01", b"k02", b"k03", b"k04", b"k06", b"k05", b"k07"] + base[8:], [6, 6]))
    docs.append(_simple("key-order-duplicate-across-row-groups",
                        "The last key of row group 0 equals the first key of row group 1.",
                        base[:6] + [b"k05"] + base[7:], [6, 6]))
    docs.append(_simple("invalid-key-empty",
                        "The first key of the only part is empty (it still sorts first).",
                        [b""] + base[1:], [6, 6]))
    long_key = b"m/" + b"x" * 5000
    docs.append(_simple("missing-column-index-native",
                        "Row group 1 holds a 5002-byte key; pyarrow omits the whole ColumnIndex of that key "
                        "chunk (statistics larger than its 4096-byte limit) but keeps the OffsetIndex.",
                        sorted(base[:9] + [long_key]), [5, 5], ordered=True))
    return docs


def def_key_order_across_parts():
    """Two parts whose keys interleave (part 0 ends after part 1 starts)."""
    keys0 = [b"k00", b"k01", b"k02", b"k03", b"k04", b"k09"]
    keys1 = [b"k05", b"k06", b"k07", b"k08", b"k10", b"k11"]
    r0 = [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys0)]
    r1 = [{"key_base64": b64e(k), "values": {"size": I(6 + i)}} for i, k in enumerate(keys1)]
    return {"dataset": "key-order-across-parts",
            "description": ("Part 0 ends with k09, part 1 starts with k05. The manifest hides this by "
                            "declaring part 0's max key as k04 (so the manifest bounds look disjoint)."),
            "schema_id": "conformance/objects/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "manifest": {"override_bounds": {0: [None, b"k04"]}},
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [6], "writer": W(2), "rows": r0},
                      {"path": "data/part-00001.parquet", "row_groups": [6], "writer": W(2), "rows": r1}]}


# Native variants of basic: (name, description, fault options, refusal) ----------

BASIC_VARIANTS = [
    ("stamp-missing", "Parts carry no seekparquet.* footer metadata.", {"stamps": {}}),
    ("stamp-wrong-schema-id", "Footer seekparquet.schema_id differs from the manifest's.",
     {"stamps": {"seekparquet.schema_id": "conformance/other/v1"}}),
    ("stamp-wrong-revision", "Footer seekparquet.draft_revision is 2; the manifest says 1.",
     {"stamps": {"seekparquet.draft_revision": "2"}}),
    ("stamp-noncanonical-revision", "Footer seekparquet.draft_revision is \"01\" (not canonical decimal).",
     {"stamps": {"seekparquet.draft_revision": "01"}}),
    ("stamp-missing-revision", "Footer lacks seekparquet.draft_revision although format_version is 0.",
     {"stamps": {"seekparquet.draft_revision": None}}),
    ("key-nullable", "The key column is OPTIONAL (no nulls are stored).", {"key": "nullable"}),
    ("key-int64", "The key column is INT64.", {"key": "int64"}),
    ("key-missing", "No column is named key (it is named id).", {"key": "missing"}),
    ("key-nested", "key is a group column (struct with one BYTE_ARRAY child).", {"key": "struct"}),
    ("sorting-columns-missing", "Row groups carry no sorting_columns.", {"sorting": "none"}),
    ("sorting-columns-descending", "sorting_columns declares key descending.", {"sorting": "descending"}),
    ("sorting-columns-other-first", "sorting_columns names column size first, then key.",
     {"sorting": "other_first"}),
    ("unsupported-version-draft-3", "Manifest and stamps say format_version 0, draft_revision 3.",
     {"version": (0, 3)}),
    ("unsupported-version-1", "Manifest and stamps say format_version 1 (reserved until format 1 is final).",
     {"version": (1, None)}),
]

# Key stamps that are missing, differ from the manifest, or are not canonical (STAMP-2).
BASIC_VARIANTS += [
    ("stamp-key-column-missing", "The key_column stamp is missing.", {"stamps": {"seekparquet.key_column": None}}),
    ("stamp-key-column-mismatch", "The key_column stamp is other, not key.",
     {"stamps": {"seekparquet.key_column": "other"}}),
    ("stamp-key-column-noncanonical", "The key_column stamp is ' key', with a leading space.",
     {"stamps": {"seekparquet.key_column": " key"}}),
    ("stamp-key-unique-missing", "The key_unique stamp is missing.", {"stamps": {"seekparquet.key_unique": None}}),
    ("stamp-key-unique-mismatch", "The key_unique stamp is false, not true.",
     {"stamps": {"seekparquet.key_unique": "false"}}),
    ("stamp-key-unique-noncanonical", "The key_unique stamp is TRUE, not lowercase true.",
     {"stamps": {"seekparquet.key_unique": "TRUE"}}),
]


# --------------------------------------------------------------------------
# Writing

def arrow_type(t):
    simple = {"bool": pa.bool_(), "int32": pa.int32(), "int64": pa.int64(), "float32": pa.float32(),
              "float64": pa.float64(), "string": pa.string(), "binary": pa.binary(), "uint32": pa.uint32(),
              "uint64": pa.uint64()}
    if t in simple:
        return simple[t]
    if t.startswith("fixed:"):
        return pa.binary(int(t.split(":")[1]))
    if t == "date32":
        return pa.date32()
    if t.startswith("timestamp:"):
        parts = t.split(":")
        return pa.timestamp(parts[1], tz=parts[2] if len(parts) > 2 else None)
    if t.startswith("decimal:"):
        _, prec, scale = t.split(":")
        return pa.decimal128(int(prec), int(scale))
    if t == "struct<a:int32>":
        return pa.struct([pa.field("a", pa.int32())])
    if t == "list<string>":
        return pa.list_(pa.string())
    raise ValueError(t)


def py_value(t, v):
    if "null" in v:
        return None
    if "json" in v:
        return v["json"]
    if "bool" in v:
        return v["bool"]
    if "int" in v:
        return int(v["int"])
    if "float32" in v:
        return hex_f32(v["float32"])
    if "float64" in v:
        return hex_f64(v["float64"])
    b = b64d(v["bytes_base64"])
    return b.decode("utf-8") if t == "string" else b


def stamps_for(doc, version=(FORMAT_VERSION, DRAFT_REVISION), override=None):
    fv, dr = version
    st = {"seekparquet.format_version": str(fv)}
    if dr is not None:
        st["seekparquet.draft_revision"] = str(dr)
    st["seekparquet.schema_id"] = doc["schema_id"]
    key = doc["key"]
    st["seekparquet.key_column"] = key["column"]
    st["seekparquet.key_unique"] = str(key["unique"]).lower()
    if override is not None:
        if override == {}:
            return {}
        for k, v in override.items():
            if v is None:
                st.pop(k, None)
            else:
                st[k] = v
    return st


def build_table(doc, part, fault):
    names = part.get("columns") or [c["name"] for c in doc["columns"]]
    cols = {c["name"]: c for c in doc["columns"]}
    keys = [b64d(r["key_base64"]) for r in part["rows"]]
    key_mode = fault.get("key")
    if key_mode == "int64":
        kfield, karr = pa.field("key", pa.int64(), nullable=False), pa.array(range(len(keys)), pa.int64())
    elif key_mode == "struct":
        st = pa.struct([pa.field("k", pa.binary(), nullable=False)])
        kfield, karr = pa.field("key", st, nullable=False), pa.array([{"k": k} for k in keys], st)
    else:
        kt = pa.string() if doc["key_type"] == "string" else pa.binary()
        kv = [k.decode("utf-8") for k in keys] if doc["key_type"] == "string" else keys
        kname = "id" if key_mode == "missing" else doc["key"]["column"]
        kfield, karr = pa.field(kname, kt, nullable=key_mode == "nullable"), pa.array(kv, kt)
    fields, arrays = [kfield], [karr]
    for n in names:
        c = dict(cols[n], **part.get("column_overrides", {}).get(n, {}))
        t = arrow_type(c["type"])
        fields.append(pa.field(n, t, nullable=c["nullable"]))
        arrays.append(physical_array(c["type"], t, [r["values"][n] for r in part["rows"]]))
    return fields, arrays


BITS = {"float32": (pa.uint32(), 32), "float64": (pa.uint64(), 64), "uint32": (pa.uint32(), 32),
        "uint64": (pa.uint64(), 64)}


def physical_array(tname, t, values):
    """Build an Arrow array whose Parquet physical values are exactly the typed protocol values."""
    if tname in ("float32", "float64"):
        ut, _ = BITS[tname]
        bits = [None if "null" in v else int(v[tname], 16) for v in values]
        return pa.array(bits, ut).view(t)
    if tname in ("uint32", "uint64"):
        _, w = BITS[tname]
        return pa.array([None if "null" in v else int(v["int"]) % (1 << w) for v in values], t)
    if tname == "date32":
        return pa.array([None if "null" in v else int(v["int"]) for v in values], pa.int32()).view(t)
    if tname.startswith("timestamp:"):
        return pa.array([None if "null" in v else int(v["int"]) for v in values], pa.int64()).view(t)
    if tname.startswith("decimal:"):
        from decimal import Decimal
        scale = int(tname.split(":")[2])

        def unscaled(v):
            if "int" in v:
                return int(v["int"])
            return int.from_bytes(b64d(v["bytes_base64"]), "big", signed=True)
        from decimal import Context
        ctx = Context(prec=80)
        return pa.array([None if "null" in v else Decimal(unscaled(v)).scaleb(-scale, ctx) for v in values], t)
    return pa.array([py_value(tname, v) for v in values], t)


def decimal_flba_len(prec):
    """Minimum FIXED_LEN_BYTE_ARRAY width for a decimal precision (as parquet-format defines it)."""
    n = 1
    while 10 ** prec - 1 >= 1 << (8 * n - 1):
        n += 1
    return n


def physical_values(tname, arr):
    """Inverse of physical_array, for checking what pyarrow reads back."""
    out = []
    if tname in ("float32", "float64"):
        bits = arr.view(BITS[tname][0]).to_pylist()
        w = BITS[tname][1] // 4
        return [{"null": True} if b is None else {tname: format(b, "0%dx" % w)} for b in bits]
    if tname == "date32":
        return [{"null": True} if x is None else {"int": str(x)} for x in arr.view(pa.int32()).to_pylist()]
    if tname.startswith("timestamp:"):
        return [{"null": True} if x is None else {"int": str(x)} for x in arr.view(pa.int64()).to_pylist()]
    if tname.startswith("decimal:"):
        _, prec, scale = (int(x) if x.isdigit() else x for x in tname.split(":"))
        for x in arr.to_pylist():
            if x is None:
                out.append({"null": True})
                continue
            from decimal import Context
            u = int(x.scaleb(scale, Context(prec=80)))
            out.append({"int": str(u)} if prec <= 18 else
                       {"bytes_base64": b64e(u.to_bytes(decimal_flba_len(prec), "big", signed=True))})
        return out
    for x in arr.to_pylist():
        if x is None:
            out.append({"null": True})
        elif tname in ("uint32", "uint64"):
            w = BITS[tname][1]
            out.append({"int": str(x - (1 << w) if x >= 1 << (w - 1) else x)})
        elif tname == "bool":
            out.append({"bool": x})
        elif tname in ("int32", "int64"):
            out.append({"int": str(x)})
        elif tname in ("string", "binary") or tname.startswith("fixed:"):
            out.append({"bytes_base64": b64e(x.encode("utf-8") if isinstance(x, str) else x)})
        else:
            out.append({"json": x})
    return out


def part_version(part, fault):
    """The version a part is stamped with: a part's own stamp_revision (a draft revision 2 manifest accepts parts
    stamped 1 or 2, STAMP-2), else the fault's version, else draft revision 1."""
    if "stamp_revision" in part:
        return (FORMAT_VERSION, part["stamp_revision"])
    return fault.get("version", (FORMAT_VERSION, DRAFT_REVISION))


def write_part(doc, part, fault=None) -> bytes:
    fault = fault or {}
    fields, arrays = build_table(doc, part, fault)
    st = stamps_for(doc, part_version(part, fault), fault.get("stamps"))
    schema = pa.schema(fields, metadata=st or None)
    table = pa.Table.from_arrays(arrays, schema=schema)
    w = part["writer"]
    sorting = fault.get("sorting", "key")
    sc = {"key": [pq.SortingColumn(0)], "none": None, "descending": [pq.SortingColumn(0, descending=True)],
          "other_first": [pq.SortingColumn(1), pq.SortingColumn(0)]}[sorting]
    compression = w["compression"]
    if w.get("column_compression"):
        compression = {f.name: w["column_compression"].get(f.name, w["compression"]) for f in fields}
    # store_schema=False drops all schema metadata, including the stamps.
    kwargs = dict(version=w.get("format_version", "2.6"), write_statistics=True, write_page_index=True,
                  store_schema=True, max_rows_per_page=w["max_rows_per_page"], compression=compression,
                  data_page_version=w["data_page_version"], sorting_columns=sc,
                  store_decimal_as_integer=w.get("decimal_as_integer", False))
    enc = dict(w.get("column_encoding", {}))
    if w.get("key_encoding"):
        enc["key"] = w["key_encoding"]
    if enc:
        others = [f.name for f in fields if f.name not in enc] if w["use_dictionary"] else False
        kwargs.update(use_dictionary=others, column_encoding=enc)
    else:
        kwargs.update(use_dictionary=w["use_dictionary"])
    buf = io.BytesIO()
    writer = pq.ParquetWriter(buf, schema, **kwargs)
    off = 0
    for n in part["row_groups"]:
        writer.write_table(table.slice(off, n), row_group_size=max(n, 1))
        off += n
    assert off == len(part["rows"]), "row groups do not cover the rows"
    writer.close()
    data = buf.getvalue()
    pm.roundtrip_check(data)
    return data


def assert_structure(data, doc, part, fault=None):
    """Assert the physical structure pyarrow produced (do not assume option semantics)."""
    fault = fault or {}
    pf = pm.read_parquet(data)
    rgs = pf.row_groups
    assert len(rgs) == len(part["row_groups"]), "row group count"
    assert pf.meta.get(pm.FMD_NUM_ROWS) == len(part["rows"])
    kv = pf.kv()
    want = stamps_for(doc, part_version(part, fault), fault.get("stamps"))
    got = {k: v for k, v in kv.items() if k.startswith("seekparquet.")}
    assert got == want, f"stamps in footer {got} != {want}"
    leaves = pf.leaf_columns()
    if fault.get("key") is None:
        path, el, d, r = leaves[0]
        assert path == (doc["key"]["column"],) and el.get(pm.SE_TYPE) == 6 and el.get(pm.SE_REPETITION) == 0
    keys = [b64d(r["key_base64"]) for r in part["rows"]]
    mrpp = part["writer"]["max_rows_per_page"]
    off = 0
    for ri, (rg, n) in enumerate(zip(rgs, part["row_groups"])):
        assert rg.get(pm.RG_NUM_ROWS) == n
        if n == 0:
            off += n
            continue
        sc = rg.get(pm.RG_SORTING)
        if fault.get("sorting", "key") == "key":
            assert sc is not None and sc.items[0].get(pm.SC_COLUMN_IDX) == 0 and not sc.items[0].get(pm.SC_DESCENDING)
        cc = pm.column_chunk(pf, ri, 0)
        pages = pm.data_pages(pf, cc)
        expect = [mrpp] * (n // mrpp) + ([n % mrpp] if n % mrpp else [])
        got_rows = [p.num_rows if p.num_rows is not None else p.num_values for p in pages]
        assert got_rows == expect, f"key pages {got_rows} != {expect} (row group {ri})"
        oi = pm.read_index(pf, cc, "offset")
        ci = pm.read_index(pf, cc, "column")
        assert oi is not None, "offset index missing"
        firsts = [p.get(pm.PL_FIRST_ROW) for p in oi.items_of(pm.OI_PAGE_LOCATIONS)]
        cum = [sum(expect[:i]) for i in range(len(expect))]
        assert firsts == cum, f"first_row_index {firsts} != {cum}"
        if fault.get("expect_no_column_index_rg") == ri:
            assert ci is None, "expected pyarrow to omit the ColumnIndex"
        elif fault.get("key") is None:
            assert ci is not None, "column index missing"
            assert not any(ci.items_of(pm.CI_NULL_PAGES))
            mins, maxs = ci.items_of(pm.CI_MIN), ci.items_of(pm.CI_MAX)
            assert len(mins) == len(expect)
            for pi, cnt in enumerate(expect):
                pk = keys[off + cum[pi]: off + cum[pi] + cnt]
                assert mins[pi] == min(pk) and maxs[pi] == max(pk), "pyarrow bounds are exact page min/max"
        off += n
    # Declared data page encodings and codecs, per column, from the actual page headers.
    leaf_index = {".".join(p): i for i, (p, *_r) in enumerate(leaves)}
    for col, encs in part["writer"].get("expect_encodings", {}).items():
        want = {k for k, v in pm.ENCODINGS.items() if v in encs}
        for ri, rg in enumerate(rgs):
            if rg.get(pm.RG_NUM_ROWS):
                got = {p.encoding for p in pm.data_pages(pf, pm.column_chunk(pf, ri, leaf_index[col]))}
                assert got <= want and got, f"{col}: data page encodings {got} not in {encs}"
    for col, codec in part["writer"].get("expect_codecs", {}).items():
        for ri, rg in enumerate(rgs):
            md = pm.column_chunk(pf, ri, leaf_index[col]).get(pm.CC_META)
            assert pm.CODECS[md.get(pm.CMD_CODEC)] == codec, f"{col}: codec {pm.CODECS[md.get(pm.CMD_CODEC)]} != {codec}"
    for col, (ptype, tlen) in part["writer"].get("expect_physical", {}).items():
        el = leaves[leaf_index[col]][1]
        assert pm.TYPES[el.get(pm.SE_TYPE)] == ptype and (tlen is None or el.get(pm.SE_TYPE_LENGTH) == tlen), \
            f"{col}: physical {pm.TYPES[el.get(pm.SE_TYPE)]}({el.get(pm.SE_TYPE_LENGTH)}) != {ptype}({tlen})"
    # Values read back by pyarrow equal the source rows.
    if fault.get("key") is None:
        t = pq.read_table(io.BytesIO(data))
        names = part.get("columns") or [c["name"] for c in doc["columns"]]
        key_name = doc["key"]["column"]
        assert t.column_names == [key_name] + names
        got_keys = [k if isinstance(k, bytes) else k.encode("utf-8") for k in t.column(key_name).to_pylist()]
        assert got_keys == keys
        cols = {c["name"]: dict(c, **part.get("column_overrides", {}).get(c["name"], {})) for c in doc["columns"]}
        for n in names:
            exp = [r["values"][n] for r in part["rows"]]
            got_v = physical_values(cols[n]["type"], t.column(n).combine_chunks())
            assert exp == got_v, (n, exp, got_v)


def sliced_manifest_for(doc, datas):
    """The draft revision 2 manifest of a document with entries: each entry names a part (file) and, when
    sliced, its first row and row count; an entry without them is the whole file, unsliced."""
    mopt = doc.get("manifest", {})
    parts = []
    for e in doc["entries"]:
        part, data = doc["parts"][e["part"]], datas[e["part"]]
        rows = part["rows"]
        if "first_row" in e:
            rows = rows[e["first_row"]:e["first_row"] + e["rows"]]
        keys = [b64d(r["key_base64"]) for r in rows]
        entry = part_entry(part["path"], len(rows), data, keys[0], keys[-1], mopt.get("sha256", False))
        if "first_row" in e:
            sha = entry.pop("sha256", None)
            entry["first_row"] = e["first_row"]
            entry["file_rows"] = len(part["rows"])
            if sha is not None:
                entry["sha256"] = sha
        parts.append(entry)
    return manifest(parts, doc["schema_id"], doc["key"], format_version=FORMAT_VERSION, draft_revision=2,
                    extensions=mopt.get("extensions"))


def manifest_for(doc, datas, version=(FORMAT_VERSION, DRAFT_REVISION)):
    if doc.get("entries"):
        return sliced_manifest_for(doc, datas)
    mopt = doc.get("manifest", {})
    over = mopt.get("override_bounds", {})
    parts = []
    for i, (part, data) in enumerate(zip(doc["parts"], datas)):
        keys = [b64d(r["key_base64"]) for r in part["rows"]]
        mn, mx = keys[0], keys[-1]
        if i in over or str(i) in over:
            o = over.get(i, over.get(str(i)))
            mn = o[0] if o[0] is not None else mn
            mx = o[1] if o[1] is not None else mx
        if not mn:  # an empty first key cannot be expressed in a manifest (minLength 4)
            mn = keys[1]
        parts.append(part_entry(part["path"], len(part["rows"]), data, mn, mx, mopt.get("sha256", False)))
    return manifest(parts, doc["schema_id"], doc["key"], format_version=version[0], draft_revision=version[1],
                    extensions=mopt.get("extensions"))


def jsonable_rows_doc(doc):
    d = dict(doc)
    if "manifest" in d and "override_bounds" in d["manifest"]:
        m = dict(d["manifest"])
        m["override_bounds"] = {str(k): [None if x is None else b64e(x) for x in v]
                                for k, v in m["override_bounds"].items()}
        d["manifest"] = m
    return d


def restore_rows_doc(d):
    m = d.get("manifest", {})
    if "override_bounds" in m:
        m["override_bounds"] = {int(k): [None if x is None else b64d(x) for x in v]
                                for k, v in m["override_bounds"].items()}
    return d


def write_dataset(doc, out_dir, fault=None, check=True, extra_files=None):
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    fault = fault or {}
    datas = []
    for part in doc["parts"]:
        data = write_part(doc, part, fault)
        if check:
            assert_structure(data, doc, part, fault)
        p = out_dir / part["path"]
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        datas.append(data)
    m = manifest_for(doc, datas, fault.get("version", (FORMAT_VERSION, DRAFT_REVISION)))
    write_json(out_dir / "manifest.json", m)
    for rel, data in (extra_files or {}).items():
        (out_dir / rel).parent.mkdir(parents=True, exist_ok=True)
        (out_dir / rel).write_bytes(data)
    return m


def def_repeated():
    keys = [b"a"] * 3 + [b"b"] * 12 + [b"c/x"] * 5 + [b"d"] * 4
    return {"dataset": "repeated-keys", "description": "Repeated groups cross two-row pages and four-row row groups; groups stay within parts.",
            "schema_id": "conformance/repeated/v1", "key_type": "binary", "key": {"column": "key", "unique": False},
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/part-00000.parquet", "row_groups": [4, 4, 4, 3], "writer": W(2),
                       "rows": [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys[:15])]},
                      {"path": "data/part-00001.parquet", "row_groups": [4, 5], "writer": W(2),
                       "rows": [{"key_base64": b64e(k), "values": {"size": I(i+15)}} for i, k in enumerate(keys[15:])]}]}


def def_large_group():
    d = def_repeated()
    d["dataset"] = "one-large-group"
    d["description"] = "One group occupies an entire part, spanning six row groups and twelve pages."
    d["parts"] = [d["parts"][0]]
    d["parts"][0]["row_groups"] = [4] * 6
    d["parts"][0]["rows"] = [{"key_base64": b64e(b"only"), "values": {"size": I(i)}} for i in range(24)]
    return d


def def_named_key():
    d = def_repeated()
    d["dataset"] = "named-key"
    d["description"] = "The manifest names object.id as the key column; dots are literal."
    d["key"]["column"] = "object.id"
    return d


def new_invalid_docs():
    d = def_repeated()
    d["dataset"] = "grouped-key-decreasing"
    d["description"] = "A repeated-key dataset decreases inside a page."
    d["parts"][0]["rows"][4]["key_base64"] = b64e(b"bb")
    split = def_repeated()
    split["dataset"] = "group-split-parts"
    split["description"] = "A key group is split across parts; their manifest bounds overlap."
    split["parts"][1]["rows"][0]["key_base64"] = b64e(b"b")
    return [d, split]


def def_sliced():
    """Row-range entries (proposal 0002): one file in three entries with rows no entry selects at its start,
    middle and end, a second file whose ranges interleave with the first's, and a sliced entry that selects
    its whole file. Cuts fall inside key pages and row groups. The parts are stamped draft revision 1 under a
    draft revision 2 manifest (STAMP-2)."""
    a = [b"logs/%02d/f%d" % (day, f) for day in range(10) for f in range(3)]
    b = [b"logs/03/f1x", b"logs/03/g", b"logs/07/", b"logs/07/a"]
    c = [b"zz/0", b"zz/1", b"zz/2"]
    n = iter(range(1000))

    def rows(keys):
        return [{"key_base64": b64e(k), "values": {"size": I(next(n))}} for k in keys]
    return {"dataset": "sliced-entries",
            "description": ("Draft revision 2 sliced entries: data/a.parquet in three entries (rows 2-10, 12-20, "
                            "21-26 of 30; rows 0-1, 11 and 27-29 are no row of the dataset), data/b.parquet in two "
                            "entries interleaved with them, and data/c.parquet in one sliced entry that selects "
                            "every row. Cuts fall inside key pages and row groups; parts are stamped revision 1."),
            "schema_id": "conformance/sliced/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/a.parquet", "row_groups": [7, 7, 7, 9], "writer": W(3), "rows": rows(a)},
                      {"path": "data/b.parquet", "row_groups": [4], "writer": W(2), "rows": rows(b)},
                      {"path": "data/c.parquet", "row_groups": [3], "writer": W(2), "rows": rows(c)}],
            "entries": [{"part": 0, "first_row": 2, "rows": 9}, {"part": 1, "first_row": 0, "rows": 2},
                        {"part": 0, "first_row": 12, "rows": 9}, {"part": 1, "first_row": 2, "rows": 2},
                        {"part": 0, "first_row": 21, "rows": 6}, {"part": 2, "first_row": 0, "rows": 3}]}


def def_sliced_repeated():
    """Sliced entries over repeated keys, cut on group boundaries (PART-8), with an unsliced entry between."""
    keys = [b"a"] * 2 + [b"b"] * 3 + [b"c"] + [b"d"] * 3 + [b"e"] * 2 + [b"f"] * 2
    return {"dataset": "sliced-repeated",
            "description": ("Draft revision 2 sliced entries over repeated keys: data/r.parquet groups a×2 b×3 c "
                            "d×3 e×2 f×2 in entries of rows 0-1, 5 and 6-10 (b and f are no rows of the "
                            "dataset), cut on group boundaries inside pages and row groups, and the unsliced "
                            "data/s.parquet (b/x×2) between the first two."),
            "schema_id": "conformance/sliced/v1", "key_type": "binary", "key": {"column": "key", "unique": False},
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/r.parquet", "row_groups": [4, 4, 5], "writer": W(2),
                       "rows": [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys)]},
                      {"path": "data/s.parquet", "row_groups": [2], "writer": W(2),
                       "rows": [{"key_base64": b64e(b"b/x"), "values": {"size": I(100 + i)}} for i in range(2)]}],
            "entries": [{"part": 0, "first_row": 0, "rows": 2}, {"part": 1}, {"part": 0, "first_row": 5, "rows": 1},
                        {"part": 0, "first_row": 6, "rows": 5}]}


def def_sliced_stamped_2():
    """A draft revision 2 manifest whose sliced file is stamped draft revision 2 and whose unsliced file is
    stamped 1 (STAMP-2); the cuts fall inside key pages of one row group."""
    keys = [b"k/%02d" % i for i in range(10)]
    return {"dataset": "sliced-stamped-2",
            "description": ("Draft revision 2 manifest with parts stamped 2 and 1: data/x.parquet (stamped 2) in "
                            "entries of rows 1-3 and 6-8 of 10 (rows 0, 4-5 and 9 are no rows of the dataset), "
                            "cut inside two-row pages of one row group, and the unsliced data/y.parquet (stamped 1) "
                            "between them."),
            "schema_id": "conformance/sliced/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/x.parquet", "row_groups": [10], "writer": W(2), "stamp_revision": 2,
                       "rows": [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys)]},
                      {"path": "data/y.parquet", "row_groups": [2], "writer": W(2), "stamp_revision": 1,
                       "rows": [{"key_base64": b64e(b"k/04x%d" % i), "values": {"size": I(100 + i)}}
                                for i in range(2)]}],
            "entries": [{"part": 0, "first_row": 1, "rows": 3}, {"part": 1}, {"part": 0, "first_row": 6, "rows": 3}]}


def def_sliced_shared_page():
    """Two consecutive sliced entries of one file whose rows share a key page and a value page: planned bytes are
    counted per entry (proposal 0002)."""
    keys = [b"s/%d" % i for i in range(6)]
    return {"dataset": "sliced-shared-page",
            "description": ("Draft revision 2 manifest: data/z.parquet (one row group, three-row pages) in two "
                            "consecutive entries, rows 0-1 and 2-4, which share the first page of every column; "
                            "row 5 is no row of the dataset."),
            "schema_id": "conformance/sliced/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/z.parquet", "row_groups": [6], "writer": W(3),
                       "rows": [{"key_base64": b64e(k), "values": {"size": I(i)}} for i, k in enumerate(keys)]}],
            "entries": [{"part": 0, "first_row": 0, "rows": 2}, {"part": 0, "first_row": 2, "rows": 3}]}


def def_revision_2_unsliced():
    """A draft revision 2 manifest with no sliced entry, its parts stamped 2 and 1 (VER-3: valid as revision 2,
    and refused by a reader of revision 1 only)."""
    return {"dataset": "revision-2-unsliced",
            "description": ("Draft revision 2 manifest without a sliced entry: data/p.parquet stamped 2, then "
                            "data/q.parquet stamped 1, each selected whole."),
            "schema_id": "conformance/sliced/v1", "key_type": "binary",
            "columns": [{"name": "size", "type": "int64", "nullable": False}],
            "parts": [{"path": "data/p.parquet", "row_groups": [3], "writer": W(2), "stamp_revision": 2,
                       "rows": [{"key_base64": b64e(b"p/%d" % i), "values": {"size": I(i)}} for i in range(3)]},
                      {"path": "data/q.parquet", "row_groups": [2], "writer": W(2), "stamp_revision": 1,
                       "rows": [{"key_base64": b64e(b"q/%d" % i), "values": {"size": I(10 + i)}} for i in range(2)]}],
            "entries": [{"part": 0}, {"part": 1}]}


VALID = [def_repeated, def_large_group, def_named_key, def_empty, def_basic, def_multipart, def_binary_keys, def_projection, def_delimiter, def_list_bounds,
         def_non_utf8_keys, def_annotated, def_encodings, def_optional_codecs, def_lz4_raw, def_brotli_key,
         def_sliced, def_sliced_repeated, def_sliced_stamped_2, def_revision_2_unsliced,
         def_sliced_shared_page]


def def_inconsistent_all():
    return [def_inconsistent("inconsistent-column-type", "Column size is INT64 in part 0 and INT32 in part 1.",
                             {"type": "int32"}),
            def_inconsistent("inconsistent-column-repetition",
                             "Column size is REQUIRED in part 0 and OPTIONAL in part 1.", {"nullable": True}),
            def_inconsistent_width()]


def rec(name, out_dir, rows_name, valid, desc, provenance="native", fault=None, extra=None):
    r = {"name": name, "dir": str(out_dir.relative_to(CONF)), "valid": valid, "description": desc,
         "rows": f"generators/rows/{rows_name}.json" if rows_name else None,
         "producer": PRODUCER, "provenance": provenance, "command": COMMAND}
    if fault:
        r["fault"] = fault
    if extra:
        r.update(extra)
    return r


def build():
    records = []
    # 1. rows documents
    docs = [f() for f in VALID] + def_invalid_native() + [def_key_order_across_parts()] + def_inconsistent_all() + new_invalid_docs()
    for d in docs:
        d.setdefault("key", dict(DEFAULT_KEY))
        write_text(ROWS / f"{d['dataset']}.json", dumps(jsonable_rows_doc(d)))

    # 2. valid datasets, from the rows documents as written
    for f in VALID:
        name = f()["dataset"]
        doc = restore_rows_doc(load_rows(name))
        out = DATASETS / name
        extra = None
        if name == "multipart":
            # A stray Parquet file under the root that the manifest does not list (LAYOUT-1).
            stray = {"dataset": "multipart-stray", "schema_id": doc["schema_id"], "key_type": "binary",
                     "key": doc["key"], "columns": doc["columns"],
                     "parts": [{"path": "x", "row_groups": [2], "writer": W(2),
                                "rows": [{"key_base64": b64e(b"logs/2026/02/stray-%d.gz" % i),
                                          "values": {"size": I(1), "storage_class": NULL, "mtime": NULL}}
                                         for i in range(2)]}]}
            extra = {"shards/stray.parquet": write_part(stray, stray["parts"][0])}
        write_dataset(doc, out, extra_files=extra)
        records.append(rec(name, out, name, True, doc["description"]))

    # 3. native invalid datasets with their own rows (faults are declared in generators/faults.json)
    native_writer_options = {"missing-column-index-native": {"expect_no_column_index_rg": 1}}
    for name in ("key-order-within-page", "key-order-duplicate", "key-order-across-pages",
                 "key-order-across-row-groups", "key-order-duplicate-across-row-groups", "invalid-key-empty",
                 "missing-column-index-native", "inconsistent-column-type", "inconsistent-column-width",
                 "inconsistent-column-repetition", "key-order-across-parts", "grouped-key-decreasing", "group-split-parts"):
        doc = restore_rows_doc(load_rows(name))
        out = DATASETS / "invalid" / name
        write_dataset(doc, out, fault=native_writer_options.get(name, {}), check=True)
        records.append(rec(name, out, name, False, doc["description"]))

    # 4. native variants of basic (same rows, different writer options or stamps)
    basic = restore_rows_doc(load_rows("basic"))
    for name, desc, opts in BASIC_VARIANTS:
        out = DATASETS / "invalid" / name
        write_dataset(basic, out, fault=opts, check=True)
        records.append(rec(name, out, "basic", False, desc))
    return records


if __name__ == "__main__":
    import json
    print(json.dumps(build(), indent=2))

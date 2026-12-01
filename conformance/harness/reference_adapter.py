#!/usr/bin/env python3
"""Full-scan semantic reference adapter for the SeekParquet conformance suite.

    python harness/run.py --adapter "python harness/reference_adapter.py"

THIS IS NOT A SEEKPARQUET READER AND MAKES NO READER CLAIM. It exists to test
the suite itself: it answers the runner protocol (protocol.md) by scanning keys
of candidate parts with pyarrow, filtering in memory, and decoding projected
value columns on demand. It never uses page indexes to choose rows. It performs
part checks eagerly on open (manifest rules, sizes, footers, stamps, recognized
leaf annotations, key column shape, column consistency and sorting_columns).
Read-time checks cover candidate parts' page indexes, key order, empty and
non-UTF-8 keys and page bounds, using generators/parquet_meta.py and the raw
checks in parquet_rules.py. Full validation also decodes all value columns.
These scans may detect faults earlier than an indexed reader must, which the
protocol allows.

Draft revision 2 sliced entries are read as the rows first_row to
first_row + rows - 1 of their part file; each file is checked once however many
entries name it. --draft-revisions 1 makes it a draft revision 1 reader, to
check how the suite treats an adapter without draft revision 2.

Snapshots (section 2.1): an open follows CURRENT, or opens the snapshot a request
names by digest, and checks the snapshot's bytes against its name.
--no-snapshots makes it a reader without snapshots, which reads manifest.json.

It shares no query code with oracle.py, so agreement between the two is a check
on the expected answers. It needs pyarrow and jsonschema
(generators/requirements.txt).
"""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import os
import sys
from contextlib import contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONF = HERE.parent
sys.path.insert(0, str(CONF / "generators"))

import jsonschema  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

import parquet_meta as pm  # noqa: E402
sys.path.insert(0, str(CONF))
import parquet_rules as rules  # noqa: E402

SCHEMA = json.loads((CONF.parent / "spec" / "manifest.schema.json").read_text(encoding="utf-8"))
SUPPORTED = [(0, 1), (0, 2)]
SNAPSHOTS = True  # follow CURRENT and open snapshots by digest (section 2.1); --no-snapshots turns it off
HEX = set("0123456789abcdef")
MAX_INT = (1 << 63) - 1
LEVELS = ["structural", "profile", "full"]


class Refusal(Exception):
    def __init__(self, code, msg=""):
        super().__init__(f"{code}: {msg}")
        self.code = code


class BadRequest(Exception):
    pass


class NotSupported(Exception):
    def __init__(self, code, msg=""):
        super().__init__(msg)
        self.code = code


# --------------------------------------------------------------------------
# Manifest (section 3)

class Num:
    """A JSON number written with a fraction or exponent (MAN-6 forbids it for integers)."""

    def __init__(self, text):
        self.text = text


def _pairs(pairs):
    seen = {}
    for k, v in pairs:
        if k in seen:
            raise Refusal("invalid_manifest", f"duplicate member {k!r}")
        seen[k] = v
    return seen


def _walk_strings(x):
    if isinstance(x, str):
        yield x
    elif isinstance(x, dict):
        for k, v in x.items():
            yield k
            yield from _walk_strings(v)
    elif isinstance(x, list):
        for v in x:
            yield from _walk_strings(v)


def _is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


def canonical_b64(s):
    if not isinstance(s, str):
        raise ValueError("not a string")
    b = base64.b64decode(s, validate=True)
    if base64.b64encode(b).decode("ascii") != s:
        raise ValueError("not canonical")
    return b


def path_ok(p):
    if not isinstance(p, str) or not p or p.startswith("/"):
        return False
    for seg in p.split("/"):
        if seg in ("", ".", "..") or "\\" in seg or any(ord(c) < 0x20 or ord(c) == 0x7F for c in seg):
            return False
    return True


def is_digest(s):
    return isinstance(s, str) and len(s) == 64 and set(s) <= HEX


def manifest_bytes(root: Path, snapshot=None):
    """The bytes of the manifest an open reads (section 2.1): the snapshot named by digest, else the one CURRENT
    names (SNAPSHOT-3), else manifest.json. A snapshot's bytes must hash to its name; nothing falls back."""
    if snapshot is None and SNAPSHOTS and os.path.lexists(root / "CURRENT"):
        cur = (root / "CURRENT").read_bytes()
        if len(cur) != 65 or cur[64:] != b"\n" or not is_digest(cur[:64].decode("latin-1")):
            raise Refusal("invalid_current", repr(cur[:80]))
        snapshot = cur[:64].decode("ascii")
    if snapshot is None:
        mp = root / "manifest.json"
        if not mp.is_file():
            raise Refusal("no_manifest")
        return mp.read_bytes()
    mp = root / "manifests" / f"{snapshot}.json"
    if not mp.is_file():
        raise Refusal("missing_manifest", f"manifests/{snapshot}.json")
    raw = mp.read_bytes()
    if hashlib.sha256(raw).hexdigest() != snapshot:
        raise Refusal("manifest_mismatch", f"manifests/{snapshot}.json")
    return raw


def load_manifest(root: Path, snapshot=None):
    raw = manifest_bytes(root, snapshot)
    if raw.startswith(b"\xef\xbb\xbf"):
        raise Refusal("invalid_manifest", "byte order mark")
    try:
        text = raw.decode("utf-8")
        m = json.loads(text, object_pairs_hook=_pairs, parse_float=Num,
                       parse_constant=lambda c: (_ for _ in ()).throw(ValueError(c)))
    except Refusal:
        raise
    except ValueError as e:
        raise Refusal("invalid_manifest", f"not JSON: {e}") from None
    if not isinstance(m, dict):
        raise Refusal("invalid_manifest", "not an object")
    for s in _walk_strings(m):
        try:
            s.encode("utf-8")
        except UnicodeEncodeError:
            raise Refusal("invalid_manifest", "unpaired surrogate") from None
    # MAN-7: the version members are checked for well-formedness first, then for support.
    fv, dr = m.get("format_version"), m.get("draft_revision", None)
    if m.get("format") != "seekparquet":
        raise Refusal("invalid_manifest", "format")
    if not _is_int(fv) or not 0 <= fv <= MAX_INT:
        raise Refusal("invalid_manifest", "format_version is not an integer in range (MAN-6, MAN-7)")
    if fv == 0:
        if not _is_int(dr) or not 1 <= dr <= MAX_INT:
            raise Refusal("invalid_manifest", "format_version 0 needs a draft_revision in 1..2^63-1")
    elif "draft_revision" in m:
        raise Refusal("invalid_manifest", "draft_revision is only allowed with format_version 0")
    if (fv, dr) not in SUPPORTED:
        raise Refusal("unsupported_version", f"({fv}, {dr})")
    # MAN-6 applies to the defined integer members only: a number spelled with a fraction or exponent is a
    # Num, which the schema's "integer" type rejects there; numbers inside extensions are ordinary JSON.
    errs = list(jsonschema.Draft202012Validator(SCHEMA).iter_errors(m))
    if errs:
        raise Refusal("invalid_manifest", errs[0].message)
    if dr == 1 and any("first_row" in p or "file_rows" in p for p in m["parts"]):
        raise Refusal("invalid_manifest", "first_row and file_rows are members of draft revision 2 only (MAN-3)")
    by_path = {}
    bounds = []
    for p in m["parts"]:
        if not path_ok(p["path"]):
            raise Refusal("invalid_manifest", f"path {p['path']!r}")
        if ("first_row" in p) != ("file_rows" in p):
            raise Refusal("invalid_manifest", "first_row and file_rows appear together (PART-6)")
        if "first_row" in p and p["first_row"] + p["rows"] > p["file_rows"]:
            raise Refusal("invalid_manifest", "first_row + rows exceeds file_rows (PART-6)")
        by_path.setdefault(p["path"], []).append(p)
        try:
            lo, hi = canonical_b64(p["min_key_base64"]), canonical_b64(p["max_key_base64"])
        except (ValueError, binascii.Error):
            raise Refusal("invalid_manifest", "base64") from None
        if not lo or not hi:
            raise Refusal("invalid_manifest", "empty key")
        bounds.append((lo, hi))
    for path, entries in by_path.items():
        check_file_entries(path, entries)
    for i, (lo, hi) in enumerate(bounds):
        if lo > hi or (i and bounds[i - 1][1] >= lo):
            raise Refusal("invalid_manifest", f"part bounds not ascending and disjoint at part {i} (PART-4)")
    return m, bounds


def is_sliced(entry):
    return "first_row" in entry


def check_file_entries(path, entries):
    """PART-1 and PART-7 for the entries that name one path, in manifest order."""
    if len(entries) == 1:
        return
    if not all(is_sliced(e) for e in entries):
        raise Refusal("invalid_manifest", f"path {path!r} is named twice, and not only by sliced entries (PART-1)")
    first = entries[0]
    for e in entries[1:]:
        for member in ("bytes", "file_rows", "sha256"):
            if e.get(member) != first.get(member):
                raise Refusal("invalid_manifest", f"entries of {path!r} disagree on {member} (PART-7)")
    for a, b in zip(entries, entries[1:]):
        if a["first_row"] + a["rows"] > b["first_row"]:
            raise Refusal("invalid_manifest", f"row ranges of {path!r} overlap or descend (PART-7)")


# --------------------------------------------------------------------------
# Parts

def top_level(pf):
    """[(name, SchemaElement, signature, leaf indexes)] for each top-level field."""
    sch = pf.schema
    out = []
    idx = 1
    leaf = 0

    def sig(i):
        nonlocal leaf
        el = sch[i]
        kids = el.get(pm.SE_NUM_CHILDREN) or 0
        parts = [el.get(pm.SE_NAME), el.get(pm.SE_REPETITION, 0)]
        j = i + 1
        leaves = []
        if kids:
            sub = []
            for _ in range(kids):
                s, j, lv = sig(j)
                sub.append(s)
                leaves += lv
            parts.append(tuple(sub))
        else:
            parts += [el.get(pm.SE_TYPE), el.get(pm.SE_TYPE_LENGTH)]
            leaves = [leaf]
            leaf += 1
        return tuple(parts), j, leaves

    for _ in range(sch[0].get(pm.SE_NUM_CHILDREN, 0)):
        s, nxt, leaves = sig(idx)
        out.append((sch[idx].get(pm.SE_NAME).decode("utf-8", "replace"), sch[idx], s, leaves))
        idx = nxt
    return out


def part_path(root, rel):
    """The file of a manifest part path, confined to the dataset root (PART-1)."""
    full = (root / rel).resolve()
    if os.path.commonpath([str(full), str(root.resolve())]) != str(root.resolve()):
        raise Refusal("invalid_manifest", "path outside root")
    if not full.is_file():
        raise Refusal("missing_part", rel)
    return full


@contextmanager
def decoding():
    """Arrow decoding: a feature Arrow does not implement is unsupported (CHECK-5, VAL-1); other failures are
    invalid_parquet."""
    try:
        yield
    except pa.ArrowNotImplementedError as e:
        raise NotSupported("unsupported_encoding", str(e)) from None
    except (OSError, pa.ArrowException) as e:
        raise Refusal("invalid_parquet", str(e)) from None


class Part:
    """A part file, checked once however many entries name it (CHECK-1)."""

    def __init__(self, root, entry, manifest):
        # Every entry that names the file agrees on bytes and file_rows (PART-7), so any of them describes it.
        self.rows = entry["file_rows"] if is_sliced(entry) else entry["rows"]
        self.keys = None  # every key of the file, once the read-time checks of all its row groups passed
        self.entries = []  # the manifest entries that name the file
        self.key_name = manifest["key"]["column"]
        self.unique = manifest["key"]["unique"]
        rel = entry["path"]
        self.path = part_path(root, rel)
        self.data = self.path.read_bytes()
        if len(self.data) != entry["bytes"]:
            raise Refusal("part_mismatch", f"{rel}: size {len(self.data)} != {entry['bytes']}")
        # CHECK-1: length first, then PARE at either end is encryption (FILE-2), then anything but PAR1.
        if len(self.data) < 12:
            raise Refusal("invalid_footer", f"{rel}: shorter than 12 bytes")
        if b"PARE" in (self.data[:4], self.data[-4:]):
            raise NotSupported("unsupported_encryption", f"{rel}: PARE magic")
        try:
            self.pf = pm.read_parquet(self.data)
            rules.annotations(self.pf)
            self.fields = top_level(self.pf)
        except pm.SignedPlaintextFooter as e:
            raise NotSupported("unsupported_encryption", f"{rel}: {e}") from None
        except (pm.ParquetMetaError, pm.ThriftError, AttributeError, IndexError, TypeError) as e:
            raise Refusal("invalid_footer", f"{rel}: {e}") from None
        if self.pf.meta.has(8) or self.pf.meta.has(9):  # FILE-2: encryption declared in the footer
            raise NotSupported("unsupported_encryption", f"{rel}: encryption declared in the footer")
        for rg in self.pf.row_groups:
            for cc in rg.items_of(pm.RG_COLUMNS):
                if cc.has(pm.CC_FILE_PATH):
                    raise Refusal("invalid_footer", "file_path set (FILE-1)")
        rows = sum(rg.get(pm.RG_NUM_ROWS, 0) for rg in self.pf.row_groups)
        num_rows = self.pf.meta.get(pm.FMD_NUM_ROWS)
        if rows != num_rows:
            raise Refusal("invalid_footer", f"{rel}: row groups hold {rows} rows, footer says {num_rows}")
        if num_rows != self.rows:
            raise Refusal("part_mismatch", f"{rel}: rows {num_rows} != {self.rows} (file_rows of a sliced entry)")
        self.check_stamps(manifest)
        self.check_key()
        for ri, rg in enumerate(self.pf.row_groups):
            if not rg.get(pm.RG_NUM_ROWS):
                continue
            sc = rg.get(pm.RG_SORTING)
            if sc is None or not sc.items or sc.items[0].get(pm.SC_COLUMN_IDX) != self.key_leaf \
                    or sc.items[0].get(pm.SC_DESCENDING):
                raise Refusal("missing_sorting_columns", f"{rel} row group {ri}")

    def check_stamps(self, m):
        want = {"seekparquet.format_version": str(m["format_version"]), "seekparquet.schema_id": m["schema_id"],
                "seekparquet.key_column": m["key"]["column"], "seekparquet.key_unique": str(m["key"]["unique"]).lower()}
        revisions = None
        if m["format_version"] == 0:
            # STAMP-2: a draft revision 2 manifest accepts parts stamped 1 or 2.
            revisions = ["1", "2"] if m["draft_revision"] == 2 else [str(m["draft_revision"])]
        got = {}
        for e in self.pf.meta.items_of(pm.FMD_KV):
            k = e.get(pm.KV_KEY, b"")
            if k.decode("utf-8", "replace") in set(want) | {"seekparquet.draft_revision"}:
                ks = k.decode("utf-8", "replace")
                if ks in got:
                    raise Refusal("stamp_mismatch", f"duplicate {ks}")
                v = e.get(pm.KV_VALUE)
                got[ks] = None if v is None else v.decode("utf-8", "replace")
        for k, v in want.items():
            if got.get(k) != v:
                raise Refusal("stamp_mismatch", f"{k}: {got.get(k)!r} != {v!r}")
        if revisions is not None and got.get("seekparquet.draft_revision") not in revisions:
            raise Refusal("stamp_mismatch", f"seekparquet.draft_revision: {got.get('seekparquet.draft_revision')!r} "
                                            f"not in {revisions}")
        if m["format_version"] != 0 and "seekparquet.draft_revision" in got:
            raise Refusal("stamp_mismatch", "draft_revision on a non-draft file")

    def check_key(self):
        f = next((x for x in self.fields if x[0] == self.key_name), None)
        if f is None:
            raise Refusal("invalid_key_column", "no key column")
        _n, el, _sig, leaves = f
        if el.get(pm.SE_NUM_CHILDREN) or el.get(pm.SE_TYPE) != 6 or el.get(pm.SE_REPETITION, 0) != 0:
            raise Refusal("invalid_key_column", "key is not a REQUIRED BYTE_ARRAY leaf")
        ct, lt = el.get(6), el.get(10)
        lt_kinds = [fid for fid, _t, _v in lt.fields] if lt is not None else []
        if ct not in (None, 0) or lt_kinds not in ([], [1]):
            raise Refusal("invalid_key_column", "key annotation other than STRING/UTF8")
        self.utf8 = ct == 0 or lt_kinds == [1]
        self.key_leaf = leaves[0]
        orders = self.pf.meta.get(7)
        nleaves = len(self.pf.leaf_columns())
        if orders is None or len(orders.items) != nleaves or not orders.items[self.key_leaf].has(1):
            raise Refusal("invalid_key_column", "column_orders missing or not TYPE_ORDER for key")

    # --- read-time checks (CHECK-2), done over the whole part --------------
    def index_checks(self, ri):
        """RG-2 to RG-4, including the header-based parts of RG-3. Returns page row intervals."""
        rg = self.pf.row_groups[ri]
        n = rg.get(pm.RG_NUM_ROWS)
        cc = rg.items_of(pm.RG_COLUMNS)[self.key_leaf]
        try:
            ci = pm.read_index(self.pf, cc, "column")
            oi = pm.read_index(self.pf, cc, "offset")
        except (pm.ParquetMetaError, pm.ThriftError) as e:
            raise Refusal("invalid_page_index", str(e)) from None
        if ci is None or oi is None:
            raise Refusal("missing_page_index", f"row group {ri}")
        rules.field(ci, pm.CI_BOUNDARY, pm.CT_I32, 'invalid_page_index')
        locs = oi.items_of(pm.OI_PAGE_LOCATIONS)
        rules.indexed_headers(self.pf, cc, locs, n)
        if not locs:
            raise Refusal("invalid_page_index", "empty OffsetIndex")
        firsts = [x.get(pm.PL_FIRST_ROW) for x in locs]
        if firsts[0] != 0 or any(b <= a for a, b in zip(firsts, firsts[1:])) or firsts[-1] >= n:
            raise Refusal("invalid_page_index", f"first_row_index {firsts}")
        md = cc.get(pm.CC_META)
        start = md.get(pm.CMD_DICT_PAGE_OFFSET) or md.get(pm.CMD_DATA_PAGE_OFFSET)
        start = min(start, md.get(pm.CMD_DATA_PAGE_OFFSET))
        end = start + md.get(pm.CMD_TOTAL_COMPRESSED)
        for x in locs:
            off, size = x.get(pm.PL_OFFSET), x.get(pm.PL_SIZE)
            if off is None or size is None or off < start or size <= 0 or off + size > end or end > self.pf.footer_start:
                raise Refusal("invalid_page_index", "page location outside the column chunk or file")
        try:
            pages = [page for page in rules.physical_pages(self.pf, cc) if page.type in (0, 3)]
        except pm.ParquetMetaError as e:
            raise Refusal("invalid_parquet", str(e)) from None
        if [(p.offset, p.header_len + p.compressed_size) for p in pages] != \
                [(x.get(pm.PL_OFFSET), x.get(pm.PL_SIZE)) for x in locs]:
            raise Refusal("invalid_page_index", "OffsetIndex does not locate exactly the data pages")
        intervals = [(a, b) for a, b in zip(firsts, firsts[1:] + [n])]
        for p, (a, b) in zip(pages, intervals):
            rows = p.num_rows if p.num_rows is not None else p.num_values
            if rows != b - a:
                raise Refusal("invalid_page_index", f"page holds {rows} rows, index says {b - a}")
        nulls, mins, maxs = (ci.items_of(f) for f in (pm.CI_NULL_PAGES, pm.CI_MIN, pm.CI_MAX))
        if not (len(nulls) == len(mins) == len(maxs) == len(locs)):
            raise Refusal("invalid_page_index", "ColumnIndex list lengths")
        if any(nulls):
            raise Refusal("invalid_page_index", "null page")
        return intervals, mins, maxs

    def check_encoding(self, ri, selected):
        for ci in selected:
            cc = self.pf.row_groups[ri].items_of(pm.RG_COLUMNS)[ci]
            try:
                pages = rules.physical_pages(self.pf, cc)
            except (pm.ParquetMetaError, pm.ThriftError) as e:
                raise Refusal("invalid_parquet", str(e)) from None
            rules.encoding_support(self.pf, cc, pages)

    def key_checks(self, ri, intervals, mins, maxs, prev):
        """KEY-2, KEY-3, KEY-6, RG-5 over the decoded keys of one row group. Returns the last key."""
        self.check_encoding(ri, {self.key_leaf})
        with decoding():
            col = pq.ParquetFile(pa.BufferReader(rules.arrow_bytes(self.pf, {self.key_leaf}))).read_row_group(
                ri, columns=[self.key_name], use_threads=False).column(0).combine_chunks()
        if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
            col = col.view(pa.binary() if pa.types.is_string(col.type) else pa.large_binary())
        keys = col.to_pylist()
        for (a, b), lo, hi in zip(intervals, mins, maxs):
            if self.utf8:
                for bound in (lo, hi):
                    try:
                        bound.decode("utf-8")
                    except UnicodeDecodeError:
                        raise Refusal("invalid_page_index", "bound is not UTF-8 (KEY-6)") from None
            for k in keys[a:b]:
                if not k:
                    raise Refusal("invalid_key", "empty key")
                if self.utf8:
                    try:
                        k.decode("utf-8")
                    except UnicodeDecodeError:
                        raise Refusal("invalid_key", "key is not UTF-8 (KEY-6)") from None
                if prev is not None and (k < prev or self.unique and k == prev):
                    raise Refusal("key_order", f"{k!r} after {prev!r}")
                prev = k
            if keys[a:b] and (lo > keys[a] or hi < keys[b - 1]):
                raise Refusal("invalid_page_index", "keys outside page bounds (RG-5)")
        return prev, keys

    def checked_keys(self):
        """Every key of the file in file order, after the read-time checks (CHECK-2) of every row group, which
        hold for the whole file whichever of its rows are selected (section 5)."""
        if self.keys is None:
            prev, keys = None, []
            for ri, rg in enumerate(self.pf.row_groups):
                if not rg.get(pm.RG_NUM_ROWS):
                    continue
                intervals, mins, maxs = self.index_checks(ri)
                prev, group_keys = self.key_checks(ri, intervals, mins, maxs, prev)
                keys += group_keys
            self.keys = keys
        return self.keys


class Entry:
    """A manifest entry: rows first_row to first_row + rows - 1 of a part file."""

    def __init__(self, part, manifest_entry, bounds):
        self.part = part
        self.first_row = manifest_entry.get("first_row", 0)
        self.rows = manifest_entry["rows"]
        self.sliced = is_sliced(manifest_entry)
        self.lo, self.hi = bounds

    def keys(self):
        return self.part.checked_keys()[self.first_row:self.first_row + self.rows]

    def check_bounds(self):
        """PART-3 (the exact first and last selected keys) and, for a sliced entry, PART-8 (no group of equal keys
        divided at either cut): bounds_mismatch."""
        keys = self.keys()
        if keys[0] != self.lo or keys[-1] != self.hi:
            raise Refusal("bounds_mismatch", "manifest bounds differ from the entry's first and last keys")
        if self.sliced:
            file_keys = self.part.checked_keys()
            end = self.first_row + self.rows
            if self.first_row > 0 and not file_keys[self.first_row - 1] < self.lo:
                raise Refusal("bounds_mismatch", "the entry's first row continues a group of equal keys (PART-8)")
            if end < len(file_keys) and not file_keys[end] > self.hi:
                raise Refusal("bounds_mismatch", "the entry's last row's group continues after it (PART-8)")


class Dataset:
    def __init__(self, root, snapshot=None):
        self.root = Path(root)
        self.state = None  # Refusal or None after open
        self.read_state = {}
        self.rows = {}
        self.colcache = {}
        self.manifest, self.bounds = load_manifest(self.root, snapshot)
        self.unique = self.manifest["key"]["unique"]
        files = {}  # path -> Part: one per file, however many entries name it
        self.entries = []
        for e, bounds in zip(self.manifest["parts"], self.bounds):
            if e["path"] not in files:
                files[e["path"]] = Part(self.root, e, self.manifest)
            self.entries.append(Entry(files[e["path"]], e, bounds))
            files[e["path"]].entries.append(self.entries[-1])
        self.parts = list(files.values())
        sigs = {}
        for p in self.parts:
            for name, _el, sig, _l in p.fields:
                if name in sigs and sigs[name] != sig[1:]:
                    raise Refusal("inconsistent_column", name)
                sigs[name] = sig[1:]
        self.nested = {}
        for p in self.parts:
            for name, el, _sig, _l in p.fields:
                self.nested[name] = bool(el.get(pm.SE_NUM_CHILDREN)) or el.get(pm.SE_REPETITION, 0) == 2

    def structural(self):
        for p in self.parts:
            for ri, rg in enumerate(p.pf.row_groups):
                if rg.get(pm.RG_NUM_ROWS):
                    p.index_checks(ri)

    def entry_keys(self, selected):
        """[(entry index, its selected keys)] for the entries in selected, in manifest order, after the read-time
        checks: every row group of their files, key order from one entry's last selected key to the next one's
        first (KEY-3), and the bounds and PART-8 of every sliced entry of those files, selected or not: this
        adapter decodes every key page of a file it reads, so every sliced end lies on a decoded page (CHECK-2)."""
        out = []
        prev = None
        for ei in selected:
            entry = self.entries[ei]
            keys = entry.keys()
            if prev is not None and (keys[0] < prev or self.unique and keys[0] == prev):
                raise Refusal("key_order", f"entry {ei} starts at {keys[0]!r} after {prev!r}")
            for sibling in entry.part.entries:
                if sibling.sliced:
                    sibling.check_bounds()
            prev = keys[-1]
            out.append((ei, keys))
        return out

    def profile(self):
        """Validation at the profile level: every key of every file, and every entry's bounds (PART-3, PART-8)."""
        self.entry_keys(range(len(self.entries)))
        for entry in self.entries:
            entry.check_bounds()

    def full(self):
        tables = []
        for p in self.parts:
            selected = set(range(len(p.pf.leaf_columns())))
            for ri, rg in enumerate(p.pf.row_groups):
                if rg.get(pm.RG_NUM_ROWS):
                    p.check_encoding(ri, selected)
            with decoding():
                t = pq.read_table(pa.BufferReader(rules.arrow_bytes(p.pf, selected)), use_threads=False)
                for c in t.columns:
                    c.combine_chunks()
            if any(len(c) != p.rows for c in t.columns):
                raise Refusal("invalid_parquet", "column row count")
            tables.append(t)
        return tables

    def needed_entries(self, req):
        """Use manifest bounds to avoid decoding keys a request cannot need."""
        prefix = b64arg(req, "prefix_base64")
        start = b64arg(req, "start_base64")
        end = b64arg(req, "end_base64")
        cursor = cursor_arg(req)
        upper = None
        if prefix:
            for i in range(len(prefix) - 1, -1, -1):
                if prefix[i] != 255:
                    upper = prefix[:i] + bytes([prefix[i] + 1])
                    break
        lower = max(x for x in (start, prefix, b'') if x is not None)
        upper_bounds = [x for x in (end, upper) if x is not None]
        if upper_bounds and lower >= min(upper_bounds):
            return ()
        selected = []
        for ei, (lo, hi) in enumerate(self.bounds):
            if start is not None and (hi < start or req.get("start_exclusive", False) and hi == start):
                continue
            if end is not None and lo >= end or prefix is not None and hi < prefix or upper is not None and lo >= upper:
                continue
            if cursor is not None:
                if hi < cursor[1] or (hi == cursor[1] and (cursor[0] == "prefix" or self.manifest["key"]["unique"])):
                    continue
                if cursor[0] == "prefix" and lo.startswith(cursor[1]) and hi.startswith(cursor[1]):
                    continue
            selected.append(ei)
        return tuple(selected)

    def load(self, req):
        """Read keys of candidate entries; value decoding is projection-dependent. A row's position is its part
        file and its index in the file."""
        selected = self.needed_entries(req)
        if selected in self.read_state:
            raise self.read_state[selected]
        if selected in self.rows:
            return self.rows[selected]
        try:
            selected_keys = self.entry_keys(selected)
        except (Refusal, rules.RuleError, NotSupported) as r:
            self.read_state[selected] = r
            raise
        rows = []
        for ei, keys in selected_keys:
            entry = self.entries[ei]
            for i, k in enumerate(keys):
                rows.append((k, (entry.part, entry.first_row + i)))
        previous, offset = None, 0
        positioned = []
        for key, pos in rows:
            offset = offset + 1 if key == previous else 0
            previous = key
            positioned.append((key, offset, pos))
        self.rows[selected] = positioned
        return positioned

    def value(self, key, pos, col):
        """The protocol value of one projected column, converted lazily per (part file, column)."""
        p, ri = pos
        if col == self.manifest["key"]["column"]:
            return {"bytes_base64": base64.b64encode(key).decode("ascii")}
        field = next((f for f in p.fields if f[0] == col), None)
        if field is None:
            return {"absent": True}  # COL-2 / COL-7
        vals = self.colcache.get((p, col))
        if vals is None:
            el = field[1]
            selected = set(field[3])
            for gi, group in enumerate(p.pf.row_groups):
                if group.get(pm.RG_NUM_ROWS):
                    p.check_encoding(gi, selected)
            with decoding():
                table = pq.read_table(pa.BufferReader(rules.arrow_bytes(p.pf, selected)), columns=[col], use_threads=False)
                vals = to_protocol(table.column(col).combine_chunks(), el.get(pm.SE_TYPE), el.get(pm.SE_TYPE_LENGTH))
            self.colcache[(p, col)] = vals
        return vals[ri]


def to_protocol(arr, ptype, type_length=None):
    """Physical Parquet values as protocol values (protocol.md, Encoding).

    Arrow presents annotated columns as logical values (dates, timestamps, decimals, unsigned integers);
    they are mapped back to the footer's physical type here.
    """
    from decimal import Context
    t = arr.type
    if ptype == 4:
        bits = arr.view(pa.uint32()).to_pylist()
        return [{"null": True} if b is None else {"float32": f"{b:08x}"} for b in bits]
    if ptype == 5:
        bits = arr.view(pa.uint64()).to_pylist()
        return [{"null": True} if b is None else {"float64": f"{b:016x}"} for b in bits]
    if ptype in (1, 2) and (pa.types.is_temporal(t)):
        arr = arr.view(pa.int32() if t.bit_width == 32 else pa.int64())
    out = []
    dec = pa.types.is_decimal(t)
    scale = t.scale if dec else 0
    ctx = Context(prec=100)
    for x in arr.to_pylist():
        if x is None:
            out.append({"null": True})
        elif ptype == 0:
            out.append({"bool": bool(x)})
        elif ptype in (1, 2):
            if dec:
                x = int(x.scaleb(scale, ctx))
            w = 32 if ptype == 1 else 64
            x %= 1 << w
            out.append({"int": str(x - (1 << w) if x >= 1 << (w - 1) else x)})
        elif ptype in (6, 7):
            if dec:
                u = int(x.scaleb(scale, ctx))
                if ptype == 7:
                    b = u.to_bytes(type_length, "big", signed=True)
                else:
                    b = u.to_bytes(max(1, (u.bit_length() + 8) // 8), "big", signed=True)
            else:
                b = x.encode("utf-8") if isinstance(x, str) else bytes(x)
            out.append({"bytes_base64": base64.b64encode(b).decode("ascii")})
        else:
            raise NotSupported("unsupported_encoding", f"physical type {ptype}")
    return out


# --------------------------------------------------------------------------
# Requests

DATASETS = {}


def get_dataset(path, snapshot=None):
    d = DATASETS.get((path, snapshot))
    if d is None:
        try:
            d = Dataset(path, snapshot)
        except Refusal as r:
            d = r
        DATASETS[(path, snapshot)] = d
    if isinstance(d, Refusal):
        raise d
    return d


def b64arg(req, name, required=False):
    v = req.get(name)
    if v is None:
        if required:
            raise BadRequest(f"{name} is required")
        return None
    try:
        return canonical_b64(v)
    except (ValueError, binascii.Error):
        raise BadRequest(f"{name} is not canonical base64") from None


def parse_request(line):
    """A request line. Number spellings are kept where they matter: -0, fractions and exponents are never integers."""
    return json.loads(line, parse_float=Num, parse_constant=Num, parse_int=lambda s: Num(s) if s == "-0" else int(s))


def cursor_arg(req):
    """PAGE-1: None, ("row", key, offset), or ("prefix", bytes, None), which only list accepts."""
    if "after" not in req:
        return None
    a = req["after"]
    if not isinstance(a, dict):
        raise BadRequest("cursor must be an object")
    if set(a) == {"prefix_base64"}:
        if req.get("op") != "list":
            raise BadRequest("a prefix cursor is valid only for list")
        return ("prefix", b64arg(a, "prefix_base64", True), None)
    if set(a) == {"key_base64", "offset"} and _is_int(a["offset"]) and 0 <= a["offset"] <= MAX_INT:
        return ("row", b64arg(a, "key_base64", True), a["offset"])
    raise BadRequest("malformed cursor")


def past_cursor(cursor, key, offset):
    if cursor is None:
        return True
    tag, c, n = cursor
    if tag == "prefix":
        return key > c and not key.startswith(c)
    return key > c or key == c and offset > n


def common_args(req):
    cursor_arg(req)
    limit = req.get("limit")
    if not _is_int(limit) or limit < 1:
        raise BadRequest("limit must be a positive integer")
    cols = req.get("columns", [])
    if not isinstance(cols, list) or not all(isinstance(c, str) for c in cols):
        raise BadRequest("columns must be an array of strings")
    if "start_exclusive" in req and not isinstance(req["start_exclusive"], bool):
        raise BadRequest("start_exclusive must be a boolean")
    return limit, cols


def project(ds, key, pos, cols):
    return [ds.value(key, pos, c) for c in cols]


def do_range(ds, req):
    limit, cols = common_args(req)
    prefix = b64arg(req, "prefix_base64")
    start, end = b64arg(req, "start_base64"), b64arg(req, "end_base64")
    excl = req.get("start_exclusive", False)
    for c in cols:
        if ds.nested.get(c):
            raise NotSupported("unsupported_projection", c)
    rows = ds.load(req)
    entries = []
    cursor = cursor_arg(req)
    for k, offset, v in rows:
        if len(entries) >= limit:
            break
        if not past_cursor(cursor, k, offset):
            continue
        if start is not None and (k < start or (excl and k == start)):
            continue
        if end is not None and k >= end:
            break
        if prefix is not None and not k.startswith(prefix):
            continue
        entries.append({"kind": "row", "key_base64": base64.b64encode(k).decode(), "offset": offset, "values": project(ds, k, v, cols)})
    return entries


def do_list(ds, req):
    limit, cols = common_args(req)
    prefix = b64arg(req, "prefix_base64") or b""
    d = b64arg(req, "delimiter_base64", required=True)
    if len(d) != 1:
        raise BadRequest("delimiter must be one byte")
    end = b64arg(req, "end_base64")
    for c in cols:
        if ds.nested.get(c):
            raise NotSupported("unsupported_projection", c)
    rows = ds.load(req)
    entries = []
    last_prefix = None
    cursor = cursor_arg(req)
    for k, offset, v in rows:
        if len(entries) >= limit:
            break
        if k[: len(prefix)] != prefix or (end is not None and k >= end) or not past_cursor(cursor, k, offset):
            continue
        rest = k[len(prefix):]
        if d in rest:
            cp = k[: len(prefix) + rest.index(d) + 1]
            if cp == last_prefix:
                continue
            last_prefix = cp
            entry = {"kind": "prefix", "key_base64": base64.b64encode(cp).decode()}
            if k == cp:  # LIST-8
                entry["exact"] = {"offset": offset, "values": project(ds, k, v, cols)}
            entries.append(entry)
        else:
            entries.append({"kind": "row", "key_base64": base64.b64encode(k).decode(), "offset": offset, "values": project(ds, k, v, cols)})
    return entries


def do_digest(path, snapshot=None):
    """VAL-2: hash the manifest-listed bytes of each part file that declares sha256, once however many entries
    name it (they agree on it, PART-7), without opening any part as Parquet (digest has no prerequisite level)."""
    root = Path(path)
    checked = 0
    try:
        manifest, _bounds = load_manifest(root, snapshot)
        hashed = set()
        for e in manifest["parts"]:
            if "sha256" in e and e["path"] not in hashed:
                hashed.add(e["path"])
                checked += 1
                if hashlib.sha256(part_path(root, e["path"]).read_bytes()).hexdigest() != e["sha256"]:
                    return {"digest": {"result": "failed", "code": "digest_mismatch", "checked": checked}}
    except Refusal as r:
        return {"digest": {"result": "incomplete", "reason": f"the part files cannot be identified ({r.code})"}}
    return {"digest": {"result": "complete", "checked": checked}}


def do_validate(path, level, snapshot=None):
    """VAL-1: each level completes, fails with a code, or is incomplete with a reason; a level whose
    prerequisite did not complete is incomplete, and lower levels keep their results."""
    if level == "digest":
        return do_digest(path, snapshot)
    out = {}
    blocked = False
    for lvl in LEVELS[: LEVELS.index(level) + 1]:
        if blocked:
            out[lvl] = {"result": "incomplete", "reason": "a prerequisite level did not complete"}
            continue
        try:
            if lvl == "structural":
                ds = get_dataset(path, snapshot)
                ds.structural()
            elif lvl == "profile":
                ds.profile()
            else:
                ds.full()
            out[lvl] = {"result": "complete"}
        except rules.RuleError as e:
            out[lvl] = ({"result": "incomplete", "code": e.code, "reason": str(e)} if e.code.startswith("unsupported_")
                        else {"result": "failed", "code": e.code})
            blocked = True
        except Refusal as r:
            out[lvl] = {"result": "failed", "code": r.code}
            blocked = True
        except NotSupported as u:
            out[lvl] = {"result": "incomplete", "code": u.code, "reason": f"unsupported ({u.code}): {u}"}
            blocked = True
    return out


def handle(req):
    op = req.get("op")
    if op == "hello":
        return {"status": "ok", "implementation": "seekparquet-conformance-reference (full scan, not a reader)",
                "version": "0.1.0", "supports": [{"format_version": f, "draft_revision": d} for f, d in SUPPORTED],
                "targets": ["reader", "validator-structural", "validator-profile", "validator-full",
                            "validator-digest"],
                "capabilities": ["open", "range", "list", "projection", "verify", "validate:structural",
                                 "validate:profile", "validate:full", "validate:digest"]
                                + (["snapshots"] if SNAPSHOTS else [])}
    path = req.get("dataset")
    if not isinstance(path, str):
        return {"status": "invalid_request", "message": "dataset is required"}
    snapshot = req.get("snapshot")
    if snapshot is not None and (not SNAPSHOTS or not is_digest(snapshot)):
        return {"status": "invalid_request", "message": "snapshot must be 64 lowercase hexadecimal digits"}
    try:
        if op in ("open", "verify"):  # open already checks every part (CHECK-1), so verify adds nothing
            get_dataset(path, snapshot)
            return {"status": "ok"}
        if op == "range":
            common_args(req)
            b64arg(req, "prefix_base64"), b64arg(req, "start_base64"), b64arg(req, "end_base64")
            return {"status": "ok", "entries": do_range(get_dataset(path, snapshot), req)}
        if op == "list":
            common_args(req)
            for n in ("prefix_base64", "end_base64"):
                b64arg(req, n)
            dl = b64arg(req, "delimiter_base64", required=True)
            if len(dl) != 1:
                raise BadRequest("delimiter must be one byte")
            return {"status": "ok", "entries": do_list(get_dataset(path, snapshot), req)}
        if op == "validate":
            if req.get("level") not in LEVELS + ["digest"]:
                raise BadRequest("level")
            return {"status": "ok", "levels": do_validate(path, req["level"], snapshot)}
        return {"status": "invalid_request", "message": f"unknown op {op!r}"}
    except rules.RuleError as e:
        return {"status": "unsupported" if e.code.startswith("unsupported_") else "refused", "code": e.code,
                "message": str(e)}
    except BadRequest as e:
        return {"status": "invalid_request", "message": str(e)}
    except Refusal as r:
        return {"status": "refused", "code": r.code, "message": str(r)}
    except NotSupported as u:
        return {"status": "unsupported", "code": u.code, "message": str(u)}


def main(argv=None):
    global SUPPORTED, SNAPSHOTS
    ap = argparse.ArgumentParser(description="Full-scan semantic reference adapter (runner protocol on stdin/stdout).")
    ap.add_argument("--draft-revisions", default=",".join(str(d) for _f, d in SUPPORTED),
                    help="comma-separated format 0 draft revisions to support, for example 1 to act as a reader of "
                         "draft revision 1 only, which refuses every other revision (unsupported_version, VER-1)")
    ap.add_argument("--no-snapshots", action="store_true",
                    help="act as a reader that does not implement snapshots: read manifest.json, ignore CURRENT, and "
                         "do not claim the snapshots capability")
    args = ap.parse_args(argv)
    SUPPORTED = [(0, int(d)) for d in args.draft_revisions.split(",")]
    SNAPSHOTS = not args.no_snapshots
    for line in sys.stdin.buffer:
        try:
            req = parse_request(line)
        except ValueError:
            continue
        try:
            resp = handle(req)
        except Exception as e:  # noqa: BLE001
            resp = {"status": "error", "message": f"{type(e).__name__}: {e}"}
        resp = {"id": req.get("id"), **resp}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()

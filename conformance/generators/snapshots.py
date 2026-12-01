#!/usr/bin/env python3
"""Snapshot roots (spec section 2.1, proposal 0003) and their cases.

Every root is built from the part files of datasets/sliced-entries, copied unchanged, and from three manifests
written here: the first snapshot (manifest.json: data/a.parquet and data/c.parquet whole, draft revision 1), a
later snapshot B (data/b.parquet and data/c.parquet whole, draft revision 1), and a later snapshot C (the
sliced-entries manifest, draft revision 2: sliced entries of data/a.parquet around data/b.parquet). Expected rows
come from the source rows (generators/rows/sliced-entries.json) through oracle.py; expected refusals are written
here, one fault per invalid root. Standard library only, apart from the generators' own modules.
"""

from __future__ import annotations

import json
import shutil

from common import DATASETS, b64d, dumps, load_rows, manifest, part_entry, sha256

SOURCE = "sliced-entries"
SCRIPT = "generators/snapshots.py"
COMMAND = "python generators/regenerate.py"
# The decoys of the valid root: copies of data/a.parquet where B's parts would be if part paths were taken
# relative to manifests/ (SNAPSHOT-1, LAYOUT-2).
DECOYS = {"manifests/data/b.parquet": "data/a.parquet", "manifests/data/c.parquet": "data/a.parquet"}


def snapshot_name(digest):
    return f"manifests/{digest}.json"


def source_doc():
    return load_rows(SOURCE)


def manifest_of(doc, datas, parts):
    """A draft revision 1 manifest of whole parts (by index in doc)."""
    entries = []
    for i in parts:
        rows = doc["parts"][i]["rows"]
        entries.append(part_entry(doc["parts"][i]["path"], len(rows), datas[i], b64d(rows[0]["key_base64"]),
                                  b64d(rows[-1]["key_base64"])))
    return dumps(manifest(entries, doc["schema_id"], doc["key"])).encode("utf-8")


def snapshots():
    """The source document, the part bytes by path, and the three manifests' bytes with their entries."""
    doc = source_doc()
    src = DATASETS / SOURCE
    datas = [(src / p["path"]).read_bytes() for p in doc["parts"]]
    first = manifest_of(doc, datas, [0, 2])
    later = manifest_of(doc, datas, [1, 2])
    sliced = (src / "manifest.json").read_bytes()
    return doc, {p["path"]: d for p, d in zip(doc["parts"], datas)}, {
        "first": (first, [{"part": 0}, {"part": 2}]),
        "later": (later, [{"part": 1}, {"part": 2}]),
        "sliced": (sliced, doc["entries"]),
    }


ABSENT = sha256(b"no snapshot has these bytes")


def roots():
    """Each root: name, valid, description, CURRENT bytes or None, and extra files {path: bytes}."""
    _doc, _datas, m = snapshots()
    later, sliced = sha256(m["later"][0]), sha256(m["sliced"][0])
    first_digest = sha256(m["first"][0])
    cur = (later + "\n").encode("ascii")
    out = [
        ("snapshots", True,
         "A first snapshot (manifest.json: data/a.parquet and data/c.parquet, draft revision 1), later snapshots B "
         f"(data/b.parquet and data/c.parquet, draft revision 1) and C (sliced entries of data/a.parquet around "
         f"data/b.parquet, draft revision 2), and CURRENT naming B. Decoys at manifests/data/b.parquet and "
         f"manifests/data/c.parquet are copies of data/a.parquet. manifests/{ABSENT}.json holds B's bytes, which "
         "do not hash to its name; CURRENT does not name it.",
         cur, {snapshot_name(ABSENT): m["later"][0]}),
        ("snapshots-no-current", True,
         "The first snapshot and the later snapshots B and C of datasets/snapshots, without CURRENT: the current "
         "snapshot is manifest.json.", None, {}),
    ]
    invalid = [
        ("snapshot-current-uppercase", "CURRENT names B in uppercase hexadecimal digits.",
         (later.upper() + "\n").encode("ascii"), "invalid_current"),
        ("snapshot-current-no-line-feed", "CURRENT is B's 64 digits without the line feed.",
         later.encode("ascii"), "invalid_current"),
        ("snapshot-current-carriage-return", "CURRENT is B's digits, a carriage return and a line feed.",
         (later + "\r\n").encode("ascii"), "invalid_current"),
        ("snapshot-current-63-digits", "CURRENT holds 63 digits and a line feed.",
         (later[:63] + "\n").encode("ascii"), "invalid_current"),
        ("snapshot-current-65-digits", "CURRENT holds 65 digits and a line feed.",
         (later + "0\n").encode("ascii"), "invalid_current"),
        ("snapshot-current-empty", "CURRENT is empty.", b"", "invalid_current"),
        ("snapshot-current-trailing-byte", "CURRENT is B's digits and a line feed, then a second line feed.",
         (later + "\n\n").encode("ascii"), "invalid_current"),
        ("snapshot-current-missing", f"CURRENT names {ABSENT}, which no file under manifests/ has.",
         (ABSENT + "\n").encode("ascii"), "missing_manifest"),
        ("snapshot-digest-byte-changed", "CURRENT names B, whose file has one byte changed ('seekparquet' "
         "becomes 'Seekparquet'), so its bytes do not hash to its name.", cur, "manifest_mismatch"),
        ("snapshot-digest-line-feed-added", "CURRENT names B, whose file has a line feed added at its end.",
         cur, "manifest_mismatch"),
    ]
    for name, desc, current, code in invalid:
        extra = {}
        if name == "snapshot-digest-byte-changed":
            extra[snapshot_name(later)] = m["later"][0].replace(b'"seekparquet"', b'"Seekparquet"', 1)
        if name == "snapshot-digest-line-feed-added":
            extra[snapshot_name(later)] = m["later"][0] + b"\n"
        out.append((f"invalid/{name}", False, desc + " A valid manifest.json and B are present: a reader that "
                    "falls back to manifest.json fails the case.", current, extra, code))
    return out, {"later": later, "sliced": sliced, "first": first_digest}


def build():
    """Write every snapshot root; return their records for regenerate.py."""
    _doc, datas, m = snapshots()
    rs, _digests = roots()
    records = []
    for r in rs:
        name, valid, desc, current, extra = r[:5]
        out = DATASETS / name
        if out.exists():
            shutil.rmtree(out)
        files = {p: d for p, d in datas.items()}
        files["manifest.json"] = m["first"][0]
        for key in ("later", "sliced"):
            files[snapshot_name(sha256(m[key][0]))] = m[key][0]
        if name == "snapshots":
            for path, from_path in DECOYS.items():
                files[path] = datas[from_path]
        files.update(extra)
        if current is not None:
            files["CURRENT"] = current
        for path, data in files.items():
            p = out / path
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
        changes = [f"{path}: written by {SCRIPT}" for path in sorted(files) if path not in datas and path not in DECOYS]
        records.append({"name": name.split("/")[-1], "dir": f"datasets/{name}", "valid": valid, "description": desc,
                        "rows": None, "producer": SCRIPT, "provenance": "generated", "command": COMMAND,
                        "derived_from": f"datasets/{SOURCE}", "changes": changes,
                        "copies": DECOYS if name == "snapshots" else {}, "snapshot_fault": None if valid else r[5]})
    return records


def oracle_dataset(oracle, entries):
    doc = dict(source_doc())
    doc["entries"] = entries
    return oracle.Dataset(doc)


def groups(Group, oracle, run, rq_range, rq_list):
    """The reader cases (group snapshots) and the structural validation cases (group snapshots-validate)."""
    _doc, _datas, m = snapshots()
    rs, digests = roots()
    first, later, sliced = (oracle_dataset(oracle, m[k][1]) for k in ("first", "later", "sliced"))
    g = Group("snapshots", "reader", "Snapshots of a dataset (section 2.1): a reader that implements snapshots "
                                     "opens the snapshot CURRENT names, or the one a request names by digest, "
                                     "checks its bytes against its name, and never falls back to manifest.json. "
                                     "Every case requires the optional capability snapshots, except the one for "
                                     "readers without it.")
    req = ["snapshots"]
    g.fam("current", "a root read at its current snapshot: the one CURRENT names, or manifest.json without CURRENT")
    # The listing is under logs/, whose rows differ between the first snapshot and B: at the root both list
    # only logs/ and zz/, which would not tell them apart.
    for cid, request in (("range", rq_range()), ("list", rq_list(prefix=b"logs/"))):
        g.add(f"current/{cid}", ["SNAPSHOT-1", "SNAPSHOT-2", "SNAPSHOT-3", "LAYOUT-1", "LAYOUT-2"],
              "datasets/snapshots", run(later, request), request=request, requires=req,
              desc="CURRENT names B (data/b.parquet and data/c.parquet). Part paths are relative to the root: "
                   "decoys under manifests/data/ are copies of data/a.parquet, so a reader that resolves them "
                   "against manifests/ is refused (part_mismatch) or returns other rows.")
    g.add("no-current/range", ["SNAPSHOT-2", "SNAPSHOT-3", "LAYOUT-1"], "datasets/snapshots-no-current",
          run(first, rq_range()), request=rq_range(), requires=req,
          desc="Without CURRENT the current snapshot is manifest.json, though manifests/ holds later snapshots.")
    g.fam("by-digest", "a snapshot named by digest (SNAPSHOT-4), whatever CURRENT names")
    g.add("by-digest/no-current", ["SNAPSHOT-4"], "datasets/snapshots-no-current", run(later, rq_range()),
          request=rq_range(), requires=req, snapshot=digests["later"],
          desc="B by its digest, in the root without CURRENT, whose current snapshot is manifest.json: a reader "
               "that ignores the snapshot member returns the first snapshot's rows.")
    g.add("by-digest/sliced", ["SNAPSHOT-4", "SNAPSHOT-1", "PART-6"], "datasets/snapshots",
          run(sliced, rq_range()), request=rq_range(), requires=req, snapshot=digests["sliced"],
          desc="C by its digest: sliced entries of data/a.parquet, a part of the first snapshot, around "
               "data/b.parquet. CURRENT names B.")
    g.fam("without-snapshots", "a reader that does not implement snapshots reads manifest.json (LAYOUT-1)")
    g.add("without-snapshots/range", ["LAYOUT-1"], "datasets/snapshots", run(first, rq_range()),
          request=rq_range(), unless=req,
          desc="For an adapter that does not claim snapshots: CURRENT and manifests/ are other files under the "
               "root, which it ignores, and it reads the first snapshot.")
    g.fam("refused", "a fault of CURRENT or of a snapshot, refused on open, never a fallback to manifest.json")
    for r in rs:
        if r[1]:
            continue
        name, code = r[0], r[5]
        g.add(f"refused/{name.split('/')[-1]}", refusal_requirements(code), f"datasets/{name}",
              {"status": "refused", "code": code}, request={"op": "open"}, requires=req, detect="open",
              desc=r[2])
    for cid, digest, code, desc in (
            ("first-by-digest", digests["first"], "missing_manifest",
             "The first snapshot's digest: manifest.json has a digest but no file under manifests/."),
            ("absent-by-digest", sha256(b"no file of this name"), "missing_manifest",
             "A digest that names no snapshot."),
            ("mismatch-by-digest", ABSENT, "manifest_mismatch",
             "A digest whose file holds other bytes (B's); CURRENT names B, which is valid.")):
        g.add(f"refused/{cid}", ["SNAPSHOT-4"] + refusal_requirements(code)[1:], "datasets/snapshots",
              {"status": "refused", "code": code}, request={"op": "open"}, requires=req, detect="open",
              snapshot=digest, desc=desc)
    g.fam("invalid-digest", "a snapshot member that is not 64 lowercase hexadecimal digits is an invalid request")
    g.add("invalid-digest/uppercase", ["SNAPSHOT-4"], "datasets/snapshots", {"status": "invalid_request"},
          raw_request={"op": "open", "snapshot": digests["later"].upper()}, requires=req)

    v = Group("snapshots-validate", "validator-structural",
              "Structural validation of a snapshot root: a fault of CURRENT or of a snapshot fails the structural "
              "level with its refusal code, as opening does (section 2.1). The cases require the optional "
              "capability snapshots.")
    v.fam("refused", "each snapshot fault, at the structural level")
    for r in rs:
        if r[1]:
            continue
        name, code = r[0], r[5]
        v.add(name.split("/")[-1], ["VAL-1"] + refusal_requirements(code), f"datasets/{name}",
              {"status": "ok", "levels": {"structural": {"result": "failed", "code": code}}},
              request={"op": "validate", "level": "structural"}, requires=["validate:structural", "snapshots"],
              desc=r[2])
    return [g, v]


def refusal_requirements(code):
    return {"invalid_current": ["SNAPSHOT-3", "SNAPSHOT-2"],
            "missing_manifest": ["SNAPSHOT-3", "SNAPSHOT-1"],
            "manifest_mismatch": ["SNAPSHOT-3", "SNAPSHOT-1"]}[code]


def structure_lines(d):
    """STRUCTURE.txt lines for CURRENT and the snapshots under manifests/ of a root."""
    out = []
    current = d / "CURRENT"
    if current.exists():
        out.append(f"CURRENT: {current.read_bytes()!r}")
    for f in sorted((d / "manifests").glob("*.json")) if (d / "manifests").is_dir() else []:
        raw = f.read_bytes()
        match = "matches its name" if sha256(raw) == f.stem else "does not match its name"
        try:
            m = json.loads(raw)
            what = (f"draft_revision {m.get('draft_revision')}, parts "
                    + ", ".join(f"{p['path']}" + (f" rows {p['first_row']}+{p['rows']}" if "first_row" in p else "")
                                for p in m.get("parts", [])))
        except Exception as e:  # noqa: BLE001 - invalid on purpose
            what = f"not parseable ({type(e).__name__})"
        out.append(f"snapshot manifests/{f.name}: {len(raw)} bytes, SHA-256 {match}; {what}")
    return out

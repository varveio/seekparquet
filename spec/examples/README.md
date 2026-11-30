# Example manifests

These manifests illustrate the structure of `manifest.json`. They are not complete datasets: the part files
they name do not exist here. Complete datasets, valid and invalid, are in [`../../conformance/datasets/`](../../conformance/datasets/).

| File | Structurally | Why |
|---|---|---|
| `empty-manifest.json` | valid | an empty dataset (`parts: []`) |
| `repeated-keys-manifest.json` | valid | groups may repeat within each part; `key.unique` is false |
| `two-part-manifest.json` | valid | two parts, with producer metadata under `extensions` |
| `sliced-entries-manifest.json` | valid (draft revision 2) | one file in two sliced entries, rows 0 to 1 and row 4, around a file that replaces the rows under `logs/2026/03/` (PART-6, PART-7) |
| `invalid/unknown-member.json` | invalid (`invalid_manifest`, MAN-3) | `created_at` is not a defined member |
| `invalid/draft-without-revision.json` | invalid (`invalid_manifest`, MAN-7) | `format_version` 0 without `draft_revision` |
| `invalid/path-escape.json` | invalid (`invalid_manifest`, PART-1) | a `..` segment |
| `invalid/empty-part.json` | invalid (`invalid_manifest`, PART-2) | a part with `rows` 0 |

`repeated-keys-manifest.json` declares non-decreasing keys. Groups may span pages and row groups,
but the disjoint part bounds keep every group within one part. All manifests declare the exact key column.

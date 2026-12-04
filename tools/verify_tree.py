"""Verify a delivery tree against its FILES.sha256: every listed file must exist with the recorded digest and
nothing untracked may hide beside them. Symlinks, duplicate or unsafe manifest paths are rejected outright.

The manifest format is the R6.2.1 release format: one ``<64 lowercase hex>  <relative POSIX path>`` per line.
Non-ASCII names may be matched by digest within their own directory because openEuler ``unzip 6.00`` garbles
UTF-8 file names; an ASCII name is never substituted. Exit 0 when the tree verifies, 1 otherwise, 2 on usage.
"""
import argparse
import fnmatch
import json
from pathlib import Path, PurePosixPath
import re
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.acceptance_common import git_binding, sha256_file

MANIFEST_NAME = "FILES.sha256"
RECORD = re.compile(r"([0-9a-f]{64})  (.+)")


def _under_glob(relative: str, pattern: str) -> bool:
    """True when ``relative`` or one of its ancestor directories matches ``pattern``."""
    parts = PurePosixPath(relative).parts
    return any(fnmatch.fnmatchcase("/".join(parts[:index]), pattern) for index in range(1, len(parts) + 1))


def verify(root, manifest=None, manifest_sha256=None, exclude=()):
    root = Path(root).resolve()
    manifest = Path(manifest) if manifest else root / MANIFEST_NAME
    report = {"schema": "aios.verify_tree.v1", "root": str(root), "manifest": str(manifest),
              "manifest_sha256": None, "verified_files": 0, "filename_aliases": {}, "invalid_records": [],
              "mismatched": [], "missing": [], "untracked": [], "symlinks": [], "excluded": [],
              "partial_verification": False, "ok": False, "git": None}
    if not manifest.is_file():
        report["missing"].append(str(manifest))
        return report
    report["manifest_sha256"] = sha256_file(manifest)
    if manifest_sha256 and manifest_sha256.lower() != report["manifest_sha256"]:
        report["invalid_records"].append(f"manifest sha256 {report['manifest_sha256']} != pinned {manifest_sha256.lower()}")
        return report

    records, seen = [], set()
    for line in manifest.read_text(encoding="utf-8").splitlines():
        match = RECORD.fullmatch(line)
        if not match:
            report["invalid_records"].append(line[:200])
            continue
        digest, name = match.groups()
        path = PurePosixPath(name)
        unsafe = (not path.parts or path.is_absolute() or ".." in path.parts or "\\" in name or ":" in name
                  or name in seen or str(path) != name or name == MANIFEST_NAME)
        if unsafe:
            report["invalid_records"].append("unsafe or duplicate manifest path: " + name)
            continue
        seen.add(name)
        records.append((digest, name))
    if not records:
        report["invalid_records"].append("empty manifest rejected")

    actual = {}
    for candidate in sorted(root.rglob("*")):
        if candidate.is_symlink():
            report["symlinks"].append(candidate.relative_to(root).as_posix())
            continue
        if not candidate.is_file() or candidate == manifest:
            continue
        relative = candidate.relative_to(root).as_posix()
        if relative.split("/", 1)[0] == ".git":
            continue  # the checkout's metadata directory is never part of the delivery
        if any(_under_glob(relative, pattern) for pattern in exclude):
            report["excluded"].append(relative)
            continue
        actual[relative] = sha256_file(candidate)

    # Exact names first, so a renamed file cannot borrow another manifest entry.
    for digest, name in records:
        if name in actual:
            if actual[name] != digest:
                report["mismatched"].append(name)
            else:
                report["verified_files"] += 1
    used = {name for _, name in records if name in actual}
    for digest, name in records:
        if name in actual:
            continue
        if name.isascii():
            report["missing"].append(name)
            continue
        parent = PurePosixPath(name).parent
        matches = [other for other, other_digest in actual.items()
                   if other not in used and other_digest == digest and PurePosixPath(other).parent == parent]
        if len(matches) != 1:
            report["missing"].append(name)
            continue
        report["filename_aliases"][name] = matches[0]
        used.add(matches[0])
        report["verified_files"] += 1
    report["untracked"] = sorted(set(actual) - used)
    report["ok"] = not any(report[key] for key in
                           ("invalid_records", "mismatched", "missing", "untracked", "symlinks"))
    report["git"] = git_binding(root)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1],
                        help="delivery tree that contains FILES.sha256 (default: the project root)")
    parser.add_argument("--manifest", type=Path, help="manifest path (default: <root>/FILES.sha256)")
    parser.add_argument("--manifest-sha256", help="pin the expected manifest digest (published out of band)")
    parser.add_argument("--exclude", action="append", default=[], metavar="GLOB",
                        help="tolerate untracked files under this glob (e.g. rust/target); repeatable")
    args = parser.parse_args()
    report = verify(args.root, args.manifest, args.manifest_sha256, tuple(args.exclude))
    print(json.dumps(report, ensure_ascii=True, indent=2))
    if not report["ok"]:
        problems = {key: report[key] for key in ("invalid_records", "mismatched", "missing", "untracked", "symlinks") if report[key]}
        print(f"VERIFY_FAILED {json.dumps(problems, ensure_ascii=True)[:2000]}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

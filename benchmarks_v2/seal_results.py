"""Check and seal a complete, auditable Baseline v0 sample collection."""

from collections import Counter
from pathlib import Path
import argparse
import hashlib
import json


REQUIRED = ("B1", "B2", "B3", "B4", "B5A", "B6")


def _verify_collection(folder, summary):
    provenance = summary["provenance"]
    planned = provenance["planned_groups"]
    warmup = provenance["warmup_abba"]
    measured = provenance["repeats_abba"]
    if warmup < 2 or measured < 10:
        raise ValueError("Collection lacks the required warm-up and measured ABBA blocks")
    if any(summary["tracks"][track]["status"] != "measured" for track in REQUIRED):
        raise ValueError("Collection includes missing or incomplete tracks")
    rounds = Counter()
    with (folder / "runs.jsonl").open(encoding="utf-8") as source:
        for line in source:
            record = json.loads(line)
            if record["status"] != "measured":
                raise ValueError(f"Collection contains an unmeasured sample: {record['run_id']}")
            rounds[(record["track"], record["warmup"])] += 1
    for track in REQUIRED:
        if rounds[(track, False)] != planned[track] * measured * 4 or rounds[(track, True)] != planned[track] * warmup * 4:
            raise ValueError(f"Collection size differs from the scheduled blocks for {track}")


def _digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    folder = args.run_directory.resolve(strict=True)
    summary = json.loads((folder / "summary.json").read_text())
    try:
        _verify_collection(folder, summary)
    except ValueError as error:
        parser.exit(2, f"Cannot seal {folder.name}: {error}\n")
    paths = sorted(folder.rglob("*"))
    if any(path.is_symlink() for path in paths):
        raise ValueError("Run collection contains a symlink")
    manifest = folder / "EVIDENCE.sha256"
    with manifest.open("x", encoding="utf-8") as output:
        for path in paths:
            if path.is_file():
                output.write(f"{_digest(path)}  {path.relative_to(folder).as_posix()}\n")
    for path in [manifest, *reversed(paths), folder]:
        path.chmod(path.stat().st_mode & ~0o222)
    print(f"Sealed sample collection: {manifest}")


if __name__ == "__main__":
    main()

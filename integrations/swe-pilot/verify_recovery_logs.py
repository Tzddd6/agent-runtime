"""Verify each recovered report covers the original SymPy test inventory."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re

from replay_recovery import EMPTY_ORIGINAL_SELECTOR, GROUPS, REFERENCE, group_result, require
from measure_overhead import sha


TEST_LIST = re.compile(r"^(sympy/[^\s\[]+\.py)\[(\d+)\]", re.M)


def inventory(text):
    rows = TEST_LIST.findall(text)
    counts = {name: int(count) for name, count in rows}
    require(len(counts) == len(rows), "A test file was listed more than once in a single invocation")
    return counts


def verify(log_paths, bundle):
    original = None
    for path in log_paths:
        text = path.read_text()
        require(group_result(text) == REFERENCE, f"Unexpected previous regression counts: {path}")
        files = inventory(text)
        require(original is None or files == original, f"Previous regression inventory disagrees: {path}")
        original = files
    require(original and EMPTY_ORIGINAL_SELECTOR not in original, "Unexpected original inventory")
    expected = {group: {filename: count for filename, count in original.items() if group in filename} for group in GROUPS}
    require(all(expected.values()) and sum(map(len, expected.values())) == len(original),
            "Active groups are not a disjoint partition of the original")

    reports = sorted(bundle.glob("*/report.json"))
    require(reports, f"No complete reports found: {bundle}")
    group_results = {}
    for path in reports:
        report = json.loads(path.read_text())
        require([row["name"] for row in report["groups"]] == list(GROUPS), f"Report group order differs: {path}")
        aggregate = Counter()
        for row in report["groups"]:
            name, stage, number = row["name"], row["attempt"], row["group_no"]
            logfile = path.parent / f"attempt-{stage}-group-{number}.log"
            data = logfile.read_bytes()
            require(sha(data) == row["log_sha256"], f"Corrupted report log: {logfile}")
            text = data.decode()
            require(inventory(text) == expected[name], f"Missing or extra tests against original: {logfile}")
            result = group_result(text)
            require(result == json.loads(row["result"]) and (name not in group_results or result == group_results[name]),
                    f"Group outcome inconsistent: {logfile}")
            group_results[name] = result
            aggregate.update(result)
        require(aggregate == REFERENCE == report["result"], f"Incorrect report aggregate: {path}")
    return {"reports_verified": len(reports), "original_logs_verified": len(log_paths),
            "exact_file_count": len(original), "aggregate": REFERENCE,
            "groups": {group: {"file_count": len(expected[group]), "listed_tests": sum(expected[group].values()),
                               "result": group_results[group]} for group in GROUPS}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("baseline_logs", type=Path, nargs="+")
    args = parser.parse_args()
    print(json.dumps(verify(args.baseline_logs, args.bundle), indent=2))


if __name__ == "__main__":
    main()

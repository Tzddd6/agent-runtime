"""Partition the recorded SymPy regression inventory at test-file boundaries."""

import re
from typing import NamedTuple

from replay_recovery import GROUPS


class RegressionSegment(NamedTuple):
    paths: tuple[str, ...]
    estimate_ms: int


FINE_BUCKETS = (1, 3, 5, 4, 1)
COARSE_ESTIMATES_MS = (1900, 5000, 26000, 27000, 900)
STARTUP_ESTIMATE_MS = 300
SEPARATE_FILES = {
    "sympy/combinatorics/tests/test_perm_groups.py",
    "sympy/combinatorics/tests/test_tensor_can.py",
}
TEST_FILE = re.compile(r"sympy/(?:[a-zA-Z0-9_]+/)*test_[a-zA-Z0-9_]+\.py")


def _partition(paths, count, weights):
    singles = sorted(set(paths) & SEPARATE_FILES)
    rest = sorted(set(paths) - SEPARATE_FILES, key=lambda path: (-weights[path], path))
    bins = [[path] for path in singles] + [[] for _ in range(min(len(rest), count - len(singles)))]
    weights_per_bin = [weights[path] for path in singles] + [0] * (len(bins) - len(singles))
    if rest and len(bins) == len(singles):
        raise ValueError("Segment count leaves no bin for the non-isolated files")
    for path in rest:
        index = min(range(len(singles), len(bins)), key=weights_per_bin.__getitem__)
        bins[index].append(path)
        weights_per_bin[index] += weights[path]
    return tuple(
        RegressionSegment(tuple(sorted(paths)), STARTUP_ESTIMATE_MS + weights_per_bin[index])
        for index, paths in enumerate(bins)
    )


def build_segments(reference_inventory):
    """Produce fourteen deterministic groups using test counts as packing weights.

    These hints apportion each earlier coarse segment's elapsed time. A slow test
    can outweigh many small ones; use measured segment timings for scheduling.
    """
    grouped_paths = [[] for _ in GROUPS]
    for path, test_count in reference_inventory.items():
        if not TEST_FILE.fullmatch(path) or type(test_count) is not int or test_count <= 0:
            raise ValueError(f"Invalid test inventory entry: {path!r} ({test_count!r})")
        matches = [index for index, group in enumerate(GROUPS) if path == group or path.startswith(group + "/")]
        if len(matches) != 1:
            raise ValueError(f"Not in the original effective regression inventory: {path}")
        grouped_paths[matches[0]].append(path)

    if any(len(paths) < count for paths, count in zip(grouped_paths, FINE_BUCKETS)):
        raise ValueError("Incomplete reference inventory for the fine regression layout")
    if not SEPARATE_FILES <= reference_inventory.keys():
        raise ValueError("Missing isolated combinatorics files from the reference inventory")

    segments = []
    for paths, count, estimate_ms in zip(grouped_paths, FINE_BUCKETS, COARSE_ESTIMATES_MS):
        total = sum(reference_inventory[path] for path in paths)
        weights = {path: max(1, (estimate_ms - STARTUP_ESTIMATE_MS) * reference_inventory[path] // total)
                   for path in paths}
        segments.extend(_partition(paths, count, weights))
    return tuple(segments)


def segment_command(segment):
    if not segment.paths or any(not TEST_FILE.fullmatch(path) for path in segment.paths):
        raise ValueError("Segment contains an invalid test file selection")
    return (
        "cd /testbed && python - <<'PY'\nimport sympy\n"
        f"raise SystemExit(not sympy.test(*{segment.paths!r}, subprocess=False, colors=False))\nPY"
    )

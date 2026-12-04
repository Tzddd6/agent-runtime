"""Freeze a seven-segment SymPy layout from the coarse and fine pilot traces."""

from segment_inventory import RegressionSegment, build_segments, segment_command


BALANCED_GROUPS = (
    (0,),
    (1,),
    (2, 3),
    (4,),
    (5, 6, 7, 8),
    (9, 10, 11, 12),
    (13,),
)
ESTIMATES_MS = (1979, 2400, 4886, 3111, 24448, 28386, 925)
ARRIVAL_SEGMENT = {"early": 0, "busy": 1, "long-segment": 3}


def build_balanced_segments(reference_inventory):
    """Return fixed file groups and service estimates in milliseconds.

    One-to-one groups use their fine pilot median observed service durations.
    The merged core uses the coarse median. Untimed combinations use summed
    constituent medians until an independent calibration measures them.
    """
    finer = build_segments(reference_inventory)
    groups = tuple(RegressionSegment(tuple(sorted(path for index in indices for path in finer[index].paths)), estimate)
                   for indices, estimate in zip(BALANCED_GROUPS, ESTIMATES_MS, strict=True))
    paths = [path for group in groups for path in group.paths]
    if len(paths) != len(reference_inventory) or set(paths) != reference_inventory.keys():
        raise ValueError("Balanced layout did not partition the unchanged test inventory")
    return groups


def balanced_plan(reference_inventory):
    """Return commands and estimates in the coordinator's registration format."""
    segments = build_balanced_segments(reference_inventory)
    return tuple((segment_command(segment), segment.estimate_ms) for segment in segments)

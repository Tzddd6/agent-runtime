"""Check both directions of Rust/Python engineering ZIP compatibility."""
import hashlib
import json
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aios.backend import native_extension
from aios.tool import engineering


def verify_project(project):
    fixture = engineering.manifest(project)
    multi_file = fixture["multi_file"]
    source = fixture["reference_fix_files"] if multi_file else fixture["reference_fix"]
    checked = engineering.run_check(source, project=project)
    if not checked["success"]:
        raise RuntimeError(f"Canonical fixture failed for {project}")
    expected = checked["source_sha256"]

    with patch.object(engineering, "native_extension", None):
        python_zip, python_meta = engineering.build_delivery_zip_bytes(checked, "phase5-compat")
    rust_zip, rust_meta = engineering.build_delivery_zip_bytes(checked, "phase5-compat")
    from_python = json.loads(native_extension.verify_delivery_zip_bytes(python_zip, expected, multi_file))
    from_rust = engineering.verify_delivery_zip_bytes_python(rust_zip, expected, multi_file)

    for blob, meta, verification in [
        (python_zip, python_meta, from_python),
        (rust_zip, rust_meta, from_rust),
    ]:
        if not (
            verification["verified"]
            and verification["source_tree_sha256"] == expected
            and hashlib.sha256(blob).hexdigest() == meta["zip_sha256"]
        ):
            raise RuntimeError(f"Archive verification disagreed for {project}")
    if from_python["files"] != from_rust["files"]:
        raise RuntimeError(f"Decoded source differs for {project}")

    decoded = from_rust["files"] if multi_file else next(iter(from_rust["files"].values()))
    if not engineering.run_check(decoded, project=project)["success"]:
        raise RuntimeError(f"Source from Rust ZIP failed independent evaluation for {project}")
    return {
        "project": project,
        "source_sha256": expected,
        "python_zip_sha256": python_meta["zip_sha256"],
        "rust_zip_sha256": rust_meta["zip_sha256"],
        "python_reads_rust": True,
        "rust_reads_python": True,
        "independent_evaluator_passed": True,
    }


def main():
    if native_extension is None or not hasattr(native_extension, "build_delivery_zip_bytes"):
        raise SystemExit("Build the Phase 5 extension and set AIOS_BACKEND=rust")
    fixture = engineering.manifest("order_service")
    payload = {"items": [fixture], "heldout": "SYNTHETIC"}
    rust_filtered = json.loads(native_extension.sanitize_context_for_model(json.dumps(payload)))
    if rust_filtered != engineering.sanitize_context_for_model(payload):
        raise RuntimeError("Native privacy filtering disagrees with Python")
    results = {
        "projects": [verify_project(project) for project in ("pricing", "order_service")],
        "privacy_filter_matches_python": True,
    }
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

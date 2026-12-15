"""Shared v2 telemetry, cgroup envelope inspection, and raw artifact hashing."""

import hashlib
import os
from pathlib import Path
import platform
import time


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def read_cgroup_envelope() -> dict:
    """Read active cgroup v2 path, cpu.max, and memory.max for the current process."""
    info = {
        "cgroup_rel_path": None,
        "cpu_max": None,
        "cpu_quota_pct": None,
        "memory_max_bytes": None,
        "enforced_2vcpu_1gib": False,
    }
    try:
        lines = Path("/proc/self/cgroup").read_text(encoding="utf-8").splitlines()
        rel = None
        for line in reversed(lines):
            parts = line.strip().split(":", 2)
            if len(parts) == 3 and parts[2]:
                rel = parts[2]
                break
        if rel:
            info["cgroup_rel_path"] = rel
            cg_dir = Path("/sys/fs/cgroup") / rel.lstrip("/")
            # If process was moved into a sub-cgroup (e.g. prepare_delegation's coordinator/),
            # walk up to the enclosing systemd *.service unit to inspect the effective limits.
            inspect_dirs = [cg_dir]
            cur = cg_dir
            while cur != Path("/sys/fs/cgroup") and cur.parent != cur:
                if cur.name.endswith(".service"):
                    if cur != cg_dir:
                        inspect_dirs.append(cur)
                    break
                cur = cur.parent
            for d in inspect_dirs:
                cpu_file = d / "cpu.max"
                mem_file = d / "memory.max"
                if cpu_file.is_file():
                    cpu_raw = cpu_file.read_text(encoding="utf-8").strip()
                    if info["cpu_max"] is None or (cpu_raw != "max 100000" and not cpu_raw.startswith("max ")):
                        info["cpu_max"] = cpu_raw
                if mem_file.is_file():
                    mem_raw = mem_file.read_text(encoding="utf-8").strip()
                    if mem_raw.isdigit() and (info["memory_max_bytes"] is None or int(mem_raw) < info["memory_max_bytes"]):
                        info["memory_max_bytes"] = int(mem_raw)
            if info["cpu_max"]:
                fields = info["cpu_max"].split()
                if len(fields) == 2 and fields[0].isdigit() and fields[1].isdigit() and int(fields[1]) > 0:
                    info["cpu_quota_pct"] = round(int(fields[0]) * 100.0 / int(fields[1]), 2)
            info["enforced_2vcpu_1gib"] = (
                info["cpu_max"] == "200000 100000" and info["memory_max_bytes"] == 1073741824
            )
    except OSError:
        pass
    return info


def collect_env_meta(suite: str, extra: dict | None = None) -> dict:
    uname = os.uname()
    mem_total_bytes = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                kb = int(line.split()[1])
                mem_total_bytes = kb * 1024
                break
    except OSError:
        pass
    meta = {
        "suite": suite,
        "ts": round(time.time(), 3),
        "hostname": uname.nodename,
        "sysname": uname.sysname,
        "release": uname.release,
        "machine": uname.machine,
        "cpu_count": os.cpu_count(),
        "mem_total_bytes": mem_total_bytes,
        "python": platform.python_version(),
        "cgroup": read_cgroup_envelope(),
    }
    if extra:
        meta.update(extra)
    return meta


def write_raw_sha256sums(base_dir: Path, rel_paths: list[str] | None = None, out_name: str = "RAW_SHA256SUMS") -> Path:
    """Write deterministic SHA-256 checksums for all raw artifacts under base_dir."""
    if rel_paths is None:
        targets = sorted(
            p.relative_to(base_dir).as_posix()
            for p in base_dir.rglob("*")
            if p.is_file() and p.name != out_name and not p.name.endswith(".tmp")
        )
    else:
        targets = sorted(set(rel_paths))
    lines = []
    for rel in targets:
        target = base_dir / rel
        if target.is_file():
            lines.append(f"{sha256_file(target)}  {rel}")
    out_path = base_dir / out_name
    out_path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return out_path

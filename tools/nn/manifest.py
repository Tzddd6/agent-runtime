"""Rebuild the complete integrity manifest from the Git index, including vendor."""
from hashlib import sha256
from pathlib import Path
import os
import subprocess

root = Path(__file__).resolve().parents[2]
os.chdir(root)
entries = subprocess.check_output(["git", "ls-files", "-z", "--stage"]).split(b"\0")
records = []
for entry in filter(None, entries):
    meta, name = entry.split(b"\t", 1)
    mode, oid, stage = meta.split()
    if name == b"FILES.sha256":
        continue
    path = Path(os.fsdecode(name))
    if mode not in (b"100644", b"100755") or stage != b"0" or path.is_symlink() or not path.is_file():
        raise SystemExit(f"unsafe or unresolved index entry {path}")
    if b"\n" in name or b"\r" in name:
        raise SystemExit("multiline filename")
    records.append(f"{sha256(path.read_bytes()).hexdigest()}  {path.as_posix()}\n")
subprocess.run(["git", "diff", "--exit-code", "--quiet", "--", ".", ":(exclude)FILES.sha256"], check=True)
manifest = root / "FILES.sha256"
manifest.write_bytes("".join(records).encode("utf-8"))
print(len(records), sha256(manifest.read_bytes()).hexdigest())

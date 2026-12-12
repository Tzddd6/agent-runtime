"""Linux observation of delivery filenames across process lifetimes."""
from collections import Counter
import ctypes
import hashlib
import os
from pathlib import Path
import struct

# inotify.h. A no-clobber persist uses either renameat2 or link+unlink.
EVENTS = {0x0002: "modify", 0x0040: "moved_from", 0x0080: "moved_to",
          0x0100: "create", 0x0200: "delete"}
PUBLISHED = {"create", "moved_to"}
LOST = 0x0400 | 0x0800 | 0x2000 | 0x4000 | 0x8000  # self removed/moved, unmount, overflow, ignored
HEADER = struct.Struct("=iIII")
SUFFIX = "_delivery.zip"


def _call(function, *args):
    result = function(*args)
    if result < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return result


class PublicationWatch:
    """Install before submission, snapshot again after all writers have stopped."""
    def __init__(self, directory):
        self.directory = Path(directory)
        self.events = []
        self.loss = []

    def __enter__(self):
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = _call(libc.inotify_init1, os.O_CLOEXEC | os.O_NONBLOCK)
        try:
            _call(libc.inotify_add_watch, self.fd, os.fsencode(self.directory),
                  sum(EVENTS) | 0x0400 | 0x0800 | 0x01000000 | 0x02000000)  # onlydir, nofollow
            if any(self.directory.glob("*" + SUFFIX)):
                raise ValueError("delivery directory is not fresh")
        except BaseException:
            os.close(self.fd)
            raise
        return self

    def __exit__(self, *_):
        os.close(self.fd)

    def drain(self):
        while True:
            try:
                raw = os.read(self.fd, 65536)
            except BlockingIOError:
                return
            pos = 0
            while pos < len(raw):
                _, mask, cookie, length = HEADER.unpack_from(raw, pos)
                pos += HEADER.size
                name = os.fsdecode(raw[pos:pos+length].split(b"\0", 1)[0])
                pos += length
                if mask & LOST:
                    self.loss.append(mask)
                if name.endswith(SUFFIX):
                    for bit, event in EVENTS.items():
                        if mask & bit:
                            self.events.append({"job_id": name[:-len(SUFFIX)], "op": event,
                                                "cookie": cookie})

    def snapshot(self):
        files = {}
        for path in self.directory.glob("*" + SUFFIX):
            if path.is_symlink() or not path.is_file():
                raise ValueError("unsafe delivery entry")
            stat = path.stat()
            with path.open("rb") as handle:
                digest = hashlib.file_digest(handle, "sha256").hexdigest()
            files[path.name[:-len(SUFFIX)]] = {
                "device": stat.st_dev, "inode": stat.st_ino, "mtime_ns": stat.st_mtime_ns,
                "sha256": digest,
            }
        self.drain()
        return {"schema": "nn.publication.v1", "events": self.events.copy(),
                "watch_loss": self.loss.copy(), "files": files}


def publication_counts(receipt):
    if receipt["schema"] != "nn.publication.v1":
        raise ValueError("unexpected publication schema")
    counts = Counter()
    mutations = []
    for event in receipt["events"]:
        if event["op"] in PUBLISHED:
            counts[event["job_id"]] += 1
        else:
            mutations.append(event)
    return counts, mutations

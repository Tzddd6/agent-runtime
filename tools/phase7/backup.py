"""Create and verify offline Phase 7 recovery points in sibling staging directories."""

import argparse
from contextlib import ExitStack, closing, contextmanager
import ctypes
import errno
import gzip
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
from zipfile import BadZipFile, ZipFile


MANIFEST = "MANIFEST.json"
MAX_CONTEXT_BYTES = 16 * 1024 * 1024
DB_NAMES = {"aios_runtime.sqlite3", "context-index.sqlite3", "history.sqlite3"}
SQLITE_SIDECARS = ("-wal", "-shm", "-journal")
SHA256 = re.compile(r"[a-f0-9]{64}")
IDENTITY = re.compile(r"[A-Za-z0-9_-]{4,96}")
R6_WORKFLOW_STATES = {"waiting", "running", "succeeded", "failed", "isolated_skipped", "unschedulable"}


class BackupError(ValueError):
    def __init__(self, path, kind, reason):
        self.issue = {"path": str(path), "kind": kind, "reason": reason}
        super().__init__(f"{path}: {reason}")


def _json_bytes(value):
    return (json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode("utf-8")


def _json_load(raw):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON key: {key}")
            result[key] = value
        return result

    def reject_constant(value):
        raise ValueError(f"Non-finite JSON token: {value}")

    return json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_constant)


def _sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _file_info(path):
    return {"size": path.stat().st_size, "sha256": _sha(path)}


def _fsync_file(path):
    with path.open("r+b") as stream:
        os.fsync(stream.fileno())


def _fsync_directory(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _type(path):
    info = path.lstat()
    if (stat.S_ISLNK(info.st_mode)
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise BackupError(path.name, "path_type", "Links and reparse points are not accepted")
    if stat.S_ISDIR(info.st_mode):
        return "directory"
    if stat.S_ISREG(info.st_mode):
        return "file"
    raise BackupError(path.name, "path_type", "Expected a regular file or directory")


def _root(path):
    path = Path(path)
    if _type(path) != "directory":
        raise BackupError(path.name, "path_type", "Expected a directory")
    return path.resolve()


def _present(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _target(path, source):
    path = Path(path)
    if path.name in ("", ".", ".."):
        raise BackupError(path.name, "invalid_target", "An explicit fresh directory is required")
    path = _root(path.parent) / path.name
    if path.is_relative_to(source) or source.is_relative_to(path):
        raise BackupError(path.name, "overlapping_target", "Source and target directories must be separate")
    if _present(path):
        raise BackupError(path.name, "target_exists", "Existing target will not be overwritten")
    return path


def _publish(staging, target):
    # Keep the target absent up to the atomic no-replace rename. A crash before
    # the rename can only leave a sibling staging directory.
    if _present(target):
        raise BackupError(target.name, "target_exists", "Existing target will not be overwritten")
    if os.name == "nt":
        try:
            os.rename(staging, target)
        except FileExistsError as exc:
            raise BackupError(target.name, "target_exists", "Existing target will not be overwritten") from exc
    else:
        libc = ctypes.CDLL(None, use_errno=True)
        if sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
            rename = libc.renameat2
            rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
            result = rename(-100, os.fsencode(staging), -100, os.fsencode(target), 1)
        elif sys.platform == "darwin" and hasattr(libc, "renamex_np"):
            rename = libc.renamex_np
            rename.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
            result = rename(os.fsencode(staging), os.fsencode(target), 4)
        else:
            raise BackupError(target.name, "publication_unavailable", "Atomic no-replace rename is unavailable")
        if result != 0:
            error = ctypes.get_errno()
            if error == errno.EEXIST:
                raise BackupError(target.name, "target_exists", "Existing target will not be overwritten")
            raise OSError(error, os.strerror(error))
    _fsync_directory(target.parent)


@contextmanager
def _staging(target):
    stage = Path(tempfile.mkdtemp(prefix=f".{target.name}.phase7-stage-", dir=target.parent))
    created = stage.lstat()
    try:
        yield stage
    finally:
        if _present(stage):
            candidate = stage.resolve()
            current = stage.lstat()
            if _type(stage) != "directory" or candidate.parent != target.parent or not os.path.samestat(current, created):
                raise BackupError(stage.name, "staging_replaced", "Staging directory identity changed")
            shutil.rmtree(candidate)


def _inventory(root):
    def onerror(error):
        raise error

    files = {}
    directories = []
    seen_names = set()
    for directory, children, names in os.walk(root, followlinks=False, onerror=onerror):
        parent = Path(directory)
        for name in sorted(children + names):
            path = parent / name
            relative = path.relative_to(root).as_posix()
            if any(char in name for char in "/\\:") or name.endswith((" ", ".")):
                raise BackupError(relative, "path_type", "A portable relative path is required")
            if relative.casefold() in seen_names:
                raise BackupError(relative, "path_collision", "Case-insensitive path collision")
            seen_names.add(relative.casefold())
            if _type(path) == "directory":
                directories.append(relative)
            else:
                files[relative] = path
    return sorted(directories), dict(sorted(files.items()))


def _db_paths(files):
    return {name for name in files if PurePosixPath(name).name in DB_NAMES
            and (not name.startswith("storage/") or name == "storage/.lsfs_versions/history.sqlite3")}


def _sidecars(files, databases):
    return {name + suffix for name in databases for suffix in SQLITE_SIDECARS
            if name + suffix in files}


def _input_stamp(files, databases):
    excluded = databases | _sidecars(files, databases)
    return {name: _file_info(path) for name, path in files.items() if name not in excluded}


def _check_sqlite(connection, relative):
    if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise BackupError(relative, "sqlite_integrity", "SQLite integrity_check failed")
    if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise BackupError(relative, "sqlite_reference", "SQLite foreign_key_check failed")


@contextmanager
def _readonly(path, *, immutable=False):
    uri = path.as_uri() + ("?mode=ro&immutable=1" if immutable else "?mode=ro")
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as connection:
        yield connection


@contextmanager
def _hold_sqlite_writers(files, databases):
    with ExitStack() as stack:
        for name in sorted(databases):
            db = stack.enter_context(closing(sqlite3.connect(files[name], timeout=0.25)))
            original_wal = files.get(name + "-wal")
            if (original_wal is not None and original_wal.stat().st_size
                    and hasattr(db, "setconfig") and hasattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE")):
                db.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.Error as exc:
                base_code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
                if base_code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise BackupError(name, "writer_not_frozen", "Could not acquire SQLite write reservation") from exc
                raise BackupError(name, "invalid_database", "Could not freeze the SQLite database") from exc
            stack.callback(db.rollback)
        yield


def _db_identity(connection, relative):
    _check_sqlite(connection, relative)
    schema = connection.execute(
        "SELECT type,name,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY type,name"
    ).fetchall()
    digest = hashlib.sha256(_json_bytes(schema))
    tables = {}
    for kind, name, _ in schema:
        if kind != "table":
            continue
        identifier = '"' + name.replace('"', '""') + '"'
        count = 0
        with closing(connection.execute(f"SELECT * FROM {identifier}")) as query:
            order = ", ".join(str(index) for index in range(1, len(query.description) + 1))
        for row in connection.execute(f"SELECT * FROM {identifier} ORDER BY {order}"):
            digest.update(_json_bytes([{"bytes": x.hex()} if isinstance(x, bytes) else x for x in row]))
            count += 1
        tables[name] = count
    return {"logical_sha256": digest.hexdigest(), "tables": tables,
            "user_version": connection.execute("PRAGMA user_version").fetchone()[0]}


def _sql_snapshot(source, target, relative):
    try:
        with _readonly(source) as original, closing(sqlite3.connect(target)) as destination:
            original.execute("BEGIN")
            original_identity = _db_identity(original, relative)
            original.backup(destination)
            mode = destination.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            if mode.lower() != "delete":
                raise BackupError(relative, "sqlite_backup", "Could not produce a standalone SQLite snapshot")
            if _db_identity(destination, relative) != original_identity:
                raise BackupError(relative, "sqlite_backup", "Online Backup did not preserve the logical database")
        _fsync_file(target)
        return original_identity
    except sqlite3.Error as exc:
        raise BackupError(relative, "sqlite_backup", "SQLite Online Backup failed") from exc


def _copy(source, destination):
    with source.open("rb") as src, destination.open("xb") as out:
        shutil.copyfileobj(src, out)
        out.flush()
        os.fsync(out.fileno())


def _sync_tree(root):
    directories, _ = _inventory(root)
    for relative in sorted(directories, key=lambda name: name.count("/"), reverse=True):
        _fsync_directory(root / relative)
    _fsync_directory(root)


def _create_directories(root, directories):
    for name in directories:
        (root / name).mkdir(parents=True, exist_ok=True)


def _check_digest(info, digest, size, relative, kind):
    if info != {"sha256": digest, "size": size}:
        raise BackupError(relative, kind, "Record and content hashes or lengths disagree")


def _check_runtime_db(root, files, connection, relative, tables):
    if "attachments" in tables:
        for key, digest, size in connection.execute("SELECT id,sha256,size FROM attachments"):
            name = f"jobs/attachments/{key}.bin"
            if not isinstance(key, str) or not IDENTITY.fullmatch(key) or name not in files:
                raise BackupError(relative, "attachment_reference", "A committed attachment body is missing")
            _check_digest(_file_info(root / name), digest, size, name, "attachment_integrity")
    if "attachment_text" in tables:
        sql = ("SELECT t.id,t.text,t.sha256,a.id FROM attachment_text t "
               "LEFT JOIN attachments a ON a.id=t.id")
        for key, body, digest, parent in connection.execute(sql):
            if parent is None or not isinstance(body, str) or hashlib.sha256(body.encode()).hexdigest() != digest:
                raise BackupError(relative, "attachment_text_reference", f"Invalid extracted text for {key}")
    if "knowledge_docs" in tables:
        for key, title, body, digest, size, revision in connection.execute(
                "SELECT id,title,body,sha256,size,revision FROM knowledge_docs"):
            if (hashlib.sha256((title + "\0" + body).encode()).hexdigest() != digest
                    or len(body.encode()) != size or type(revision) is not int or revision < 1):
                raise BackupError(relative, "knowledge_integrity", f"Invalid knowledge revision for {key}")
    if "knowledge_chunks" in tables:
        sql = ("SELECT c.id FROM knowledge_chunks c LEFT JOIN knowledge_docs d ON d.id=c.document "
               "LEFT JOIN knowledge_fts f ON f.rowid=c.id "
               "WHERE d.id IS NULL OR f.rowid IS NULL OR c.line_start<1 OR c.line_end<c.line_start")
        orphan = connection.execute(
            "SELECT rowid FROM knowledge_fts WHERE rowid NOT IN (SELECT id FROM knowledge_chunks)"
        ).fetchone()
        if connection.execute(sql).fetchone() is not None or orphan is not None:
            raise BackupError(relative, "knowledge_reference", "Knowledge documents, chunks and FTS rows disagree")


def _check_context_db(files, connection, relative, tables):
    if "objects" not in tables:
        return
    for key, metadata, acl in connection.execute("SELECT id,metadata,acl FROM objects"):
        meta = _json_load(metadata)
        access = _json_load(acl)
        if (not isinstance(meta, dict) or not isinstance(access, list)
                or any(not isinstance(member, str) for member in access)
                or not isinstance(key, str) or not re.fullmatch(r"ctx_[a-f0-9]{16,64}", key)
                or not isinstance(meta.get("sha256"), str) or not SHA256.fullmatch(meta["sha256"])
                or type(meta.get("compressed")) is not bool):
            raise BackupError(relative, "context_reference", "Malformed context metadata or ACL")
        holders = meta.get("holders") or ([meta["owner_agent"]] if meta.get("owner_agent") else [])
        if not isinstance(holders, list) or any(not isinstance(member, str) for member in holders):
            raise BackupError(relative, "context_reference", "Malformed context holder list")
        suffix = ".json.gz" if meta["compressed"] else ".json"
        associated = (PurePosixPath(relative).parent / (key + suffix)).as_posix()
        if associated not in files:
            raise BackupError(relative, "context_reference", f"Missing context body {key}")
        path = files[associated]
        opener = gzip.open if meta["compressed"] else open
        with opener(path, "rb") as stream:
            raw = stream.read(MAX_CONTEXT_BYTES + 1)
        if (len(raw) > MAX_CONTEXT_BYTES or len(raw) != meta.get("raw_bytes")
                or path.stat().st_size != meta.get("stored_bytes")
                or hashlib.sha256(raw).hexdigest() != meta["sha256"]
                or not meta["sha256"].startswith(key.removeprefix("ctx_"))):
            raise BackupError(associated, "context_integrity", "Context content and index disagree")
        _json_load(raw)


def _check_zip(files, record, path):
    artifact = record.get("engineering") or {}
    artifact = artifact.get("artifact") or {}
    expected = artifact.get("zip_sha256")
    if not expected:
        return
    zip_path = path.removesuffix(".json") + "_delivery.zip"
    if zip_path not in files or _sha(files[zip_path]) != expected:
        raise BackupError(zip_path, "delivery_integrity", "ZIP is missing or disagrees with the job SHA-256")
    try:
        with ZipFile(files[zip_path]) as archive:
            if archive.testzip() is not None:
                raise BackupError(zip_path, "delivery_integrity", "ZIP member CRC check failed")
    except BadZipFile as exc:
        raise BackupError(zip_path, "delivery_integrity", "Invalid delivery ZIP") from exc


def _check_json_documents(files):
    warnings = []
    for relative, path in files.items():
        parts = PurePosixPath(relative).parts
        chat = len(parts) == 2 and parts[0] == "conversations" and path.suffix == ".json"
        flat_job = len(parts) == 2 and parts[0] == "jobs" and path.suffix == ".json"
        nested_job = len(parts) >= 3 and path.name == "job.json" and parts[0] != "storage"
        checkpoint = len(parts) == 2 and parts[0] == "storage_checkpoints" and path.name.endswith("_checkpoint.json")
        if not (chat or flat_job or nested_job or checkpoint):
            continue
        try:
            record = _json_load(path.read_bytes())
            if not isinstance(record, dict):
                raise ValueError("Expected a JSON object")
            if chat and (record.get("id") != path.stem or not isinstance(record.get("turns"), list)):
                raise ValueError("Conversation identity or turns disagree")
            if flat_job and (record.get("id") != path.stem or not isinstance(record.get("status"), str)):
                raise ValueError("Job identity or status disagree")
            if nested_job and (record.get("schema") != 1 or record.get("id") != path.parent.name
                               or type(record.get("created")) not in (int, float)
                               or not math.isfinite(record["created"])):
                raise ValueError("Nested job identity, timestamp or legacy schema disagree")
            if checkpoint:
                expected = path.name.removesuffix("_checkpoint.json")
                if record.get("workflow_id") != expected or not isinstance(record.get("states"), dict):
                    raise ValueError("Workflow identity or states disagree")
                if "running" in record["states"].values():
                    warnings.append({"path": relative, "kind": "reconciliation_required",
                                     "reason": "Legacy engine requires reconciliation before workflow resume"})
                if (any(not isinstance(state, str) or state not in R6_WORKFLOW_STATES
                        for state in record["states"].values())
                        or record.get("schema", 1) != 1 or record.get("format", 1) != 1):
                    warnings.append({"path": relative, "kind": "unsupported_checkpoint_format",
                                     "reason": "Checkpoint schema or node state is not recognized by R6"})
            if flat_job:
                _check_zip(files, record, relative)
        except BackupError:
            raise
        except (AttributeError, TypeError, ValueError) as exc:
            raise BackupError(relative, "invalid_json", "Unreadable or incompatible persisted JSON") from exc
    return warnings


def _inspect_tree(root, *, immutable):
    directories, files = _inventory(root)
    warnings = _check_json_documents(files)
    databases = {}
    for relative in sorted(_db_paths(files)):
        path = files[relative]
        try:
            has_sidecar = any(relative + suffix in files for suffix in SQLITE_SIDECARS)
            with _readonly(path, immutable=immutable or not has_sidecar) as connection:
                identity = _db_identity(connection, relative)
                tables = identity["tables"]
                if path.name == "aios_runtime.sqlite3":
                    _check_runtime_db(root, files, connection, relative, tables)
                elif path.name == "context-index.sqlite3":
                    _check_context_db(files, connection, relative, tables)
                databases[relative] = identity
        except BackupError:
            raise
        except (OSError, EOFError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise BackupError(relative, "invalid_database", "Could not validate database and referenced content") from exc
    return directories, files, databases, warnings


def _assert_backup_layout(backup):
    if not _present(backup / MANIFEST) or not _present(backup / "data"):
        raise BackupError(MANIFEST, "backup_layout", "Complete backup manifest and data directory are required")
    if ({entry.name for entry in backup.iterdir()} != {MANIFEST, "data"}
            or _type(backup / MANIFEST) != "file" or _type(backup / "data") != "directory"):
        raise BackupError(MANIFEST, "backup_layout", "Unexpected entries in the backup root")


def verify_backup(backup):
    """Check exact byte coverage, database integrity and application cross-references."""
    backup = _root(backup)
    _assert_backup_layout(backup)
    try:
        manifest = _json_load((backup / MANIFEST).read_bytes())
        if (not isinstance(manifest, dict) or manifest.get("format") != 1
                or not isinstance(manifest.get("recovery_point"), str)
                or not manifest["recovery_point"]
                or not isinstance(manifest.get("files"), dict)
                or not isinstance(manifest.get("databases"), dict)
                or not isinstance(manifest.get("directories"), list)):
            raise ValueError("Unsupported backup manifest")
    except (ValueError, OSError) as exc:
        raise BackupError(MANIFEST, "backup_manifest", "Unreadable or incompatible backup manifest") from exc
    data = backup / "data"
    directories, files = _inventory(data)
    if directories != manifest["directories"] or files.keys() != manifest["files"].keys():
        raise BackupError(MANIFEST, "backup_coverage", "File or directory enumeration differs from the manifest")
    if _sidecars(files, _db_paths(files)):
        raise BackupError(MANIFEST, "sqlite_sidecar", "A backup must contain standalone SQLite snapshots")
    for name, path in files.items():
        if _file_info(path) != manifest["files"][name]:
            raise BackupError(name, "backup_sha256", "Backup member differs from its SHA-256 manifest")
    _, _, db_actual, _ = _inspect_tree(data, immutable=True)
    if db_actual != manifest["databases"]:
        raise BackupError(MANIFEST, "backup_database", "Database rows or schema differ from the manifest")
    return manifest


def create_backup(source, destination, *, recovery_point, writer_state="stopped", stage_hook=None):
    """Capture a coherent recovery point after the caller has stopped/frozen application writes."""
    if writer_state not in ("stopped", "frozen"):
        raise BackupError(".", "writer_not_frozen", "Stop or freeze application writers first")
    if not isinstance(recovery_point, str) or not recovery_point.strip():
        raise BackupError(".", "recovery_point", "A named recovery point is required")
    source = _root(source)
    destination = _target(destination, source)
    started = time.monotonic()
    with _staging(destination) as stage:
        data = stage / "data"
        data.mkdir()
        directories, files = _inventory(source)
        database_names = _db_paths(files)
        sidecars = sorted(_sidecars(files, database_names))
        wal_bytes = {name: files[name].stat().st_size for name in sidecars if name.endswith("-wal")}
        with _hold_sqlite_writers(files, database_names):
            directories, files = _inventory(source)
            if _db_paths(files) != database_names:
                raise BackupError(".", "source_changed", "Database set changed during freeze")
            ordinary = _input_stamp(files, database_names)
            _create_directories(data, directories)
            for name in ordinary:
                _copy(files[name], data / name)
            databases = {name: _sql_snapshot(files[name], data / name, name)
                         for name in sorted(database_names)}
            actual_dirs, actual_files = _inventory(source)
            if (actual_dirs != directories or _db_paths(actual_files) != database_names
                    or _input_stamp(actual_files, database_names) != ordinary):
                raise BackupError(".", "source_changed", "Business files changed during freeze")
        _, data_files = _inventory(data)
        checksums = {name: _file_info(path) for name, path in data_files.items()}
        if any(checksums[name] != info for name, info in ordinary.items()):
            raise BackupError(".", "source_changed", "Copied business files did not match the frozen source")
        manifest = {
            "format": 1, "recovery_point": recovery_point, "created_epoch_s": time.time(),
            "writer_state": writer_state, "sqlite_method": "sqlite3.Connection.backup",
            "source_sqlite_sidecars": sidecars, "source_sqlite_wal_bytes": wal_bytes,
            "directories": directories, "files": checksums,
            "databases": databases, "capture_elapsed_s": round(time.monotonic() - started, 6),
        }
        (stage / MANIFEST).write_bytes(_json_bytes(manifest))
        _fsync_file(stage / MANIFEST)
        verify_backup(stage)
        _sync_tree(stage)
        if stage_hook is not None:
            stage_hook(stage)
        _publish(stage, destination)
    return manifest


def restore_backup(backup, target, *, stage_hook=None):
    """Restore into a new target after staging and checking the entire recovery point."""
    started = time.monotonic()
    backup = _root(backup)
    target = _target(target, backup)
    manifest = verify_backup(backup)
    with _staging(target) as stage:
        _create_directories(stage, manifest["directories"])
        for name in manifest["files"]:
            _copy(backup / "data" / name, stage / name)
        directories, files, databases, _ = _inspect_tree(stage, immutable=True)
        if (directories != manifest["directories"]
                or {name: _file_info(path) for name, path in files.items()} != manifest["files"]
                or databases != manifest["databases"]):
            raise BackupError(target.name, "restore_mismatch", "Staged files or logical rows differ from backup")
        _sync_tree(stage)
        if stage_hook is not None:
            stage_hook(stage)
        _publish(stage, target)
    return {"recovery_point": manifest["recovery_point"], "file_count": len(manifest["files"]),
            "manifest_sha256": _sha(backup / MANIFEST), "target": target.name,
            "elapsed_s": round(time.monotonic() - started, 6)}


def preflight_direct_rollback(source):
    """Check whether a stopped tree can safely be handed to the R6 Python entry point."""
    warnings = []
    issues = []
    try:
        root = _root(source)
        _, files, databases, warnings = _inspect_tree(root, immutable=False)
        issues = [item for item in warnings if item["kind"] == "unsupported_checkpoint_format"]
        warnings = [item for item in warnings if item["kind"] != "unsupported_checkpoint_format"]
        for relative, path in files.items():
            parts = PurePosixPath(relative).parts
            if parts[0] == "storage_checkpoints" and path.name.endswith("_checkpoint.wal"):
                if path.stat().st_size:
                    issues.append({"path": relative, "kind": "unfolded_workflow_wal",
                                   "reason": "R6 does not read checkpoint WAL. Reconcile and fold it with its writer"})
            if parts[:2] == ("jobs", "attachments") and path.name.startswith(".aios-upload-"):
                issues.append({"path": relative, "kind": "pending_attachment",
                               "reason": "Resolve the native writer's upload recovery marker before R6 starts"})
        for relative, info in databases.items():
            if info["user_version"] != 0:
                issues.append({"path": relative, "kind": "unrecognized_database_version",
                               "reason": "R6 compatibility is only established for SQLite user_version=0"})
            if PurePosixPath(relative).name == "history.sqlite3":
                if info["tables"].get("pending", 0):
                    issues.append({"path": relative, "kind": "pending_lsfs_write",
                                   "reason": "Complete native LSFS reconciliation before R6 writes"})
                else:
                    warnings.append({"path": relative, "kind": "native_lsfs_history",
                                     "reason": "R6 reads current business files; native history is retained for re-upgrade"})
    except BackupError as exc:
        issues.append(exc.issue)
    except OSError:
        issues.append({"path": ".", "kind": "unreadable_data", "reason": "Could not read the entire data directory"})
    return {"allowed": not issues, "issues": issues, "warnings": warnings}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    capture = commands.add_parser("backup")
    capture.add_argument("source", type=Path)
    capture.add_argument("destination", type=Path)
    capture.add_argument("--recovery-point", required=True)
    capture.add_argument("--writer-state", choices=("stopped", "frozen"), required=True)
    verify = commands.add_parser("verify")
    verify.add_argument("backup", type=Path)
    restore = commands.add_parser("restore")
    restore.add_argument("backup", type=Path)
    restore.add_argument("target", type=Path)
    preflight = commands.add_parser("preflight")
    preflight.add_argument("source", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "backup":
            result = create_backup(args.source, args.destination, recovery_point=args.recovery_point,
                                   writer_state=args.writer_state)
        elif args.command == "verify":
            result = verify_backup(args.backup)
        elif args.command == "restore":
            result = restore_backup(args.backup, args.target)
        else:
            result = preflight_direct_rollback(args.source)
    except BackupError as exc:
        print(_json_bytes({"error": exc.issue}).decode(), end="")
        return 1
    except OSError as exc:
        print(_json_bytes({"error": {"kind": "filesystem", "errno": exc.errno}}).decode(), end="")
        return 1
    print(_json_bytes(result).decode(), end="")
    return 2 if args.command == "preflight" and not result["allowed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

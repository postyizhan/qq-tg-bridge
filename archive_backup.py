"""Create encrypted SQLite archive snapshots and restore them to a new directory."""
from __future__ import annotations

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack, closing, contextmanager, suppress
from pathlib import Path

import qq_media
from archive_reader import DB_NAME, DIR_FLAGS, FILE_FLAGS, Archive, QueryError, directory
from storage import restore_hold

MAGIC = b"TGQQ-ARCHIVE-1\n"
DATABASE = f"state/{DB_NAME}"
MANIFEST_LIMIT = 16 * 1024**2
DEFAULT_LIMIT = 128 * 1024**3
MAX_LIMIT = 1024**4
PACKET_OVERHEAD = 64 * 1024**2
CHUNK = 256 * 1024
SNAPSHOT_SECONDS = 300
DIGEST = re.compile(r"[a-f0-9]{64}")
SNAPSHOT_ID = re.compile(r"[a-f0-9]{32}")
FINGERPRINT = re.compile(r"(?:[A-F0-9]{40}|[A-F0-9]{64})")
QUARANTINED = re.compile(r"[a-f0-9]{32}--(?:[a-f0-9]{64}|qq-image-[a-z0-9_]+\.part)")
OBJECT = re.compile(r"media/sha256/([a-f0-9]{2})/([a-f0-9]{64})")
CORE_TABLES = {"routes", "messages", "media", "outbox", "msg_map", "backfill_state"}
HISTORY = """
CREATE TABLE IF NOT EXISTS archive_restore_events (
    id INTEGER PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('restored', 'approved')),
    occurred_at INTEGER NOT NULL,
    uid INTEGER NOT NULL,
    UNIQUE(snapshot_id, action)
)
"""


class BackupError(Exception):
    """An error code safe for operator logs."""


def _now():
    return time.time_ns() // 1_000_000


def _name(value, pattern, error):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise BackupError(error)
    return value


def _limit(max_bytes):
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_LIMIT:
        raise BackupError("invalid_byte_limit")
    return max_bytes


@contextmanager
def _descend(parent, parts):
    with ExitStack() as stack:
        for part in parts:
            parent = os.open(part, DIR_FLAGS, dir_fd=parent)
            stack.callback(os.close, parent)
            info = os.fstat(parent)
            if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                raise BackupError("unsafe_directory")
        yield parent


@contextmanager
def _file(parent, name, *, private=False):
    fd = os.open(name, FILE_FLAGS, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
                or (private and info.st_mode & 0o077)):
            raise BackupError("unsafe_file")
        with os.fdopen(fd, "rb", closefd=False) as file:
            yield file
    finally:
        os.close(fd)


def _private(info):
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise BackupError("private_directory_required")


def _external(root, path):
    if path.is_relative_to(root):
        raise BackupError("separate_path_required")


@contextmanager
def _archive(root, *, exclusive=False):
    with directory(root) as fd:
        _private(os.fstat(fd))
        try:
            fcntl.flock(fd, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BackupError("archive_maintenance_busy") from None
        yield fd


@contextmanager
def _offline(root, *, read_only=False):
    with _archive(root, exclusive=True) as fd, _descend(fd, ["state"]) as state:
        with _file(state, "writer.lock") as lock, ExitStack() as checked:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BackupError("archive_writer_running") from None
            checked.enter_context(_file(state, DB_NAME))
            wal_bytes = 0
            for suffix in ("-wal", "-shm", "-journal"):
                with suppress(FileNotFoundError):
                    sidecar = checked.enter_context(_file(state, DB_NAME + suffix))
                    if suffix == "-wal":
                        wal_bytes = os.fstat(sidecar.fileno()).st_size
                    elif suffix == "-journal" and read_only:
                        raise BackupError("sqlite_recovery_required")
            uri = Path(f"/proc/self/fd/{state}/{DB_NAME}").as_uri() + ("?mode=ro" if read_only else "?mode=rw")
            if read_only and not wal_bytes:
                uri += "&immutable=1"
            yield fd, uri


def _new(parent, name):
    try:
        os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return
    raise BackupError("destination_exists")


def _publish(source, parent, name):
    """Atomically rename a verified file or directory, with no replacement."""
    if not name:
        raise BackupError("invalid_destination")
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise BackupError("atomic_publish_unavailable")
    if rename(-100, os.fsencode(source), parent, os.fsencode(name), 1) != 0:  # RENAME_NOREPLACE
        error = ctypes.get_errno()
        if error == errno.EEXIST:
            raise BackupError("destination_exists")
        raise OSError(error, os.strerror(error))
    os.fsync(parent)


def _staging(parent):
    _private(os.fstat(parent))
    return tempfile.TemporaryDirectory(prefix=".tgqq-", dir=f"/proc/self/fd/{parent}")


def _copy(source, target, size, *, exact=True):
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        chunk = source.read(min(CHUNK, remaining))
        if not chunk:
            if exact:
                raise BackupError("truncated_payload")
            return digest.hexdigest()
        if target is not None:
            target.write(chunk)
        digest.update(chunk)
        remaining -= len(chunk)
    if not exact and source.read(1):
        raise BackupError("byte_limit_exceeded")
    return digest.hexdigest()


def _snapshot(root, target, max_bytes):
    deadline = time.monotonic() + SNAPSHOT_SECONDS

    def progress(_status, _remaining, pages):
        if pages * page_size > max_bytes:
            raise BackupError("byte_limit_exceeded")
        if time.monotonic() >= deadline:
            raise BackupError("sqlite_snapshot_timeout")

    with Archive(root)._connect(deadline) as live, closing(sqlite3.connect(target)) as copy:
        page_size = live.execute("PRAGMA page_size").fetchone()[0]
        # The read transaction pins the WAL end mark before the first backup step.
        pages = live.execute("PRAGMA page_count").fetchone()[0]
        progress(None, pages, pages)
        live.backup(copy, pages=256, progress=progress, sleep=0.05)
        copy.execute("PRAGMA journal_mode=DELETE").fetchone()


def _verify_db(db):
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA temp_store=MEMORY")
    deadline = time.monotonic() + SNAPSHOT_SECONDS
    db.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
    if db.execute("PRAGMA user_version").fetchone()[0] not in (1, 2, 3):
        raise BackupError("unsupported_archive")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not CORE_TABLES <= tables:
        raise BackupError("unsupported_archive")
    db.execute("SELECT archive_key, source_at, time_origin FROM messages LIMIT 0")
    db.execute("SELECT tg_message_id, relation FROM msg_map LIMIT 0")
    db.execute("SELECT oldest_seq, oldest_time FROM backfill_state LIMIT 0")
    if db.execute("PRAGMA integrity_check(1)").fetchall() != [("ok",)]:
        raise BackupError("sqlite_integrity_failed")
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise BackupError("sqlite_foreign_key_failed")


def _reference_rows(db):
    evidence = db.execute("""
        SELECT relative_path, bytes, sha256, NULL FROM media WHERE state = 'stored'
        UNION ALL
        SELECT json_extract(payload, '$.staged.metadata.relative_path'),
               json_extract(payload, '$.staged.metadata.bytes'),
               json_extract(payload, '$.staged.metadata.sha256'),
               coalesce(json_extract(payload, '$.staged.name'), '')
        FROM (
            SELECT CASE WHEN json_valid(payload_json) THEN payload_json END AS payload FROM outbox
            WHERE kind='fetch_qq_image' AND state IN ('pending', 'inflight')
        ) WHERE json_type(payload, '$.staged') IS NOT NULL
    """)
    for path, size, digest, staged in evidence:
        match = OBJECT.fullmatch(path) if isinstance(path, str) else None
        if (match is None or match.groups() != (match[2][:2], digest)
                or type(size) is not int or size < 0
                or (staged is not None and (not isinstance(staged, str) or len(staged) > 200
                                            or not qq_media._PART.fullmatch(staged)))):
            raise BackupError("invalid_object_reference")
        yield path, size, digest, staged


def _references(db, max_bytes=MAX_LIMIT):
    """Map each reachable object to (size, eligible staging names)."""
    objects = {}
    total = 0
    for path, size, _, staged in _reference_rows(db):
        if path not in objects:
            total += size
            if total > max_bytes or (len(objects) + 1) * 145 > MANIFEST_LIMIT:
                raise BackupError("byte_limit_exceeded")
            objects[path] = (size, set())
        previous, staging = objects[path]
        if previous != size:
            raise BackupError("conflicting_object_reference")
        if staged is not None:
            staging.add(staged)
        else:
            # None requires a published object even if an in-flight duplicate exists.
            staging.add(None)
    return objects


@contextmanager
def _object(root, path, staging):
    parts = path.split("/")
    with ExitStack() as stack:
        try:
            parent = stack.enter_context(_descend(root, parts[:-1]))
            file = stack.enter_context(_file(parent, parts[-1]))
        except FileNotFoundError:
            if None in staging:
                raise BackupError("missing_object") from None
            for name in sorted(staging):
                try:
                    incoming = stack.enter_context(_descend(root, ["incoming"]))
                    file = stack.enter_context(_file(incoming, name))
                except FileNotFoundError:
                    continue
                break
            else:
                # Publication may have atomically renamed the staged object.
                parent = stack.enter_context(_descend(root, parts[:-1]))
                file = stack.enter_context(_file(parent, parts[-1]))
        yield file


def _metadata(path, source):
    size = source.stat().st_size
    with source.open("rb") as file:
        return {"path": path, "bytes": size, "sha256": _copy(file, None, size)}


def _check_file(source, target, entry):
    size = entry["bytes"]
    if _copy(source, target, size) != entry["sha256"]:
        raise BackupError("payload_digest_mismatch")


def gpg_command(home, operation, key, status_fd, max_output):
    args = ["gpg", "--no-options", "--homedir", str(home), "--batch", "--no-tty",
            "--no-auto-key-retrieve", "--auto-key-locate", "clear", "--disable-dirmngr", "--output", "-"]
    if operation == "encrypt":
        return args + ["--trust-model", "always", "--compress-algo", "none", "--recipient", key, "--encrypt"]
    return args + ["--pinentry-mode", "error", "--max-output", str(max_output),
                   "--status-fd", str(status_fd), "--decrypt"]


@contextmanager
def _gpg(home, operation, key, *, stdin, stdout, status=None, max_output=None):
    _name(key, FINGERPRINT, "invalid_key_fingerprint")
    with directory(home) as fd:
        _private(os.fstat(fd))
        status_fd = status.fileno() if status is not None else None
        descriptors = (status_fd,) if status is not None else ()
        with subprocess.Popen(gpg_command(home, operation, key, status_fd, max_output), stdin=stdin, stdout=stdout,
                              stderr=subprocess.DEVNULL, pass_fds=descriptors) as process:
            try:
                yield process
                if process.wait(timeout=30):
                    raise BackupError("gpg_" + operation + "_failed")
            except BaseException:
                if process.poll() is None:
                    process.kill()
                raise


def _encode(manifest):
    header = json.dumps(manifest, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    if len(header) > MANIFEST_LIMIT:
        raise BackupError("manifest_too_large")
    return MAGIC + len(header).to_bytes(4, "big") + header


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise BackupError("duplicate_manifest_field")
    return result


def _header(stream, snapshot_id, max_bytes):
    if stream.read(len(MAGIC)) != MAGIC:
        raise BackupError("invalid_archive_format")
    length = stream.read(4)
    size = int.from_bytes(length, "big")
    if len(length) != 4 or not 1 <= size <= MANIFEST_LIMIT:
        raise BackupError("invalid_manifest_size")
    header = stream.read(size)
    if len(header) != size:
        raise BackupError("truncated_manifest")
    try:
        manifest = json.loads(header, object_pairs_hook=_pairs)
    except (ValueError, RecursionError):
        raise BackupError("invalid_manifest") from None
    if (type(manifest) is not dict or manifest.keys() != {"snapshot_id", "created_at", "files"}
            or manifest["snapshot_id"] != snapshot_id or type(manifest["created_at"]) is not int
            or not 0 < manifest["created_at"] < 2**63 or type(manifest["files"]) is not list
            or not manifest["files"]):
        raise BackupError("snapshot_identity_mismatch")
    total, seen = 0, set()
    for index, entry in enumerate(manifest["files"]):
        if type(entry) is not dict or entry.keys() != {"path", "sha256", "bytes"}:
            raise BackupError("invalid_manifest_entry")
        path = entry["path"]
        digest = _name(entry["sha256"], DIGEST, "invalid_manifest_digest")
        size = entry["bytes"]
        if type(size) is not int or size < 0:
            raise BackupError("invalid_payload_size")
        if index == 0:
            if path != DATABASE or size == 0:
                raise BackupError("missing_database")
        elif type(path) is not str or path != str(qq_media._object_path(digest)):
            raise BackupError("invalid_object_path")
        if path in seen:
            raise BackupError("duplicate_payload_path")
        seen.add(path)
        total += size
        if total > max_bytes:
            raise BackupError("byte_limit_exceeded")
    return manifest["files"]


def _verify_key(status, key):
    status.seek(0)
    lines = status.read(64 * 1024 + 1)
    if len(lines) > 64 * 1024:
        raise BackupError("gpg_status_limit")
    keys = [line.split() for line in lines.splitlines() if line.startswith(b"[GNUPG:] DECRYPTION_KEY ")]
    if (len(keys) != 1 or len(keys[0]) < 4 or keys[0][3] != key.encode("ascii")
            or lines.splitlines().count(b"[GNUPG:] DECRYPTION_OKAY") != 1):
        raise BackupError("gpg_key_mismatch")


def _packet_limit(max_bytes):
    return max_bytes + MANIFEST_LIMIT + max(PACKET_OVERHEAD, max_bytes // 64)


def create_backup(root, output, home, key, max_bytes=DEFAULT_LIMIT):
    _limit(max_bytes)
    _external(root, home)
    _external(root, output)
    with _archive(root) as source, directory(output.parent) as parent:
        with _descend(source, ["state"]) as state, suppress(FileNotFoundError), _file(state, DB_NAME + "-journal"):
            raise BackupError("sqlite_recovery_required")
        _private(os.fstat(parent))
        _new(parent, output.name)
        with _staging(parent) as stage:
            stage = Path(stage)
            database = stage / DB_NAME
            try:
                _snapshot(root, database, max_bytes)
            except QueryError as exc:
                raise BackupError(exc.code) from None
            db_meta = _metadata(DATABASE, database)
            with closing(sqlite3.connect(database)) as db:
                _verify_db(db)
                objects = _references(db, max_bytes - db_meta["bytes"])
            files = [db_meta] + [{"path": path, "bytes": size, "sha256": path.rsplit("/", 1)[1]}
                                 for path, (size, _) in sorted(objects.items())]
            snapshot_id = uuid.uuid4().hex
            manifest = {"snapshot_id": snapshot_id, "created_at": _now(), "files": files}
            encrypted = stage / "encrypted"
            with open(encrypted, "xb", opener=_private_open) as packet:
                with _gpg(home, "encrypt", key, stdin=subprocess.PIPE, stdout=packet) as process:
                    with process.stdin as stream, database.open("rb") as file:
                        stream.write(_encode(manifest))
                        _check_file(file, stream, db_meta)
                        for entry in files[1:]:
                            path = entry["path"]
                            size, staging = objects[path]
                            with _object(source, path, staging) as file:
                                if os.fstat(file.fileno()).st_size != size:
                                    raise BackupError("payload_size_mismatch")
                                _check_file(file, stream, entry)
                packet.flush()
                os.fsync(packet.fileno())
            with encrypted.open("rb") as packet:
                digest = _copy(packet, None, _packet_limit(max_bytes), exact=False)
                if packet.tell() == 0:
                    raise BackupError("empty_gpg_packet")
            _publish(encrypted, parent, output.name)
    return {"snapshot_id": snapshot_id, "sha256": digest, "files": len(files)}


def _private_open(path, flags):
    return os.open(path, flags | os.O_NOFOLLOW, 0o600)


def _sync_tree(root):
    for path, _, _ in os.walk(root, topdown=False):
        qq_media._sync_dir(Path(path))


def restore_backup(backup, root, home, key, sha256, snapshot_id, max_bytes=DEFAULT_LIMIT):
    _limit(max_bytes)
    _name(sha256, DIGEST, "invalid_expected_digest")
    _name(snapshot_id, SNAPSHOT_ID, "invalid_snapshot_identity")
    _external(root, backup)
    _external(root, home)
    with directory(root.parent) as parent, directory(backup.parent) as packet_parent:
        _private(os.fstat(parent))
        _new(parent, root.name)
        with _staging(parent) as stage:
            fresh = Path(stage) / "archive"
            fresh.mkdir(mode=0o700)
            with (tempfile.TemporaryFile(dir=stage) as packet, tempfile.TemporaryFile(dir=stage) as status,
                  _file(packet_parent, backup.name, private=True) as original):
                if _copy(original, packet, _packet_limit(max_bytes), exact=False) != sha256:
                    raise BackupError("ciphertext_digest_mismatch")
                packet.seek(0)
                with _gpg(home, "decrypt", key, stdin=packet, stdout=subprocess.PIPE, status=status,
                          max_output=max_bytes + MANIFEST_LIMIT + len(MAGIC) + 4) as process:
                    with process.stdout as stream:
                        files = _header(stream, snapshot_id, max_bytes)
                        for entry in files:
                            target = fresh / entry["path"]
                            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                            with open(target, "xb", opener=_private_open) as file:
                                _check_file(stream, file, entry)
                                file.flush()
                                os.fsync(file.fileno())
                        if stream.read(1):
                            raise BackupError("trailing_payload")
                _verify_key(status, key)
            with closing(sqlite3.connect(fresh / DATABASE)) as db:
                _verify_db(db)
                references = _references(db, max_bytes)
                if {item["path"]: item["bytes"] for item in files[1:]} != {
                        path: evidence[0] for path, evidence in references.items()}:
                    raise BackupError("object_set_mismatch")
                _append_event(db, snapshot_id, "restored")
                db.execute("PRAGMA journal_mode=DELETE").fetchone()
            (fresh / "media").mkdir(mode=0o700, exist_ok=True)
            with open(fresh / "state" / "writer.lock", "xb", opener=_private_open) as lock:
                os.fsync(lock.fileno())
            # pathlib creates missing intermediate directories using the process umask.
            for folder in (fresh / "media", fresh / "media" / "sha256"):
                if folder.exists():
                    folder.chmod(0o700)
            _sync_tree(fresh)
            _publish(fresh, parent, root.name)
    return {"snapshot_id": snapshot_id, "restore_held": True, "files": len(files)}


def _append_event(db, snapshot_id, action):
    db.execute(HISTORY)
    db.execute("INSERT INTO archive_restore_events(snapshot_id, action, occurred_at, uid) VALUES (?, ?, ?, ?)",
               (snapshot_id, action, _now(), os.geteuid()))
    db.commit()


def approve_replay(root, snapshot_id):
    _name(snapshot_id, SNAPSHOT_ID, "invalid_snapshot_identity")
    with _offline(root) as (_, uri), closing(sqlite3.connect(uri, uri=True)) as db:
        if restore_hold(db) != snapshot_id:
            raise BackupError("snapshot_not_held")
        _append_event(db, snapshot_id, "approved")
    return {"snapshot_id": snapshot_id, "restore_held": False}


def _index_cleanup_references(source, refs):
    refs.execute("CREATE TABLE cleanup_refs (name TEXT PRIMARY KEY, bytes INTEGER) WITHOUT ROWID")
    for _, size, digest, staged in _reference_rows(source):
        cursor = refs.execute("""
            INSERT INTO cleanup_refs VALUES (?, ?)
            ON CONFLICT(name) DO UPDATE SET bytes = excluded.bytes WHERE bytes = excluded.bytes
        """, (digest, size))
        if cursor.rowcount != 1:
            raise BackupError("conflicting_object_reference")
        if staged is not None:
            refs.execute("INSERT OR IGNORE INTO cleanup_refs VALUES (?, NULL)", (staged,))


def _referenced(db, name):
    return db.execute("SELECT 1 FROM cleanup_refs WHERE name = ?", (name,)).fetchone() is not None


def _candidates(root):
    for parts in (["incoming"], ["media", "sha256"]):
        with ExitStack() as stack:
            try:
                parent = stack.enter_context(_descend(root, parts))
            except FileNotFoundError:
                continue
            if parts == ["incoming"]:
                with os.scandir(parent) as entries:
                    for entry in entries:
                        if qq_media._PART.fullmatch(entry.name):
                            yield parent, entry.name
            else:
                with os.scandir(parent) as shards:
                    for shard in shards:
                        if not re.fullmatch(r"[a-f0-9]{2}", shard.name):
                            continue
                        with _descend(parent, [shard.name]) as directory_fd, os.scandir(directory_fd) as entries:
                            for entry in entries:
                                if DIGEST.fullmatch(entry.name) and entry.name.startswith(shard.name):
                                    yield directory_fd, entry.name


def _old_file(parent, name, cutoff):
    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    return (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1
            and info.st_mtime <= cutoff)


def cleanup(root, grace_hours, *, quarantine=False, purge_after_days=None):
    if (type(grace_hours) is not int or not 1 <= grace_hours <= 8760
            or (purge_after_days is not None and (type(purge_after_days) is not int
                                                 or not 1 <= purge_after_days <= 3650))):
        raise BackupError("invalid_cleanup_age")
    counts = {"eligible": 0, "quarantined": 0, "purged": 0}
    with (_offline(root, read_only=True) as (fd, uri), closing(sqlite3.connect(uri, uri=True)) as source,
          tempfile.TemporaryDirectory(prefix="tgqq-cleanup-") as scratch,
          closing(sqlite3.connect(Path(scratch) / "references.sqlite3")) as refs, ExitStack() as stack):
        with refs:
            _index_cleanup_references(source, refs)
        now = time.time()
        cutoff = now - grace_hours * 3600
        if quarantine:
            with suppress(FileExistsError):
                os.mkdir("quarantine", mode=0o700, dir_fd=fd)
        try:
            holding = stack.enter_context(_descend(fd, ["quarantine"]))
        except FileNotFoundError:
            holding = None
        if holding is not None:
            _private(os.fstat(holding))
        if holding is not None and purge_after_days is not None:
            with os.scandir(holding) as entries:
                for entry in entries:
                    name = entry.name
                    if (QUARANTINED.fullmatch(name) and not _referenced(refs, name.partition("--")[2])
                            and _old_file(holding, name, now - purge_after_days * 86400)):
                        os.unlink(name, dir_fd=holding)
                        counts["purged"] += 1
        for parent, name in _candidates(fd):
            if not _old_file(parent, name, cutoff) or _referenced(refs, name):
                continue
            counts["eligible"] += 1
            if quarantine:
                quarantined = f"{uuid.uuid4().hex}--{name}"
                # Stamp before rename so interrupted maintenance cannot purge a new quarantine early.
                os.utime(name, (now, now), dir_fd=parent, follow_symlinks=False)
                _publish(f"/proc/self/fd/{parent}/{name}", holding, quarantined)
                os.fsync(parent)
                counts["quarantined"] += 1
        if holding is not None and (quarantine or purge_after_days is not None):
            os.fsync(holding)
            os.fsync(fd)
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    create = commands.add_parser("backup")
    create.add_argument("root", type=Path)
    create.add_argument("output", type=Path)
    restore = commands.add_parser("restore")
    restore.add_argument("backup", type=Path)
    restore.add_argument("root", type=Path)
    restore.add_argument("--sha256", required=True)
    restore.add_argument("--snapshot-id", required=True)
    for command in (create, restore):
        command.add_argument("--gnupg-home", type=Path, required=True)
        command.add_argument("--key", required=True, help="full uppercase primary key fingerprint")
        command.add_argument("--max-bytes", type=int, default=DEFAULT_LIMIT)
    approve = commands.add_parser("approve-replay")
    approve.add_argument("root", type=Path)
    approve.add_argument("--snapshot-id", required=True)
    sweep = commands.add_parser("cleanup")
    sweep.add_argument("root", type=Path)
    sweep.add_argument("--grace-hours", type=int, default=24)
    sweep.add_argument("--quarantine", action="store_true")
    sweep.add_argument("--purge-after-days", type=int)
    args = vars(parser.parse_args(argv))
    for field in ("root", "output", "backup", "gnupg_home"):
        if field in args:
            args[field] = args[field].expanduser().absolute()
    operation = args.pop("operation")
    if "gnupg_home" in args:
        args["home"] = args.pop("gnupg_home")
    try:
        result = {"backup": create_backup, "restore": restore_backup, "approve-replay": approve_replay,
                  "cleanup": cleanup}[operation](**args)
    except BackupError as exc:
        print(f"archive maintenance: {exc}", file=sys.stderr)
        return 1
    except (OSError, QueryError, sqlite3.Error, subprocess.SubprocessError, UnicodeError) as exc:
        print(f"archive maintenance: {type(exc).__name__}", file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())

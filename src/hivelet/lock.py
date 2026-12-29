"""Exclusive per-database OS lock so at most one Hivelet server owns a SQLite file.

Constraints:
- Only the OS file lock decides ownership. The lock file is left on disk on purpose; when the owning
  process exits or crashes, the OS releases the lock automatically.
- On Windows, locking byte 0 with ``msvcrt.locking`` prevents other processes from reading byte 0,
  so the owner URL is written starting at byte 1 and read from byte 1 on contention.
- File descriptors created by ``os.open`` are non-inheritable (PEP 446), so child provider CLIs
  cannot keep the lock alive if the server dies.
"""

from __future__ import annotations

import contextlib
import errno
import os
from pathlib import Path


class DatabaseLockError(RuntimeError):
    """Ownership could not be established. Hivelet refuses to start."""


class DatabaseOwnedError(DatabaseLockError):
    """Another live Hivelet server already owns this database."""


def real_database_path(db_path: str | Path) -> Path:
    """Resolve symlinks and refuse hard links so SQLite always sees one canonical path and WAL."""
    db = Path(db_path).resolve()
    try:
        links = db.stat().st_nlink
    except FileNotFoundError:
        return db
    except OSError as exc:
        raise DatabaseLockError(f"Could not inspect {db.name}: {exc.strerror or exc}.") from exc
    if links > 1:
        raise DatabaseLockError(
            f"{db.name} has more than one hard link; keep one path or copy it while no server is running."
        )
    return db


def _lock_fd(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_fd(fd: int) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


def _read_owner_url(fd: int) -> str | None:
    try:
        # Byte 0 is the locked sentinel on Windows; metadata begins at byte 1.
        os.lseek(fd, 1, os.SEEK_SET)
        raw = os.read(fd, 256).decode("utf-8", errors="ignore").strip()
    except OSError:
        return None
    first = raw.splitlines()[0].strip() if raw else ""
    return first or None


class DatabaseLock:
    """Hold an exclusive OS lock on ``<db>.lock`` for the lifetime of one runtime."""

    def __init__(self, db_path: str | Path, *, url: str | None = None) -> None:
        self.db = Path(db_path).resolve()
        self.path = self.db.with_name(self.db.name + ".lock")
        self.url = url
        self._fd: int | None = None

    def acquire(self) -> None:
        if self._fd is not None:
            return
        real_database_path(self.db)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as exc:
            raise DatabaseLockError(f"Could not open lock file {self.path.name}: {exc.strerror or exc}.") from exc
        try:
            _lock_fd(fd)
        except OSError as exc:
            contended = exc.errno in (errno.EACCES, errno.EAGAIN, getattr(errno, "EWOULDBLOCK", errno.EAGAIN))
            owner_url = _read_owner_url(fd) if contended else None
            os.close(fd)
            if not contended:
                raise DatabaseLockError(f"Could not lock {self.path.name}: {exc.strerror or exc}.") from exc
            if owner_url:
                raise DatabaseOwnedError(f"Hivelet is already running on {owner_url} for this database.") from exc
            raise DatabaseOwnedError(
                f"Another Hivelet server is already running for this database ({self.path.name} is locked)."
            ) from exc
        self._fd = fd
        self._write_metadata()

    def set_url(self, url: str | None) -> None:
        self.url = url
        if self._fd is not None:
            self._write_metadata()

    def _write_metadata(self) -> None:
        assert self._fd is not None
        payload = b"\n" + ((self.url or "") + "\n").encode("utf-8")
        os.lseek(self._fd, 0, os.SEEK_SET)
        os.write(self._fd, payload)
        with contextlib.suppress(OSError):
            os.ftruncate(self._fd, len(payload))

    def release(self) -> None:
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        try:
            _unlock_fd(fd)
        finally:
            os.close(fd)


__all__ = ["DatabaseLock", "DatabaseLockError", "DatabaseOwnedError", "real_database_path"]

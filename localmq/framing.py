"""CRC-framed JSON-lines files.

Every durable record is written as ``<8 hex crc32> <json bytes>\\n`` in one
append.  The checksum catches a torn or corrupted record instead of silently
parsing it.  A trailing byte sequence without a newline is treated as an
incomplete final append and is ignored on read; the next writer truncates it
before appending (see ``TransactionJournal`` / ``PartitionLog``).
"""

from __future__ import annotations

import json
import os
import zlib
from pathlib import Path
from typing import Any, List, Tuple

from .errors import CorruptLogError


def encode_frame(entry: Any) -> bytes:
    body = json.dumps(
        entry, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    return f"{zlib.crc32(body):08x}".encode("ascii") + b" " + body + b"\n"


def read_frames_with_end(path: Path) -> Tuple[List[Any], int]:
    """Return parsed frames and the byte offset just past the last good frame."""

    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return [], 0

    entries: List[Any] = []
    pos = 0
    total = len(data)
    while pos < total:
        newline = data.find(b"\n", pos)
        if newline < 0:
            # Incomplete tail from a crash during write.  Ignore it; a writer
            # will ftruncate to ``valid_end`` before its next append.
            break
        line = data[pos:newline]
        pos = newline + 1
        if not line:
            continue
        if len(line) < 10 or line[8:9] != b" ":
            raise CorruptLogError(f"{path}: malformed frame header at byte {pos}")
        try:
            expected_crc = int(line[:8], 16)
        except ValueError as exc:
            raise CorruptLogError(
                f"{path}: malformed checksum at byte {pos}"
            ) from exc
        body = line[9:]
        if zlib.crc32(body) != expected_crc:
            raise CorruptLogError(f"{path}: checksum mismatch near byte {pos}")
        try:
            entries.append(json.loads(body))
        except json.JSONDecodeError as exc:
            raise CorruptLogError(
                f"{path}: invalid JSON near byte {pos}"
            ) from exc
    return entries, pos


def read_frames(path: Path) -> List[Any]:
    return read_frames_with_end(path)[0]


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write while appending durable frame")
        view = view[written:]


def append_frame(path: Path, entry: Any, *, fsync: bool = True) -> int:
    """Append one frame and return the byte offset it occupies."""

    path.parent.mkdir(parents=True, exist_ok=True)
    existed = path.exists()
    data = encode_frame(entry)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        start = os.lseek(fd, 0, os.SEEK_END)
        write_all(fd, data)
        if fsync:
            os.fsync(fd)
    finally:
        os.close(fd)
    if not existed and fsync:
        fsync_dir(path.parent)
    return start


def truncate_to(path: Path, length: int, *, fsync: bool = True) -> None:
    if not path.exists():
        return
    fd = os.open(path, os.O_WRONLY)
    try:
        os.ftruncate(fd, length)
        if fsync:
            os.fsync(fd)
    finally:
        os.close(fd)

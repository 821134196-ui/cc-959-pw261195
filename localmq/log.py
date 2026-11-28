"""A single append-only partition log with transactional markers.

Record ids are the 0-based offset in the log.  The log holds three record
kinds:

* ``data``   - a produced record, optionally tagged with ``txn_id``
* ``commit`` - a transaction reached a committed final decision
* ``abort``  - a transaction reached an aborted final decision

The two markers make the final decision durable *in the partition itself*
(the "partition marker").  They exist so a transaction's effect is
self-describing once it reaches this log: a recovery reader never has to
guess, and the coordinator cannot rewrite a marker it already wrote.

A partition owns an advisory lock for writer serialisation.  The log is
re-readable from disk at any time; ``PartitionLog.records`` caches until the
next append by this process, and ``reload()`` always re-reads.
"""

from __future__ import annotations

import fcntl
import os
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from .errors import CorruptLogError, InconsistentStateError, UnknownTransactionError
from .framing import append_frame, read_frames_with_end, truncate_to
from .model import LogRecord, TopicPartition

_DATA = "data"
_COMMIT = "commit"
_ABORT = "abort"
_MARKER_KINDS = (_COMMIT, _ABORT)


class PartitionLog:
    def __init__(
        self,
        tp: TopicPartition,
        directory: Path,
        *,
        fsync: bool = True,
    ) -> None:
        self.tp = tp
        self.directory = Path(directory)
        self.path = self.directory / "partition.log"
        self.lock_path = self.directory / "writer.lock"
        self._fsync = fsync
        self.directory.mkdir(parents=True, exist_ok=True)
        self._records: List[LogRecord] = []
        self._valid_end = 0
        self._txn_markers: Dict[str, str] = {}
        self._txn_offsets: Dict[str, List[int]] = {}
        self.reload()

    # ---------------------------------------------------------------- reads
    def reload(self) -> None:
        raw, valid_end = read_frames_with_end(self.path)
        records: List[LogRecord] = []
        txn_markers: Dict[str, str] = {}
        txn_offsets: Dict[str, List[int]] = {}
        for index, entry in enumerate(raw):
            if not isinstance(entry, dict) or "kind" not in entry:
                raise CorruptLogError(f"{self.path}: frame {index} is not a record")
            kind = entry["kind"]
            txn_id = entry.get("txn")
            if kind in _MARKER_KINDS:
                if not isinstance(txn_id, str) or not txn_id:
                    raise CorruptLogError(
                        f"{self.path}: marker {index} has no transaction id"
                    )
                previous = txn_markers.get(txn_id)
                if previous is not None and previous != kind:
                    raise InconsistentStateError(
                        f"{self.tp}: transaction {txn_id} has conflicting "
                        f"{previous} and {kind} markers"
                    )
                txn_markers[txn_id] = kind
                # Only the first marker counts; a retry is idempotent and is
                # not appended again, so duplicates here mean a foreign
                # writer.  Keep the first offset as the propagation point.
                txn_offsets.setdefault(txn_id, []).append(index)
            elif kind == _DATA:
                if not isinstance(txn_id, str) or not txn_id:
                    raise CorruptLogError(
                        f"{self.path}: data record {index} needs a txn id"
                    )
                txn_offsets.setdefault(txn_id, []).append(index)
            else:
                raise CorruptLogError(f"{self.path}: unknown record kind {kind!r}")
            records.append(
                LogRecord(
                    offset=index,
                    kind=kind,
                    txn_id=txn_id,
                    key=entry.get("key"),
                    value=entry.get("value"),
                    timestamp=entry.get("ts", 0.0),
                )
            )
        self._records = records
        self._valid_end = valid_end
        self._txn_markers = txn_markers
        self._txn_offsets = txn_offsets

    @property
    def records(self) -> List[LogRecord]:
        return list(self._records)

    @property
    def high_watermark(self) -> int:
        return len(self._records)

    def marker_of(self, txn_id: str) -> Optional[str]:
        return self._txn_markers.get(txn_id)

    def data_offsets(self, txn_id: str) -> Tuple[int, ...]:
        return tuple(self._txn_offsets.get(txn_id, ()))

    def open_transactions(self) -> List[str]:
        """Transactions that wrote here but have no marker, in first-write order."""

        seen: Dict[str, None] = {}
        for record in self._records:
            if record.kind != _DATA:
                continue
            if record.txn_id in self._txn_markers:
                continue
            seen.setdefault(record.txn_id, None)  # type: ignore[arg-type]
        return list(seen)

    def last_stable_offset(self) -> Optional[int]:
        """Offset of the first pending (unmarked) data record, if any.

        ``commit``/``abort`` markers are control records: they do not block.
        A partition with only committed data (or no data) has no LSO limit.
        """

        for record in self._records:
            if record.kind == _DATA and record.txn_id not in self._txn_markers:
                return record.offset
        return None

    def marker_offset(self, txn_id: str, decision: str) -> Optional[int]:
        if self._txn_markers.get(txn_id) != decision:
            return None
        for record in self._records:
            if record.kind == decision and record.txn_id == txn_id:
                return record.offset
        return None

    # --------------------------------------------------------------- writes
    def _locked(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    @staticmethod
    def _unlock(fd: int) -> None:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def append_data(
        self,
        txn_id: str,
        *,
        records: Sequence[Tuple[object, object]],
        fsync: Optional[bool] = None,
    ) -> List[int]:
        """Append ``(key, value)`` records atomically under the writer lock.

        The truncate-before-append repairs any torn tail left by a crash.
        """

        if not records:
            return []
        fsync = self._fsync if fsync is None else fsync
        fd = self._locked()
        try:
            # Another process may have grown the log since our last read.
            self.reload()
            if self._txn_markers.get(txn_id) is not None:
                raise UnknownTransactionError(
                    f"transaction {txn_id} is already "
                    f"{self._txn_markers[txn_id]} in {self.tp}"
                )
            if self._valid_end < self._size():
                truncate_to(self.path, self._valid_end, fsync=fsync)
            start = self.high_watermark
            for key, value in records:
                self._append(
                    {
                        "kind": _DATA,
                        "txn": txn_id,
                        "key": key,
                        "value": value,
                        "ts": time.time(),
                    },
                    fsync=fsync,
                )
            return list(range(start, self.high_watermark))
        finally:
            self._unlock(fd)

    def _size(self) -> int:
        try:
            return self.path.stat().st_size
        except FileNotFoundError:
            return 0

    def _append(self, entry: dict, *, fsync: bool) -> None:
        append_frame(self.path, entry, fsync=fsync)
        self._records.append(
            LogRecord(
                offset=len(self._records),
                kind=entry["kind"],
                txn_id=entry.get("txn"),
                key=entry.get("key"),
                value=entry.get("value"),
                timestamp=entry.get("ts", 0.0),
            )
        )
        self._valid_end = self._size()
        txn_id = entry.get("txn")
        if entry["kind"] in _MARKER_KINDS:
            self._txn_markers[txn_id] = entry["kind"]
        self._txn_offsets.setdefault(txn_id, []).append(len(self._records) - 1)

    def mark(self, txn_id: str, decision: str, *, fsync: Optional[bool] = None) -> bool:
        """Durably write ``decision`` for ``txn_id``.  Returns True if appended.

        Idempotent: repeating the same marker is a no-op.  Conflicting
        decisions raise instead of being silently reordered.
        """

        if decision not in _MARKER_KINDS:
            raise ValueError(f"unknown marker kind {decision!r}")
        fsync = self._fsync if fsync is None else fsync
        fd = self._locked()
        try:
            self.reload()
            existing = self._txn_markers.get(txn_id)
            if existing is not None:
                if existing == decision:
                    return False
                raise InconsistentStateError(
                    f"{self.tp}: transaction {txn_id} already has a "
                    f"{existing} marker; cannot also mark {decision}"
                )
            if self._valid_end < self._size():
                truncate_to(self.path, self._valid_end, fsync=fsync)
            self._append(
                {"kind": decision, "txn": txn_id, "ts": time.time()},
                fsync=fsync,
            )
            return True
        finally:
            self._unlock(fd)


class PartitionLogSet:
    """Lazily opened, process-local view of all partition logs."""

    def __init__(self, root: Path, *, fsync: bool = True) -> None:
        self.root = Path(root)
        self._fsync = fsync
        self._logs: Dict[TopicPartition, PartitionLog] = {}

    def get(self, tp: TopicPartition) -> PartitionLog:
        log = self._logs.get(tp)
        if log is None:
            log = PartitionLog(tp, self.root / tp.topic / f"p{tp.partition}", fsync=self._fsync)
            self._logs[tp] = log
        return log

    def refresh(self) -> None:
        for log in self._logs.values():
            log.reload()

    def known(self) -> List[TopicPartition]:
        return sorted(self._logs)

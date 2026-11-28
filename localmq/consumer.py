"""A read-committed consumer over local partition logs.

Visibility is decided **only** from the partition logs, never from the
coordinator journal.  That is what makes "committed" mean the same thing on
every read path: a record is visible iff its transaction's ``commit`` marker
is durably present in *that partition*.  A transaction the coordinator has
decided but not yet propagated is therefore invisible and blocks the
consumer at the log's last stable offset - the consumer never steps over an
undecided write in its own partition.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set, Tuple

from .errors import ConsumerOffsetError
from .log import PartitionLogSet
from .model import PartitionProgress, Record, TopicPartition


class Consumer:
    def __init__(
        self,
        logs: PartitionLogSet,
        assignments: Sequence[TopicPartition],
        *,
        name: str,
        offsets_path: Optional[Path] = None,
        start: str = "earliest",
        auto_commit: bool = False,
        fsync: bool = True,
    ) -> None:
        if start not in ("earliest",):
            raise ValueError("only start='earliest' is supported")
        self.logs = logs
        self.name = name
        self.assignments = tuple(dict.fromkeys(assignments))
        self.offsets_path = Path(offsets_path) if offsets_path else None
        self.auto_commit = auto_commit
        self._fsync = fsync
        self._positions: Dict[TopicPartition, int] = {}
        self._blocked: Set[TopicPartition] = set()
        self.closed = False
        self._load_offsets()
        for tp in self.assignments:
            self._positions.setdefault(tp, 0)

    # --------------------------------------------------------------- offsets
    def _load_offsets(self) -> None:
        if self.offsets_path is None or not self.offsets_path.exists():
            return
        raw = json.loads(self.offsets_path.read_text("utf-8"))
        saved = raw.get("positions", {})
        for key, value in saved.items():
            topic, _, partition = key.rpartition(":")
            if not topic:
                raise ConsumerOffsetError(f"bad offset key {key!r}")
            tp = TopicPartition(topic, int(partition))
            if not isinstance(value, int) or value < 0:
                raise ConsumerOffsetError(f"bad offset for {key!r}: {value!r}")
            self._positions[tp] = value

    def commit(self) -> None:
        if self.offsets_path is None:
            return
        self.offsets_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "consumer": self.name,
            "positions": {
                tp.key: pos for tp, pos in sorted(self._positions.items())
            },
        }
        tmp = self.offsets_path.with_suffix(self.offsets_path.suffix + ".tmp")
        data = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, data)
            if self._fsync:
                os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.offsets_path)
        if self._fsync:
            dir_fd = os.open(self.offsets_path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)

    def position(self, tp: TopicPartition) -> int:
        self._require_assigned(tp)
        return self._positions[tp]

    def seek(self, tp: TopicPartition, offset: int) -> None:
        self._require_assigned(tp)
        if offset < 0:
            raise ConsumerOffsetError("offset must be >= 0")
        if offset > self.logs.get(tp).high_watermark:
            raise ConsumerOffsetError(
                f"offset {offset} is past the high watermark of {tp}"
            )
        self._positions[tp] = offset
        self._blocked.discard(tp)

    def blocked_partitions(self) -> Tuple[TopicPartition, ...]:
        return tuple(sorted(self._blocked))

    def lso(self, tp: TopicPartition) -> Optional[int]:
        return self.logs.get(tp).last_stable_offset()

    def progress(self) -> List[PartitionProgress]:
        result: List[PartitionProgress] = []
        for tp in self.assignments:
            log = self.logs.get(tp)
            log.reload()
            result.append(
                PartitionProgress(
                    tp=tp,
                    position=self._positions[tp],
                    lso=log.last_stable_offset(),
                    high_watermark=log.high_watermark,
                    blocked=tp in self._blocked,
                    open_txns=tuple(log.open_transactions()),
                )
            )
        return result

    # ------------------------------------------------------------------ read
    def poll(self, max_records: int = 1000) -> List[Record]:
        """Return up to ``max_records`` visible records, never crossing an LSO."""

        if self.closed:
            raise ConsumerOffsetError("consumer is closed")
        if max_records <= 0:
            return []
        out: List[Record] = []
        for tp in self.assignments:
            if len(out) >= max_records:
                break
            log = self.logs.get(tp)
            log.reload()
            pos = self._positions[tp]
            records = log.records
            blocked = False
            while pos < log.high_watermark and len(out) < max_records:
                record = records[pos]
                if record.kind == "data":
                    marker = log.marker_of(record.txn_id)  # whole log, not just prefix
                    if marker == "abort":
                        pos += 1
                        continue
                    if marker is None:
                        blocked = True
                        break
                pos += 1
                if record.kind == "data":
                    out.append(
                        Record(
                            topic=tp.topic,
                            partition=tp.partition,
                            offset=record.offset,
                            key=record.key,
                            value=record.value,
                            txn_id=record.txn_id,
                            timestamp=record.timestamp,
                        )
                    )
            self._positions[tp] = pos
            if blocked:
                self._blocked.add(tp)
            else:
                self._blocked.discard(tp)
        if self.auto_commit:
            self.commit()
        return out

    def poll_all(self) -> List[Record]:
        """Drain each assigned partition, best effort, in offset order."""

        collected: List[Record] = []
        while True:
            batch = self.poll(10_000)
            if not batch:
                return collected
            collected.extend(batch)

    # ---------------------------------------------------------------- misc
    def close(self) -> None:
        if self.auto_commit:
            self.commit()
        self.closed = True

    def _require_assigned(self, tp: TopicPartition) -> None:
        if tp not in self.assignments:
            raise ConsumerOffsetError(f"consumer {self.name} is not assigned {tp}")

    def __enter__(self) -> "Consumer":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            if self.auto_commit:
                self.commit()
        self.closed = True

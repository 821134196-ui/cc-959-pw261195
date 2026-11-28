"""Broker facade: topics, partition logs, transactional producers, recovery.

Layout on disk::

    <root>/
      txn.journal              # coordinator journal: enrollments + decisions
      <topic>/p<n>/partition.log
      <topic>/p<n>/writer.lock
      consumers/<name>.offsets.json

Two writers never share a file: the coordinator owns ``txn.journal`` and each
partition log is written under its own advisory lock.  That is why a
transaction can span topics without a second durable commit point.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from .consumer import Consumer
from .coordinator import Coordinator
from .errors import ConfigurationError, UnknownPartitionError, UnknownTopicError
from .log import PartitionLogSet
from .model import SendResult, TopicPartition, TransactionStatus


class Transaction:
    """Producer-side handle.  One transaction may span many partitions."""

    def __init__(self, broker: "Broker", txn_id: str) -> None:
        self.broker = broker
        self.txn_id = txn_id
        self._sent: List[SendResult] = []

    def send(self, topic: str, partition: int, key, value) -> SendResult:
        self.broker._require_partition(topic, partition)
        tp = TopicPartition(topic, partition)
        # Journal the enrollment before the append: a crash can leave an
        # extra marker, never an untracked partition.
        self.broker.coordinator.enlist(self.txn_id, tp)
        log = self.broker.logs.get(tp)
        offsets = log.append_data(
            self.txn_id, records=[(key, value)], fsync=self.broker.fsync
        )
        result = SendResult(topic, partition, offsets[-1], self.txn_id)
        self._sent.append(result)
        return result

    def send_many(self, topic: str, partition: int, items: Sequence[Tuple[object, object]]) -> List[SendResult]:
        self.broker._require_partition(topic, partition)
        tp = TopicPartition(topic, partition)
        self.broker.coordinator.enlist(self.txn_id, tp)
        log = self.broker.logs.get(tp)
        offsets = log.append_data(self.txn_id, records=items, fsync=self.broker.fsync)
        results = [
            SendResult(topic, partition, offset, self.txn_id) for offset in offsets
        ]
        self._sent.extend(results)
        return results

    @property
    def partitions(self) -> Tuple[TopicPartition, ...]:
        return tuple(dict.fromkeys(r.topic_partition for r in self._sent))

    @property
    def sent(self) -> Tuple[SendResult, ...]:
        return tuple(self._sent)

    def commit(self):
        return self.broker.coordinator.commit(self.txn_id)

    def abort(self):
        return self.broker.coordinator.abort(self.txn_id)


class Producer:
    def __init__(self, broker: "Broker", *, transactional: bool = False) -> None:
        self.broker = broker
        self.transactional = transactional
        self._current: Optional[Transaction] = None

    def begin(self) -> Transaction:
        if not self.transactional:
            raise ConfigurationError("this producer is not transactional")
        if self._current is not None:
            raise ConfigurationError(
                f"transaction {self._current.txn_id} is already open"
            )
        txn_id = f"txn-{uuid.uuid4().hex[:20]}"
        self.broker.coordinator.begin(txn_id)
        self._current = Transaction(self.broker, txn_id)
        return self._current

    def send(self, topic: str, partition: int, key, value, *, keyed_to=None) -> SendResult:
        """Non-transactional send, or move to the ledger inside a transaction.

        Outside a transaction the record is wrapped in its own single-partition
        transaction and committed immediately, so the log format and the
        consumer's visibility rules stay identical for both modes.
        """

        if self._current is not None:
            return self._current.send(topic, partition, key, value)
        if self.transactional:
            raise ConfigurationError("call begin() before send()")
        txn_id = f"auto-{uuid.uuid4().hex[:20]}"
        coord = self.broker.coordinator
        coord.begin(txn_id)
        tp = TopicPartition(topic, partition)
        coord.enlist(txn_id, tp)
        offsets = self.broker.logs.get(tp).append_data(
            txn_id, records=[(key, value)], fsync=self.broker.fsync
        )
        coord.commit(txn_id)
        return SendResult(topic, partition, offsets[-1], txn_id)

    def commit(self):
        if self._current is None:
            raise ConfigurationError("no open transaction")
        txn = self._current
        report = txn.commit()
        self._current = None
        return report

    def abort(self):
        if self._current is None:
            raise ConfigurationError("no open transaction")
        txn = self._current
        report = txn.abort()
        self._current = None
        return report

    def close(self) -> None:
        self._current = None


class Broker:
    def __init__(
        self,
        root: Path,
        *,
        topics: Optional[Dict[str, int]] = None,
        fsync: bool = True,
        coordinator_id: Optional[str] = None,
        auto_recover: bool = False,
    ) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.fsync = fsync
        self._partitions: Dict[str, int] = {}
        self.logs = PartitionLogSet(self.root, fsync=fsync)
        self._load_topics()
        if topics:
            for topic, count in topics.items():
                self.create_topic(topic, count)
        self.journal_path = self.root / "txn.journal"
        self.coordinator = Coordinator(
            self.journal_path,
            self.logs,
            coordinator_id=coordinator_id,
            fsync=fsync,
        )
        if auto_recover:
            # A restarted broker finishes any markers a dead coordinator left
            # behind.  Opt-in so tests and audits can see the intermediate
            # state exactly as it was on disk.
            self.coordinator.recover()

    # ---------------------------------------------------------------- topics
    @property
    def _topics_path(self) -> Path:
        return self.root / "topics.json"

    def _load_topics(self) -> None:
        if self._topics_path.exists():
            raw = json.loads(self._topics_path.read_text("utf-8"))
            self._partitions = {
                str(topic): int(count) for topic, count in raw["topics"].items()
            }

    def _save_topics(self) -> None:
        payload = {"topics": dict(sorted(self._partitions.items()))}
        tmp = self._topics_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), "utf-8")
        tmp.replace(self._topics_path)

    def create_topic(self, topic: str, partitions: int) -> None:
        if not topic or "/" in topic or ":" in topic:
            raise ConfigurationError(f"invalid topic name {topic!r}")
        if partitions < 1:
            raise ConfigurationError("a topic needs at least one partition")
        existing = self._partitions.get(topic)
        if existing is not None:
            if existing != partitions:
                raise ConfigurationError(
                    f"topic {topic} exists with {existing} partition(s)"
                )
            return
        self._partitions[topic] = partitions
        self._save_topics()
        for index in range(partitions):
            self.logs.get(TopicPartition(topic, index))

    def topics(self) -> Dict[str, int]:
        return dict(self._partitions)

    def _require_partition(self, topic: str, partition: int) -> None:
        if topic not in self._partitions:
            raise UnknownTopicError(f"unknown topic {topic!r}")
        if not (0 <= partition < self._partitions[topic]):
            raise UnknownPartitionError(
                f"topic {topic!r} has no partition {partition} "
                f"(count={self._partitions[topic]})"
            )

    # -------------------------------------------------------------- clients
    def producer(self, *, transactional: bool = False) -> Producer:
        return Producer(self, transactional=transactional)

    def consumer(
        self,
        name: str,
        assignments: Sequence[TopicPartition],
        *,
        start: str = "earliest",
        auto_commit: bool = True,
    ) -> Consumer:
        for tp in assignments:
            self._require_partition(tp.topic, tp.partition)
        offsets_path = self.root / "consumers" / f"{name}.offsets.json"
        return Consumer(
            self.logs,
            assignments,
            name=name,
            offsets_path=offsets_path,
            start=start,
            auto_commit=auto_commit,
            fsync=self.fsync,
        )

    # ------------------------------------------------------------- recovery
    def resume_coordinator(self, coordinator_id: Optional[str] = None) -> Coordinator:
        """Replace an exited coordinator and finish its promised markers."""

        coord = Coordinator(
            self.journal_path,
            self.logs,
            coordinator_id=coordinator_id or f"coord-{uuid.uuid4().hex[:8]}",
            fsync=self.fsync,
        )
        coord.recover()
        self.coordinator = coord
        return coord

    def recover(self) -> List:
        return self.coordinator.recover()

    def status(self, txn_id: str) -> TransactionStatus:
        return self.coordinator.status(txn_id)

    def audit(self, txn_id: str):
        """Re-read this transaction from disk, independent of in-memory state."""

        from .audit import audit_transaction

        return audit_transaction(self.root, txn_id)

    def verify(self):
        """Cross-check every partition log against the coordinator journal."""

        from .audit import verify_state

        return verify_state(self.root)

    def logs_of(self, topic: str) -> List[TopicPartition]:
        if topic not in self._partitions:
            raise UnknownTopicError(topic)
        return [TopicPartition(topic, p) for p in range(self._partitions[topic])]

"""Small value objects shared by the broker, coordinator and clients."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Tuple


@dataclass(frozen=True, order=True)
class TopicPartition:
    topic: str
    partition: int

    def __post_init__(self) -> None:
        if not isinstance(self.partition, int) or isinstance(self.partition, bool):
            raise TypeError("partition must be an integer")
        if self.partition < 0:
            raise ValueError("partition must be >= 0")

    @property
    def key(self) -> str:
        return f"{self.topic}:{self.partition}"

    def to_json(self) -> list:
        return [self.topic, self.partition]

    @classmethod
    def from_json(cls, raw: object) -> "TopicPartition":
        if (
            not isinstance(raw, (list, tuple))
            or len(raw) != 2
            or not isinstance(raw[0], str)
            or not isinstance(raw[1], int)
        ):
            raise ValueError(f"invalid topic-partition: {raw!r}")
        return cls(raw[0], raw[1])

    def __str__(self) -> str:
        return self.key


@dataclass(frozen=True)
class LogRecord:
    """A record as stored in a partition log.

    ``kind`` is ``data``, ``commit`` or ``abort``.  Marker records are control
    records and are never returned to a consumer.
    """

    offset: int
    kind: str
    txn_id: Optional[str]
    key: Any
    value: Any
    timestamp: float


@dataclass(frozen=True)
class Record:
    """A data record that is visible to a ``read_committed`` consumer."""

    topic: str
    partition: int
    offset: int
    key: Any
    value: Any
    txn_id: Optional[str]
    timestamp: float

    @property
    def topic_partition(self) -> TopicPartition:
        return TopicPartition(self.topic, self.partition)


@dataclass(frozen=True)
class SendResult:
    topic: str
    partition: int
    offset: int
    txn_id: str

    @property
    def topic_partition(self) -> TopicPartition:
        return TopicPartition(self.topic, self.partition)


@dataclass(frozen=True)
class PartitionMarker:
    """The propagation state of one transaction in one partition."""

    tp: TopicPartition
    decision: Optional[str]
    offset: Optional[int]


@dataclass(frozen=True)
class TransactionStatus:
    txn_id: str
    decision: Optional[str]
    decision_lsn: Optional[int]
    journal_path: str
    enrolled: Tuple[TopicPartition, ...]
    markers: Tuple[PartitionMarker, ...]
    propagation_pending: Tuple[TopicPartition, ...]
    conflicts: Tuple[TopicPartition, ...]
    open: bool

    @property
    def all_propagated(self) -> bool:
        return (
            self.decision is not None
            and not self.propagation_pending
            and not self.conflicts
        )

    @property
    def notified(self) -> Tuple[TopicPartition, ...]:
        if self.decision is None:
            return ()
        return tuple(
            m.tp for m in self.markers if m.decision == self.decision
        )


@dataclass(frozen=True)
class PropagationReport:
    txn_id: str
    decision: str
    decision_lsn: int
    newly_notified: Tuple[TopicPartition, ...]
    already_notified: Tuple[TopicPartition, ...]
    pending: Tuple[TopicPartition, ...]

    @property
    def complete(self) -> bool:
        return not self.pending


@dataclass(frozen=True)
class PartitionProgress:
    tp: TopicPartition
    position: int
    lso: Optional[int]
    high_watermark: int
    blocked: bool
    open_txns: Tuple[str, ...]

"""Independent, read-only inspection of durable state.

Nothing here trusts the in-process ``Coordinator`` or ``Broker`` objects.  It
re-reads ``txn.journal`` and every enrolled partition log from disk, so the
answers are the same ones a separate auditor process (or a restarted broker)
would get.

The central distinction it reports:

* **final decision** - lives in ``txn.journal`` as a ``decision`` frame and is
  immutable from the moment it is framed.  This is the source of truth.
* **propagation**  - a partition carries a copy of that decision only once
  its own ``commit``/``abort`` marker is durable in ``partition.log``.  Until
  then the decision is "still waiting to propagate" for that partition, and
  read-committed consumers in that partition cannot see the transaction's
  records.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from .errors import CorruptLogError
from .framing import read_frames
from .model import Record, TopicPartition

_DECISIONS = ("commit", "abort")


@dataclass(frozen=True)
class JournalEntrySite:
    lsn: int
    kind: str
    txn_id: str
    detail: Dict[str, object]


@dataclass(frozen=True)
class PartitionSite:
    tp: TopicPartition
    log_path: str
    marker: Optional[str]
    marker_offset: Optional[int]
    data_offsets: Tuple[int, ...]
    high_watermark: int
    last_stable_offset: Optional[int]
    status: str  # propagated | awaiting | conflict | undecided | clean

    def describe(self) -> str:
        if self.status == "propagated":
            return (
                f"{self.tp}: propagated  {self.marker} marker at offset "
                f"{self.marker_offset}  ({self.log_path})"
            )
        if self.status == "awaiting":
            where = (
                "no marker yet" if self.marker is None else f"marker={self.marker}"
            )
            return (
                f"{self.tp}: AWAITING PROPAGATION  {where}; "
                f"data at offsets {list(self.data_offsets)}  ({self.log_path})"
            )
        if self.status == "conflict":
            return f"{self.tp}: CONFLICT  marker={self.marker}  ({self.log_path})"
        if self.status == "undecided":
            return (
                f"{self.tp}: UNDECIDED - no final decision yet; data at "
                f"offsets {list(self.data_offsets)}  ({self.log_path})"
            )
        return f"{self.tp}: no records for this transaction  ({self.log_path})"


@dataclass
class AuditReport:
    txn_id: str
    decision: Optional[str]
    decision_lsn: Optional[int]
    journal_path: str
    enrolled: Tuple[TopicPartition, ...]
    partitions: Tuple[PartitionSite, ...]
    journal_entries: Tuple[JournalEntrySite, ...]

    # ---------------------------------------------------------- classification
    @property
    def propagated(self) -> Tuple[PartitionSite, ...]:
        return tuple(p for p in self.partitions if p.status == "propagated")

    @property
    def awaiting(self) -> Tuple[PartitionSite, ...]:
        return tuple(p for p in self.partitions if p.status == "awaiting")

    @property
    def conflicts(self) -> Tuple[PartitionSite, ...]:
        return tuple(p for p in self.partitions if p.status == "conflict")

    @property
    def undecided(self) -> Tuple[PartitionSite, ...]:
        return tuple(p for p in self.partitions if p.status == "undecided")

    @property
    def decision_location(self) -> str:
        if self.decision is None:
            return f"nowhere: {self.journal_path} holds no decision for this txn"
        return (
            f"{self.journal_path} frame LSN {self.decision_lsn} "
            f"(kind=decision, decision={self.decision})"
        )

    # ------------------------------------------------------------------ views
    def to_dict(self) -> dict:
        return {
            "txn_id": self.txn_id,
            "final_decision": self.decision,
            "decision_lsn": self.decision_lsn,
            "decision_location": self.decision_location,
            "journal_path": self.journal_path,
            "enrolled": [tp.key for tp in self.enrolled],
            "awaiting_propagation_at": [p.tp.key for p in self.awaiting],
            "propagated_at": [p.tp.key for p in self.propagated],
            "conflicts_at": [p.tp.key for p in self.conflicts],
            "partitions": [
                {
                    "tp": p.tp.key,
                    "status": p.status,
                    "log_path": p.log_path,
                    "marker": p.marker,
                    "marker_offset": p.marker_offset,
                    "data_offsets": list(p.data_offsets),
                    "high_watermark": p.high_watermark,
                    "last_stable_offset": p.last_stable_offset,
                }
                for p in self.partitions
            ],
            "journal_entries": [
                {
                    "lsn": e.lsn,
                    "kind": e.kind,
                    "txn": e.txn_id,
                    "detail": e.detail,
                }
                for e in self.journal_entries
            ],
        }

    def render(self, visible: Optional[Sequence[Record]] = None) -> str:
        lines: List[str] = []
        lines.append(f"transaction {self.txn_id}")
        if self.decision is None:
            lines.append("  FINAL DECISION: none - transaction is still open")
            lines.append(f"  journal: {self.journal_path} (no decision frame)")
        else:
            lines.append(f"  FINAL DECISION: {self.decision.upper()} (immutable)")
            lines.append(f"  stored at:      {self.decision_location}")
        lines.append(
            "  journal trail:  "
            + ", ".join(f"LSN {e.lsn}={e.kind}" for e in self.journal_entries)
        )
        lines.append("  propagation:")
        for site in self.partitions:
            lines.append(f"    - {site.describe()}")
        n = len(self.partitions)
        if self.decision is None:
            lines.append(
                f"  summary: no decision exists yet; {len(self.undecided)} "
                f"partition(s) hold invisible writes"
            )
        else:
            lines.append(
                f"  summary: the authoritative decision lives in the journal; "
                f"{len(self.propagated)}/{n} partition(s) carry a copy, "
                f"{len(self.awaiting)} still awaiting propagation"
            )
        if visible is not None:
            lines.append(
                "  consumer-visible records right now: "
                + (
                    ", ".join(f"{r.topic}:{r.partition}@{r.offset}" for r in visible)
                    or "(none)"
                )
            )
        return "\n".join(lines)


def _journal_entries(path: Path) -> List[dict]:
    return [entry for entry in read_frames(path) if isinstance(entry, dict)]


def _partition_site(tp: TopicPartition, log_path: Path, decision: Optional[str], txn_id: str) -> PartitionSite:
    entries = read_frames(log_path)
    data_offsets: List[int] = []
    marker: Optional[str] = None
    marker_offset: Optional[int] = None
    first_pending: Optional[int] = None
    for offset, entry in enumerate(entries):
        kind = entry.get("kind")
        if entry.get("txn") != txn_id:
            continue
        if kind == "data":
            data_offsets.append(offset)
        elif kind in _DECISIONS:
            if marker is None:
                marker = kind
                marker_offset = offset
            elif marker != kind:
                marker = "conflict"
    for offset, entry in enumerate(entries):
        if entry.get("kind") == "data" and _marker_for(entries, entry.get("txn")) is None:
            first_pending = offset
            break

    if not data_offsets and marker is None:
        status = "clean"
    elif decision is None:
        status = "undecided"
    elif marker == "conflict":
        status = "conflict"
    elif marker is None:
        status = "awaiting"
    elif marker == decision:
        status = "propagated"
    else:
        status = "conflict"
    return PartitionSite(
        tp=tp,
        log_path=str(log_path),
        marker=marker,
        marker_offset=marker_offset,
        data_offsets=tuple(data_offsets),
        high_watermark=len(entries),
        last_stable_offset=first_pending,
        status=status,
    )


def _marker_for(entries: Sequence[dict], txn_id: Optional[str]) -> Optional[str]:
    if txn_id is None:
        return None
    for entry in entries:
        if entry.get("txn") == txn_id and entry.get("kind") in _DECISIONS:
            return entry.get("kind")
    return None


def _partition_log_path(root: Path, tp: TopicPartition) -> Path:
    return root / tp.topic / f"p{tp.partition}" / "partition.log"


def audit_transaction(root: Path, txn_id: str) -> AuditReport:
    """Reconstruct one transaction's state from durable files only."""

    root = Path(root)
    journal_path = root / "txn.journal"
    entries = _journal_entries(journal_path)

    enrolled: List[TopicPartition] = []
    decision: Optional[str] = None
    decision_lsn: Optional[int] = None
    trail: List[JournalEntrySite] = []
    for lsn, entry in enumerate(entries):
        if entry.get("txn") != txn_id:
            continue
        kind = entry.get("kind")
        trail.append(
            JournalEntrySite(
                lsn=lsn,
                kind=str(kind),
                txn_id=txn_id,
                detail={
                    k: v for k, v in entry.items() if k not in ("txn", "kind", "ts")
                },
            )
        )
        if kind == "prepare":
            for raw in entry.get("enrolled", []):
                tp = TopicPartition.from_json(raw)
                if tp not in enrolled:
                    enrolled.append(tp)
        elif kind == "enroll":
            tp = TopicPartition.from_json(entry["tp"])
            if tp not in enrolled:
                enrolled.append(tp)
        elif kind == "decision":
            value = entry.get("decision")
            if value not in _DECISIONS:
                raise CorruptLogError(f"invalid decision {value!r} at LSN {lsn}")
            if decision is not None and decision != value:
                raise CorruptLogError(
                    f"transaction {txn_id} has conflicting decisions in journal"
                )
            decision = value
            decision_lsn = lsn

    sites = tuple(
        _partition_site(tp, _partition_log_path(root, tp), decision, txn_id)
        for tp in enrolled
    )
    return AuditReport(
        txn_id=txn_id,
        decision=decision,
        decision_lsn=decision_lsn,
        journal_path=str(journal_path),
        enrolled=tuple(enrolled),
        partitions=sites,
        journal_entries=tuple(trail),
    )


# --------------------------------------------------------------------- verify
@dataclass(frozen=True)
class Finding:
    severity: str  # error | warning | info
    code: str
    detail: str

    def __str__(self) -> str:
        return f"[{self.severity}] {self.code}: {self.detail}"


def _topic_partitions(root: Path) -> List[TopicPartition]:
    manifest = root / "topics.json"
    if not manifest.exists():
        return []
    raw = json.loads(manifest.read_text("utf-8"))
    result: List[TopicPartition] = []
    for topic, count in raw.get("topics", {}).items():
        result.extend(TopicPartition(str(topic), p) for p in range(int(count)))
    return result


def verify_state(root: Path) -> List[Finding]:
    """Cross-check every partition log against the coordinator journal.

    Reports contradictions only; a transaction that is decided in the journal
    but not yet marked in some partition is a normal, recoverable state and is
    reported as ``info`` (``pending-propagation``).
    """

    root = Path(root)
    journal_path = root / "txn.journal"
    entries = _journal_entries(journal_path)
    decisions: Dict[str, str] = {}
    enrolled: Dict[str, List[TopicPartition]] = {}
    for entry in entries:
        txn = entry.get("txn")
        if not isinstance(txn, str):
            continue
        kind = entry.get("kind")
        if kind == "decision":
            value = entry.get("decision")
            if value not in _DECISIONS:
                raise CorruptLogError(f"invalid decision {value!r} for {txn}")
            if txn in decisions and decisions[txn] != value:
                raise CorruptLogError(f"conflicting decisions for {txn}")
            decisions[txn] = value
        elif kind in ("prepare", "enroll"):
            raw = entry.get("enrolled") if kind == "prepare" else [entry.get("tp")]
            for item in raw or []:
                tp = TopicPartition.from_json(item)
                enrolled.setdefault(txn, [])
                if tp not in enrolled[txn]:
                    enrolled[txn].append(tp)

    findings: List[Finding] = []
    all_tp = _topic_partitions(root)
    for tp in all_tp:
        path = _partition_log_path(root, tp)
        if not path.exists():
            continue
        partition_entries = read_frames(path)
        markers: Dict[str, str] = {}
        data_txns: Dict[str, List[int]] = {}
        for offset, entry in enumerate(partition_entries):
            txn = entry.get("txn")
            kind = entry.get("kind")
            if not isinstance(txn, str):
                findings.append(
                    Finding("error", "record-without-txn", f"{tp} offset {offset}")
                )
                continue
            if kind in _DECISIONS:
                if txn in markers and markers[txn] != kind:
                    findings.append(
                        Finding(
                            "error",
                            "conflicting-markers",
                            f"{tp} transaction {txn}: {markers[txn]} and {kind}",
                        )
                    )
                markers[txn] = str(kind)
                if txn not in decisions:
                    findings.append(
                        Finding(
                            "error",
                            "marker-without-decision",
                            f"{tp} has a {kind} marker for {txn}, but the "
                            f"journal has no decision",
                        )
                    )
                elif decisions[txn] != kind:
                    findings.append(
                        Finding(
                            "error",
                            "marker-decision-mismatch",
                            f"{tp} marker says {kind}, journal says "
                            f"{decisions[txn]} for {txn}",
                        )
                    )
            elif kind == "data":
                data_txns.setdefault(txn, []).append(offset)
                if txn not in decisions and txn not in enrolled:
                    findings.append(
                        Finding(
                            "error",
                            "write-without-enrollment",
                            f"{tp} offset {offset} belongs to {txn}, which the "
                            f"journal never enrolled",
                        )
                    )
        for txn, offsets in data_txns.items():
            if txn in decisions and txn not in markers:
                findings.append(
                    Finding(
                        "info",
                        "pending-propagation",
                        f"{tp} transaction {txn} is {decisions[txn]} in the "
                        f"journal but has no marker; offsets {offsets} are "
                        f"invisible until it propagates",
                    )
                )
            elif txn not in decisions and txn not in markers:
                findings.append(
                    Finding(
                        "info",
                        "open-transaction",
                        f"{tp} transaction {txn} is undecided; offsets "
                        f"{offsets} block the log at its last stable offset",
                    )
                )
        for txn in markers:
            if txn not in decisions:
                continue
            if txn not in data_txns:
                findings.append(
                    Finding(
                        "info",
                        "marker-without-data",
                        f"{tp} transaction {txn} was enrolled and marked but "
                        f"wrote nothing here (harmless empty enrollment)",
                    )
                )
    for txn, tps in enrolled.items():
        if txn in decisions:
            continue
        for tp in tps:
            findings.append(
                Finding(
                    "info",
                    "open-enrollment",
                    f"transaction {txn} is still open and holds {tp}",
                )
            )
    return findings

"""The transaction coordinator and its durable journal.

The coordinator is the single writer of *final decisions*.  A decision is
durable the instant its ``decision`` frame is appended to ``txn.journal``;
from that point on it can never change.  Telling each partition is a separate
step, recorded by an ``enroll`` entry (intent) and by the partition's own
``commit``/``abort`` marker (fact).

That split is deliberate: the journal is the one place that says what the
outcome *is*; the partition markers are copies that are allowed to lag.  A
coordinator that dies after writing only some markers leaves a recoverable
state, not an ambiguous one - the journal answers every question, and a fresh
coordinator finishes the remaining copies idempotently.
"""

from __future__ import annotations

import fcntl
import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator, List, Optional

from .errors import (
    ConfigurationError,
    CoordinatorExited,
    CoordinatorNotActive,
    InconsistentStateError,
    TransactionAlreadyDecided,
    TransactionNotOpen,
    UnknownTransactionError,
)
from .framing import append_frame, read_frames_with_end, truncate_to
from .log import PartitionLogSet
from .model import PartitionMarker, PropagationReport, TopicPartition, TransactionStatus

_DECISIONS = ("commit", "abort")


class _TxnState:
    __slots__ = ("txn_id", "enrolled", "decision", "decision_lsn", "audit_markers")

    def __init__(self, txn_id: str) -> None:
        self.txn_id = txn_id
        self.enrolled: List[TopicPartition] = []
        self.decision: Optional[str] = None
        self.decision_lsn: Optional[int] = None
        # Marker confirmations this coordinator wrote down.  They are an
        # audit trail, not the source of truth: the partition marker is what
        # counts, because that is what consumers read.
        self.audit_markers: Dict[TopicPartition, str] = {}


class Coordinator:
    def __init__(
        self,
        journal_path: Path,
        logs: PartitionLogSet,
        *,
        coordinator_id: Optional[str] = None,
        fsync: bool = True,
    ) -> None:
        self.journal_path = Path(journal_path)
        self.lock_path = self.journal_path.with_name(self.journal_path.name + ".lock")
        self.logs = logs
        self.coordinator_id = coordinator_id or f"coord-{os.getpid()}"
        self._fsync = fsync
        self._txns: Dict[str, _TxnState] = {}
        self._lsn = 0
        self.alive = True
        self._crash_after: Optional[int] = None
        self._crash_before_decision = False
        self._load()

    # --------------------------------------------------------------- journal
    @contextmanager
    def _journal_lock(self) -> Iterator[None]:
        """Serialise journal access across brokers in the same or other processes.

        Every read-modify-write of the journal happens under this lock, so two
        ``Broker`` objects over one root cannot interleave a decision with the
        reload that validates it.
        """

        self.journal_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def reload(self) -> None:
        with self._journal_lock():
            self._load()

    def _load(self) -> None:
        entries, valid_end = read_frames_with_end(self.journal_path)
        try:
            size = self.journal_path.stat().st_size
        except FileNotFoundError:
            size = 0
        if valid_end < size:
            # Torn tail: a frame that was never completed.  It cannot contain
            # a returned decision, so drop it so the next append starts on a
            # frame boundary.
            truncate_to(self.journal_path, valid_end, fsync=self._fsync)
        self._txns.clear()
        for lsn, entry in enumerate(entries):
            kind = entry.get("kind")
            txn_id = entry.get("txn")
            if not isinstance(txn_id, str) or not txn_id:
                raise InconsistentStateError(
                    f"{self.journal_path}: journal frame {lsn} has no txn id"
                )
            state = self._txns.get(txn_id)
            if state is None:
                state = self._txns[txn_id] = _TxnState(txn_id)
            if kind == "prepare":
                for raw in entry.get("enrolled", []):
                    tp = TopicPartition.from_json(raw)
                    if tp not in state.enrolled:
                        state.enrolled.append(tp)
            elif kind == "enroll":
                tp = TopicPartition.from_json(entry["tp"])
                if tp not in state.enrolled:
                    state.enrolled.append(tp)
            elif kind == "decision":
                decision = entry.get("decision")
                if decision not in _DECISIONS:
                    raise InconsistentStateError(
                        f"{self.journal_path}: invalid decision {decision!r}"
                    )
                if state.decision is not None and state.decision != decision:
                    raise InconsistentStateError(
                        f"{self.journal_path}: transaction {txn_id} has two "
                        f"conflicting decisions ({state.decision}, {decision})"
                    )
                state.decision = decision
                state.decision_lsn = lsn
            elif kind == "marker":
                tp = TopicPartition.from_json(entry["tp"])
                decision = entry.get("decision")
                if decision not in _DECISIONS:
                    raise InconsistentStateError(
                        f"{self.journal_path}: invalid marker decision {decision!r}"
                    )
                previous = state.audit_markers.get(tp)
                if previous is not None and previous != decision:
                    raise InconsistentStateError(
                        f"{self.journal_path}: transaction {txn_id} has "
                        f"conflicting marker records for {tp}"
                    )
                state.audit_markers[tp] = decision
            else:
                raise InconsistentStateError(
                    f"{self.journal_path}: unknown journal record {kind!r}"
                )
        self._lsn = len(entries)

    def _append(self, entry: dict) -> int:
        with self._journal_lock():
            self._load()
            return self._append_unlocked(entry)

    def _append_unlocked(self, entry: dict) -> int:
        entry.setdefault("ts", time.time())
        lsn = self._lsn
        append_frame(self.journal_path, entry, fsync=self._fsync)
        self._lsn += 1
        return lsn

    # ------------------------------------------------------------ lifecycle
    def begin(self, txn_id: str) -> str:
        self._require_alive()
        with self._journal_lock():
            self._load()
            if txn_id in self._txns:
                raise ConfigurationError(f"transaction {txn_id} already exists")
            self._txns[txn_id] = _TxnState(txn_id)
            self._append_unlocked({"kind": "prepare", "txn": txn_id, "enrolled": []})
        return txn_id

    def enlist(self, txn_id: str, tp: TopicPartition) -> None:
        """Record the intent to notify ``tp`` *before* any data is written.

        Enrollment is journaled first so a crash between the journal and the
        partition append can never hide a partition from recovery.  The cost
        is a possible enrollment with no data, whose marker is a harmless
        no-op.
        """

        self._require_alive()
        with self._journal_lock():
            self._load()
            state = self._require_open(txn_id)
            if tp in state.enrolled:
                return
            self._append_unlocked(
                {"kind": "enroll", "txn": txn_id, "tp": tp.to_json()}
            )
            state.enrolled.append(tp)

    # ------------------------------------------------------------ decisions
    def commit(self, txn_id: str) -> PropagationReport:
        return self._decide(txn_id, "commit")

    def abort(self, txn_id: str) -> PropagationReport:
        return self._decide(txn_id, "abort")

    def _decide(self, txn_id: str, decision: str) -> PropagationReport:
        self._require_alive()
        with self._journal_lock():
            self._load()
            state = self._txns.get(txn_id)
            if state is None:
                raise UnknownTransactionError(f"unknown transaction {txn_id}")
            if state.decision is not None:
                if state.decision != decision:
                    raise TransactionAlreadyDecided(txn_id, state.decision, decision)
                # Same decision again: an idempotent retry.  Finish any copies
                # that are still missing instead of rejecting outright.
                return self._propagate(state, locked=True)
            if self._crash_before_decision:
                # Exit *before* the decision frame is fsynced: nothing is final,
                # the transaction stays open, and its writes remain invisible.
                self._crash_before_decision = False
                self.alive = False
                raise CoordinatorExited(self.coordinator_id, txn_id, None, ())
            state.decision = decision
            state.decision_lsn = self._append_unlocked(
                {"kind": "decision", "txn": txn_id, "decision": decision}
            )
            return self._propagate(state, locked=True)

    def _propagate(self, state: _TxnState, *, locked: bool = False) -> PropagationReport:
        if not locked:
            with self._journal_lock():
                self._load()
                fresh = self._txns.get(state.txn_id)
                if fresh is None:
                    raise UnknownTransactionError(
                        f"unknown transaction {state.txn_id}"
                    )
                return self._propagate(fresh, locked=True)
        assert state.decision is not None
        decision = state.decision
        already = [
            tp for tp in state.enrolled if self._log_marker(tp, state.txn_id) == decision
        ]
        todo = [tp for tp in state.enrolled if tp not in already]

        limit = self._crash_after
        self._crash_after = None

        notified: List[TopicPartition] = []
        for tp in todo:
            if limit is not None and len(notified) >= limit:
                self.alive = False
                raise CoordinatorExited(
                    self.coordinator_id, state.txn_id, decision, notified
                )
            log = self.logs.get(tp)
            if log.mark(state.txn_id, decision, fsync=self._fsync):
                self._append_unlocked(
                    {
                        "kind": "marker",
                        "txn": state.txn_id,
                        "tp": tp.to_json(),
                        "decision": decision,
                    }
                )
                state.audit_markers[tp] = decision
            notified.append(tp)

        return PropagationReport(
            txn_id=state.txn_id,
            decision=decision,
            decision_lsn=state.decision_lsn if state.decision_lsn is not None else -1,
            newly_notified=tuple(notified),
            already_notified=tuple(already),
            pending=(),
        )

    def _log_marker(self, tp: TopicPartition, txn_id: str) -> Optional[str]:
        log_decision = self.logs.get(tp).marker_of(txn_id)
        audit = self._txns[txn_id].audit_markers.get(tp)
        if audit and log_decision and audit != log_decision:
            raise InconsistentStateError(
                f"transaction {txn_id} at {tp}: journal audit says {audit}, "
                f"partition marker says {log_decision}"
            )
        return log_decision

    # ------------------------------------------------------------- crash sim
    def crash_before_deciding(self) -> None:
        """Next ``commit``/``abort`` exits before its decision is journaled."""

        self._crash_before_decision = True

    def crash_after_partial_propagation(self, partitions: int) -> None:
        """Next decision durably commits, then only ``partitions`` markers land.

        ``partitions`` counts *partition markers written in the decision call*.
        The coordinator exits immediately afterwards; a later coordinator
        finishes the rest from the journal.
        """

        if partitions < 0:
            raise ValueError("partitions must be >= 0")
        self._crash_after = partitions

    # -------------------------------------------------------------- queries
    def status(self, txn_id: str) -> TransactionStatus:
        self.reload()
        self.logs.refresh()
        state = self._txns.get(txn_id)
        if state is None:
            raise UnknownTransactionError(f"unknown transaction {txn_id}")
        markers: List[PartitionMarker] = []
        conflicts: List[TopicPartition] = []
        pending: List[TopicPartition] = []
        if state.decision is not None:
            for tp in state.enrolled:
                log = self.logs.get(tp)
                log_decision = log.marker_of(txn_id)
                markers.append(
                    PartitionMarker(
                        tp=tp,
                        decision=log_decision,
                        offset=(
                            log.marker_offset(txn_id, log_decision)
                            if log_decision
                            else None
                        ),
                    )
                )
                if log_decision is None:
                    pending.append(tp)
                elif log_decision != state.decision:
                    conflicts.append(tp)
        return TransactionStatus(
            txn_id=txn_id,
            decision=state.decision,
            decision_lsn=state.decision_lsn,
            journal_path=str(self.journal_path),
            enrolled=tuple(state.enrolled),
            markers=tuple(markers),
            propagation_pending=tuple(pending),
            conflicts=tuple(conflicts),
            open=state.decision is None,
        )

    def transaction_ids(self) -> List[str]:
        return list(self._txns)

    def open_transactions(self) -> List[str]:
        return [t for t, s in self._txns.items() if s.decision is None]

    def recover(self) -> List[PropagationReport]:
        """Finish promised markers for every decided transaction.

        Safe and idempotent; this is what a new coordinator does on startup.
        It never invents a decision - only repeats one already in the journal.
        """

        reports: List[PropagationReport] = []
        self.reload()
        self.logs.refresh()
        for txn_id in [
            t for t, s in self._txns.items() if s.decision is not None
        ]:
            state = self._txns[txn_id]
            missing = [
                tp
                for tp in state.enrolled
                if self.logs.get(tp).marker_of(txn_id) != state.decision
            ]
            if missing:
                reports.append(self._propagate(state))
        return reports

    # -------------------------------------------------------------- guards
    def _require_open(self, txn_id: str) -> _TxnState:
        self._require_alive()
        state = self._txns.get(txn_id)
        if state is None:
            raise UnknownTransactionError(f"unknown transaction {txn_id}")
        if state.decision is not None:
            raise TransactionNotOpen(txn_id, state.decision)
        return state

    def _require_alive(self) -> None:
        if not self.alive:
            raise CoordinatorNotActive(self.coordinator_id)

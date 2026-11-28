"""Exception hierarchy for localmq."""

from __future__ import annotations

from typing import Optional, Sequence


class LocalMQError(Exception):
    """Base class for every localmq error."""


class ConfigurationError(LocalMQError):
    """Invalid broker / topic / consumer configuration."""


class UnknownTopicError(LocalMQError):
    pass


class UnknownPartitionError(LocalMQError):
    pass


class UnknownTransactionError(LocalMQError):
    pass


class CorruptLogError(LocalMQError):
    """A durable log contains a complete frame that cannot be trusted."""


class TransactionError(LocalMQError):
    pass


class TransactionAlreadyDecided(TransactionError):
    """A transaction already carries an immutable final decision."""

    def __init__(self, txn_id: str, existing: str, requested: str) -> None:
        self.txn_id = txn_id
        self.existing = existing
        self.requested = requested
        super().__init__(
            f"transaction {txn_id} already decided {existing.upper()}; "
            f"refusing to change it to {requested.upper()}"
        )


class TransactionNotOpen(TransactionError):
    def __init__(self, txn_id: str, decision: Optional[str]) -> None:
        self.txn_id = txn_id
        self.decision = decision
        state = decision.upper() if decision else "not open"
        super().__init__(f"transaction {txn_id} is not open ({state})")


class CoordinatorExited(TransactionError):
    """Models the coordinator process dying at a durable-write boundary.

    The final decision (if ``decision`` is set) is already fsynced in the
    coordinator journal.  Only some partition markers may have been written.
    A fresh coordinator can safely resume from the journal.
    """

    def __init__(
        self,
        coordinator_id: str,
        txn_id: str,
        decision: Optional[str],
        notified: Sequence[object],
    ) -> None:
        self.coordinator_id = coordinator_id
        self.txn_id = txn_id
        self.decision = decision
        self.notified = tuple(notified)
        super().__init__(
            f"coordinator {coordinator_id} exited while handling {txn_id}; "
            f"decision={decision!r}, notified={len(self.notified)} partition(s)"
        )


class ConsumerError(LocalMQError):
    pass


class ConsumerOffsetError(ConsumerError):
    pass


class InconsistentStateError(LocalMQError):
    """Durable state contradicts itself (e.g. conflicting markers)."""


class CoordinatorNotActive(TransactionError):
    """A coordinator instance that exited (or was replaced) tried to act."""

    def __init__(self, coordinator_id: str) -> None:
        self.coordinator_id = coordinator_id
        super().__init__(
            f"coordinator {coordinator_id} is no longer active; open a new "
            f"one against the same journal to resume"
        )

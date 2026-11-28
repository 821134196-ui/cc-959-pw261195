"""Child process used by the crash tests.

Writes a cross-topic transaction, durably journals a decision with only a
strict prefix of the partition markers, then terminates the process without
any cleanup.  Everything the parent later observes must come from the files.

Usage: python3 child_crash.py <root> <mode> <txn-file>

mode = commit-one | commit-none | abort-one | before-deciding
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from localmq import Broker  # noqa: E402
from localmq.errors import CoordinatorExited  # noqa: E402


def main() -> int:
    root = Path(sys.argv[1])
    mode = sys.argv[2]
    txn_file = Path(sys.argv[3])

    broker = Broker(root)
    broker.create_topic("orders", 2)
    broker.create_topic("audit", 1)

    tx = broker.producer(transactional=True).begin()
    tx.send("orders", 0, "o1", {"n": 1})
    tx.send("audit", 0, "o1", {"event": "created"})
    tx.send("orders", 1, "o2", {"n": 2})
    txn_file.write_text(tx.txn_id, "utf-8")

    if mode == "before-deciding":
        broker.coordinator.crash_before_deciding()
        action = tx.commit
    elif mode == "commit-none":
        broker.coordinator.crash_after_partial_propagation(0)
        action = tx.commit
    elif mode == "commit-one":
        broker.coordinator.crash_after_partial_propagation(1)
        action = tx.commit
    elif mode == "abort-one":
        broker.coordinator.crash_after_partial_propagation(1)
        action = tx.abort
    else:
        raise SystemExit(f"unknown mode {mode}")

    try:
        action()
    except CoordinatorExited:
        os._exit(7)  # simulate the process dying; NO cleanup, NO flush
    raise SystemExit("expected the coordinator to exit")


if __name__ == "__main__":
    sys.exit(main())

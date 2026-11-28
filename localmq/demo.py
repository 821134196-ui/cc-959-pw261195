"""Scenario: the coordinator exits after notifying only some partitions.

    python3 -m localmq.demo [root]

The script prints, in order:

1. the writes before any decision (invisible to readers),
2. the coordinator exiting with only one of three partition markers written,
3. the ground truth read back from disk - where the final decision lives and
   which partitions are still waiting for it,
4. two read-committed reads by the same consumer name, one before reconnecting
   and one after, showing which records became visible and why,
5. a repeated commit (idempotent) and a rejected abort (decision immutable),
6. an independent cross-check of every file.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

from .audit import audit_transaction, verify_state
from .broker import Broker
from .errors import CoordinatorExited, TransactionAlreadyDecided


def main(root: Path | None = None) -> int:
    root = Path(root or Path(__file__).resolve().parent.parent / ".localmq-demo")
    if root.exists():
        shutil.rmtree(root)

    broker = Broker(root)
    broker.create_topic("orders", 2)
    broker.create_topic("audit", 2)

    producer = broker.producer(transactional=True)
    tx = producer.begin()
    tx.send("orders", 0, "order-1", {"amount": 42})
    tx.send("audit", 0, "order-1", {"event": "created"})
    tx.send("orders", 1, "order-2", {"amount": 7})
    txn_id = tx.txn_id

    assignments = broker.logs_of("orders") + broker.logs_of("audit")
    consumer = broker.consumer("reconnect-demo", assignments)

    print("=" * 78)
    print("STEP 1  write across topics, no decision yet")
    print(audit_transaction(root, txn_id).render(consumer.poll_all()))

    # Durably journal COMMIT, then die after writing one partition marker.
    broker.coordinator.crash_after_partial_propagation(1)
    print("\n" + "=" * 78)
    print("STEP 2  coordinator exits mid-propagation")
    try:
        tx.commit()
    except CoordinatorExited as exc:
        print(f"  {exc}")

    print("\n" + "=" * 78)
    print("STEP 3  ground truth from disk (journal + partition logs only)")
    report = audit_transaction(root, txn_id)
    print(report.render())
    print("\n  where the final decision is stored:")
    print(f"    {report.decision_location}")
    print("  where it is still waiting to propagate:")
    for site in report.awaiting:
        print(f"    {site.tp}  ({site.log_path})")

    print("\n" + "=" * 78)
    print("STEP 4  read-committed read BEFORE reconnecting")
    before = consumer.poll_all()
    print("  records visible:", _fmt(before))
    for progress in consumer.progress():
        print(
            f"  {progress.tp}: position={progress.position} "
            f"lso={progress.lso} hw={progress.high_watermark} "
            f"blocked={progress.blocked} open={list(progress.open_txns)}"
        )

    # Fresh process would do exactly this: new Broker over the same root.
    # auto_recover reads the journal and finishes missing markers.
    broker2 = Broker(root, auto_recover=True)
    consumer2 = broker2.consumer("reconnect-demo", assignments)

    print("\n" + "=" * 78)
    print("STEP 5  same consumer name, reconnected (offsets reloaded from disk)")
    after = consumer2.poll_all()
    print("  new records visible since reconnect:", _fmt(after))
    everything = list(before) + list(after)
    print("  total visible to this consumer:", _fmt(everything))
    print("\n  state after recovery:")
    print(audit_transaction(root, txn_id).render(everything))

    print("\n" + "=" * 78)
    print("STEP 6  repeat the decision")
    retry = broker2.coordinator.commit(txn_id)
    print(
        f"  commit again -> decision={retry.decision} "
        f"newly_notified={list(retry.newly_notified)} "
        f"already_notified={list(retry.already_notified)}"
    )
    try:
        broker2.coordinator.abort(txn_id)
    except TransactionAlreadyDecided as exc:
        print(f"  abort after commit -> {exc}")

    print("\n" + "=" * 78)
    print("STEP 7  independent verification of every file")
    findings = verify_state(root)
    for finding in findings:
        print(f"  {finding}")
    errors = [f for f in findings if f.severity == "error"]
    print(f"\n  {len(errors)} error(s)")
    return 0 if not errors else 1


def _fmt(records) -> str:
    if not records:
        return "(none - nothing is committed and visible)"
    return ", ".join(
        f"{r.topic}:{r.partition}@{r.offset}={r.value}" for r in records
    )


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]) if len(sys.argv) > 1 else None))

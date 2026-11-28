import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from localmq import (  # noqa: E402
    Broker,
    TopicPartition,
)
from localmq.audit import audit_transaction, verify_state  # noqa: E402
from localmq.errors import (  # noqa: E402
    CoordinatorExited,
    CoordinatorNotActive,
    InconsistentStateError,
    TransactionAlreadyDecided,
    TransactionNotOpen,
    UnknownPartitionError,
    UnknownTopicError,
)

TP = TopicPartition


class BrokerCase(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="localmq-test-"))
        self.broker = Broker(self.root)
        self.broker.create_topic("orders", 2)
        self.broker.create_topic("audit", 1)

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    # helpers -----------------------------------------------------------
    def assignments(self):
        return self.broker.logs_of("orders") + self.broker.logs_of("audit")

    def visible(self, name="c"):
        return self.broker.consumer(name, self.assignments()).poll_all()

    def write_txn(self, commit=True):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        tx.send("orders", 1, "o2", {"n": 2})
        if commit:
            tx.commit()
        else:
            tx.abort()
        return tx


class CrossTopicWriteTests(BrokerCase):
    def test_nothing_visible_before_decision(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        self.assertEqual(self.visible(), [])
        report = audit_transaction(self.root, tx.txn_id)
        self.assertIsNone(report.decision)
        self.assertEqual(len(report.undecided), 2)

    def test_commit_makes_all_partitions_visible_at_once(self):
        tx = self.write_txn(commit=True)
        records = self.visible()
        self.assertEqual(
            {(r.topic, r.partition, r.value["n"] if "n" in r.value else r.value["event"]) for r in records},
            {("orders", 0, 1), ("audit", 0, "created"), ("orders", 1, 2)},
        )
        self.assertTrue(all(r.txn_id == tx.txn_id for r in records))
        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.decision, "commit")
        self.assertEqual(len(report.propagated), 3)
        self.assertEqual(report.awaiting, ())

    def test_abort_hides_everything_and_does_not_block(self):
        tx = self.write_txn(commit=False)
        self.assertEqual(self.visible(), [])
        # An aborted transaction must not pin the log: a later commit is
        # readable even though the aborted records precede it.
        producer = self.broker.producer(transactional=True)
        later = producer.begin()
        later.send("orders", 0, "o9", {"n": 9})
        later.commit()
        records = self.visible()
        self.assertEqual([r.value for r in records], [{"n": 9}])
        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.decision, "abort")
        self.assertEqual(len(report.propagated), 3)

    def test_second_partition_of_same_topic_is_distinct(self):
        tx = self.broker.producer(transactional=True).begin()
        tx.send("orders", 0, "a", 1)
        tx.send("orders", 1, "b", 2)
        tx.commit()
        by_partition = {(r.topic, r.partition): r.value for r in self.visible()}
        self.assertEqual(by_partition, {("orders", 0): 1, ("orders", 1): 2})

    def test_unknown_topic_and_partition(self):
        tx = self.broker.producer(transactional=True).begin()
        with self.assertRaises(UnknownTopicError):
            tx.send("nope", 0, "k", "v")
        with self.assertRaises(UnknownPartitionError):
            tx.send("orders", 5, "k", "v")

    def test_auto_commit_producer_path(self):
        result = self.broker.producer().send("orders", 0, "k", {"plain": True})
        self.assertTrue(result.offset >= 0)
        self.assertEqual([r.value for r in self.visible()], [{"plain": True}])

    def test_send_many_is_one_transaction_and_one_batch(self):
        tx = self.broker.producer(transactional=True).begin()
        tx.send_many("orders", 0, [("a", 1), ("b", 2), ("c", 3)])
        tx.commit()
        records = [r for r in self.visible() if r.topic_partition == TP("orders", 0)]
        self.assertEqual([r.value for r in records], [1, 2, 3])


class ReadCommittedTests(BrokerCase):
    def test_open_transaction_blocks_only_its_partition(self):
        blocker = self.broker.producer(transactional=True).begin()
        blocker.send("orders", 0, "block", {"pending": True})
        other = self.broker.producer(transactional=True).begin()
        other.send("orders", 1, "free", {"ok": True})
        other.commit()

        consumer = self.broker.consumer("rc", self.assignments())
        records = consumer.poll_all()
        self.assertEqual([(r.partition, r.value) for r in records], [(1, {"ok": True})])
        progress = {p.tp: p for p in consumer.progress()}
        self.assertTrue(progress[TP("orders", 0)].blocked)
        self.assertEqual(progress[TP("orders", 0)].lso, 0)
        self.assertFalse(progress[TP("orders", 1)].blocked)
        self.assertIsNone(progress[TP("orders", 1)].lso)

    def test_consumer_never_skips_over_unresolved_write(self):
        first = self.broker.producer(transactional=True).begin()
        first.send("orders", 0, "a", "first")
        first.commit()

        stuck = self.broker.producer(transactional=True).begin()
        stuck.send("orders", 0, "b", "stuck")

        later = self.broker.producer(transactional=True).begin()
        later.send("orders", 0, "c", "later")
        later.commit()

        consumer = self.broker.consumer("rc2", [TP("orders", 0)])
        visible = consumer.poll_all()
        # "later" is committed but sits behind the undecided "stuck" record.
        self.assertEqual([r.value for r in visible], ["first"])
        tp = TP("orders", 0)
        # The position rests exactly on the first unresolved record.
        self.assertEqual(consumer.position(tp), consumer.lso(tp))
        self.assertIn(tp, consumer.blocked_partitions())

        stuck.commit()
        more = consumer.poll_all()
        self.assertEqual([r.value for r in more], ["stuck", "later"])

    def test_offsets_survive_reconnect(self):
        self.write_txn()
        first = self.broker.consumer("resume", self.assignments())
        first_records = first.poll_all()
        self.assertEqual(len(first_records), 3)

        reopened = Broker(self.root)
        second = reopened.consumer("resume", self.assignments())
        self.assertEqual(second.poll_all(), [])
        for tp in self.assignments():
            self.assertEqual(
                second.position(tp),
                first.position(tp),
            )

    def test_uncommitted_writes_stay_invisible_after_reopen(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})

        reopened = Broker(self.root)
        consumer = reopened.consumer("after-reopen", self.assignments())
        self.assertEqual(consumer.poll_all(), [])
        self.assertTrue(all(p.blocked for p in consumer.progress() if p.high_watermark))

    def test_consumer_seek_and_bounds(self):
        self.write_txn()
        consumer = self.broker.consumer("seek", [TP("orders", 0)])
        consumer.poll_all()
        consumer.seek(TP("orders", 0), 0)
        self.assertEqual(len(consumer.poll_all()), 1)


class CoordinatorCrashTests(BrokerCase):
    def test_partial_notification_leaves_journal_decided(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        tx.send("orders", 1, "o2", {"n": 2})
        self.broker.coordinator.crash_after_partial_propagation(1)
        with self.assertRaises(CoordinatorExited) as ctx:
            tx.commit()
        self.assertEqual(ctx.exception.decision, "commit")
        self.assertEqual(len(ctx.exception.notified), 1)

        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.decision, "commit")
        self.assertIsNotNone(report.decision_lsn)
        self.assertEqual(len(report.propagated), 1)
        self.assertEqual(len(report.awaiting), 2)
        self.assertIn(str(self.root / "txn.journal"), report.decision_location)

        # The dead coordinator cannot be reused.
        with self.assertRaises(CoordinatorNotActive):
            tx.commit()

    def test_partial_notification_visible_set_before_and_after_reconnect(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        tx.send("orders", 1, "o2", {"n": 2})
        txn_id = tx.txn_id
        self.broker.coordinator.crash_after_partial_propagation(1)
        with self.assertRaises(CoordinatorExited):
            tx.commit()

        assignments = self.assignments()
        consumer = self.broker.consumer("crash-demo", assignments)
        before = consumer.poll_all()
        self.assertEqual([(r.topic, r.partition, r.value) for r in before],
                         [("orders", 0, {"n": 1})])

        reopened = Broker(self.root, auto_recover=True)
        consumer2 = reopened.consumer("crash-demo", assignments)
        after = consumer2.poll_all()
        self.assertEqual(
            [(r.topic, r.partition) for r in after],
            [("orders", 1), ("audit", 0)],
        )

        report = audit_transaction(self.root, txn_id)
        self.assertEqual(report.awaiting, ())
        self.assertEqual(len(report.propagated), 3)
        errors = [f for f in verify_state(self.root) if f.severity == "error"]
        self.assertEqual(errors, [])

    def test_resume_without_auto_recover_then_finish(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        self.broker.coordinator.crash_after_partial_propagation(0)
        with self.assertRaises(CoordinatorExited):
            tx.commit()

        reopened = Broker(self.root)  # does NOT auto-recover
        self.assertEqual(len(audit_transaction(self.root, tx.txn_id).awaiting), 2)
        reopened.coordinator.recover()
        self.assertEqual(len(audit_transaction(self.root, tx.txn_id).awaiting), 0)
        self.assertEqual(len(reopened.consumer("r", self.assignments()).poll_all()), 2)

    def test_repeating_commit_is_idempotent(self):
        tx = self.write_txn(commit=True)
        before_log = (self.root / "orders" / "p0" / "partition.log").read_bytes()
        report = self.broker.coordinator.commit(tx.txn_id)
        self.assertEqual(report.newly_notified, ())
        self.assertEqual(len(report.already_notified), 3)
        after_log = (self.root / "orders" / "p0" / "partition.log").read_bytes()
        self.assertEqual(before_log, after_log)

    def test_abort_after_commit_is_rejected(self):
        tx = self.write_txn(commit=True)
        with self.assertRaises(TransactionAlreadyDecided):
            self.broker.coordinator.abort(tx.txn_id)
        self.assertEqual(audit_transaction(self.root, tx.txn_id).decision, "commit")

    def test_crash_before_decision_leaves_transaction_open(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        self.broker.coordinator.crash_before_deciding()
        with self.assertRaises(CoordinatorExited) as ctx:
            tx.commit()
        self.assertIsNone(ctx.exception.decision)

        reopened = Broker(self.root)
        report = audit_transaction(self.root, tx.txn_id)
        self.assertIsNone(report.decision)
        self.assertEqual(report.awaiting, ())
        self.assertEqual(len(report.undecided), 1)
        self.assertEqual(reopened.consumer("x", self.assignments()).poll_all(), [])

        # A fresh coordinator may still decide it either way.
        reopened.coordinator.commit(tx.txn_id)
        self.assertEqual(len(reopened.consumer("x", self.assignments()).poll_all()), 1)

    def test_recover_only_repeats_journal_decisions(self):
        producer = self.broker.producer(transactional=True)
        open_tx = producer.begin()
        open_tx.send("orders", 0, "open", 1)
        reports = self.broker.coordinator.recover()
        self.assertEqual(reports, [])
        self.assertIsNone(audit_transaction(self.root, open_tx.txn_id).decision)


class SubprocessCrashTests(unittest.TestCase):
    """The coordinator is killed with os._exit; no Python cleanup runs."""

    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="localmq-crash-"))
        self.txn_file = self.root / "txn-id.txt"
        self.child = Path(__file__).with_name("child_crash.py")

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def run_child(self, mode):
        proc = subprocess.run(
            [sys.executable, str(self.child), str(self.root), mode, str(self.txn_file)],
            cwd=str(Path(__file__).resolve().parent.parent),
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            proc.returncode,
            7,
            f"child did not crash as expected: {proc.returncode}\n{proc.stdout}\n{proc.stderr}",
        )
        return self.txn_file.read_text("utf-8")

    def test_commit_one_partition_then_die(self):
        txn_id = self.run_child("commit-one")
        report = audit_transaction(self.root, txn_id)
        self.assertEqual(report.decision, "commit")
        self.assertEqual(len(report.propagated), 1)
        self.assertEqual(len(report.awaiting), 2)
        errors = [f for f in verify_state(self.root) if f.severity == "error"]
        self.assertEqual(errors, [])
        pending = [f for f in verify_state(self.root) if f.code == "pending-propagation"]
        self.assertEqual(len(pending), 2)

        broker = Broker(self.root, auto_recover=True)
        records = broker.consumer("sub", broker.logs_of("orders") + broker.logs_of("audit")).poll_all()
        self.assertEqual(len(records), 3)
        self.assertEqual(audit_transaction(self.root, txn_id).awaiting, ())

    def test_commit_none_then_die(self):
        txn_id = self.run_child("commit-none")
        report = audit_transaction(self.root, txn_id)
        self.assertEqual(report.decision, "commit")
        self.assertEqual(len(report.awaiting), 3)
        broker = Broker(self.root)
        self.assertEqual(
            broker.consumer("sub", broker.logs_of("orders") + broker.logs_of("audit")).poll_all(),
            [],
        )
        broker.resume_coordinator()
        records = broker.consumer("sub2", broker.logs_of("orders") + broker.logs_of("audit")).poll_all()
        self.assertEqual(len(records), 3)

    def test_abort_one_partition_then_die(self):
        txn_id = self.run_child("abort-one")
        report = audit_transaction(self.root, txn_id)
        self.assertEqual(report.decision, "abort")
        self.assertEqual(len(report.awaiting), 2)
        broker = Broker(self.root, auto_recover=True)
        self.assertEqual(
            broker.consumer("sub", broker.logs_of("orders") + broker.logs_of("audit")).poll_all(),
            [],
        )

    def test_before_decision_then_die(self):
        txn_id = self.run_child("before-deciding")
        report = audit_transaction(self.root, txn_id)
        self.assertIsNone(report.decision)
        self.assertEqual(len(report.undecided), 3)
        broker = Broker(self.root)
        self.assertEqual(
            broker.consumer("sub", broker.logs_of("orders") + broker.logs_of("audit")).poll_all(),
            [],
        )


class DurabilityTests(BrokerCase):
    def test_torn_journal_tail_is_discarded_and_decision_survives(self):
        tx = self.write_txn(commit=True)
        journal = self.root / "txn.journal"
        with journal.open("ab") as handle:
            handle.write(b"deadbeef {\"kind\":\"decision\",\"txn\":\"torn")
        reopened = Broker(self.root)
        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.decision, "commit")
        self.assertEqual(len(reopened.consumer("t", self.assignments()).poll_all()), 3)
        # The journal can still be appended to after repair.
        reopened.coordinator.commit(tx.txn_id)
        with journal.open("ab") as handle:
            pass
        self.assertEqual(audit_transaction(self.root, tx.txn_id).decision, "commit")

    def test_torn_partition_tail_does_not_hide_records(self):
        tx = self.write_txn(commit=True)
        log = self.root / "orders" / "p0" / "partition.log"
        with log.open("ab") as handle:
            handle.write(b"cafebabe {\"kind\":\"data\",\"txn\"")
        reopened = Broker(self.root)
        records = reopened.consumer("t2", self.assignments()).poll_all()
        self.assertEqual(len(records), 3)
        # A new write repairs the tail rather than appending after garbage.
        producer = reopened.producer(transactional=True)
        nxt = producer.begin()
        nxt.send("orders", 0, "k", "after-torn")
        nxt.commit()
        self.assertEqual(len(reopened.consumer("t3", self.assignments()).poll_all()), 4)

    def test_corrupt_complete_frame_is_reported(self):
        self.write_txn(commit=True)
        log = self.root / "orders" / "p0" / "partition.log"
        data = bytearray(log.read_bytes())
        data[9] ^= 0xFF  # flip a byte in the first frame's JSON body
        log.write_bytes(bytes(data))
        reopened = Broker(self.root)
        with self.assertRaises(Exception):
            reopened.consumer("corrupt", [TP("orders", 0)], auto_commit=False).poll_all()

    def test_conflicting_marker_is_rejected(self):
        from localmq.log import PartitionLog

        tp = TP("orders", 0)
        log = PartitionLog(tp, self.root / "orders" / "p0")
        log.mark("txn-x", "commit")
        with self.assertRaises(InconsistentStateError):
            log.mark("txn-x", "abort")

    def test_partition_log_is_append_only_and_offsets_stable(self):
        tx = self.write_txn(commit=True)
        log_path = self.root / "orders" / "p0" / "partition.log"
        first = log_path.read_bytes()
        self.broker.coordinator.recover()
        self.assertEqual(first, log_path.read_bytes())
        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.partitions[0].data_offsets, (0,))


class AuditTests(BrokerCase):
    def test_audit_points_at_journal_and_awaiting_partitions(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "a", 1)
        tx.send("audit", 0, "b", 2)
        self.broker.coordinator.crash_after_partial_propagation(1)
        with self.assertRaises(CoordinatorExited):
            tx.commit()

        report = audit_transaction(self.root, tx.txn_id)
        self.assertIn("txn.journal", report.decision_location)
        self.assertIn("LSN", report.decision_location)
        self.assertEqual([site.tp for site in report.awaiting], [TP("audit", 0)])
        self.assertEqual([site.tp for site in report.propagated], [TP("orders", 0)])
        payload = report.to_dict()
        self.assertEqual(payload["final_decision"], "commit")
        self.assertEqual(payload["awaiting_propagation_at"], ["audit:0"])
        rendered = report.render()
        self.assertIn("FINAL DECISION: COMMIT", rendered)
        self.assertIn("AWAITING PROPAGATION", rendered)

    def test_verify_state_is_clean_after_normal_run(self):
        self.write_txn(commit=True)
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 1, "pending", 1)
        findings = verify_state(self.root)
        codes = {f.code for f in findings}
        self.assertIn("open-transaction", codes)
        self.assertFalse([f for f in findings if f.severity == "error"])

    def test_verify_detects_marker_without_decision(self):
        from localmq.log import PartitionLog

        PartitionLog(TP("orders", 0), self.root / "orders" / "p0").mark("ghost", "commit")
        findings = verify_state(self.root)
        self.assertTrue(any(f.code == "marker-without-decision" for f in findings))

    def test_verify_detects_write_without_enrollment(self):
        from localmq.log import PartitionLog

        PartitionLog(TP("orders", 0), self.root / "orders" / "p0").append_data(
            "intruder", records=[("k", "v")]
        )
        findings = verify_state(self.root)
        self.assertTrue(any(f.code == "write-without-enrollment" for f in findings))


class TransactionStateTests(BrokerCase):
    def test_status_reports_open_then_enrolled(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "k", "v")
        status = self.broker.status(tx.txn_id)
        self.assertTrue(status.open)
        self.assertEqual(status.enrolled, (TP("orders", 0),))
        # Beginning the same id twice is a configuration error.
        with self.assertRaises(Exception):
            self.broker.coordinator.begin(tx.txn_id)

    def test_status_reports_pending_and_notified(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "a", 1)
        tx.send("audit", 0, "b", 2)
        self.broker.coordinator.crash_after_partial_propagation(1)
        with self.assertRaises(CoordinatorExited):
            tx.commit()
        status = self.broker.status(tx.txn_id)
        self.assertEqual(status.decision, "commit")
        self.assertEqual(status.propagation_pending, (TP("audit", 0),))
        self.assertEqual(status.notified, (TP("orders", 0),))
        self.assertFalse(status.all_propagated)

    def test_double_begin_rejected(self):
        producer = self.broker.producer(transactional=True)
        producer.begin()
        with self.assertRaises(Exception):
            producer.begin()

    def test_non_transactional_producer_requires_begin(self):
        producer = self.broker.producer(transactional=True)
        with self.assertRaises(Exception):
            producer.commit()


class AbortRepeatTests(BrokerCase):
    def test_partial_abort_then_repeated_abort_and_rejected_commit(self):
        producer = self.broker.producer(transactional=True)
        tx = producer.begin()
        tx.send("orders", 0, "o1", {"n": 1})
        tx.send("audit", 0, "o1", {"event": "created"})
        tx.send("orders", 1, "o2", {"n": 2})
        self.broker.coordinator.crash_after_partial_propagation(1)
        with self.assertRaises(CoordinatorExited) as ctx:
            tx.abort()
        self.assertEqual(ctx.exception.decision, "abort")

        report = audit_transaction(self.root, tx.txn_id)
        self.assertEqual(report.decision, "abort")
        self.assertEqual(len(report.awaiting), 2)
        self.assertEqual(len(report.propagated), 1)

        reopened = Broker(self.root, auto_recover=True)
        retry = reopened.coordinator.abort(tx.txn_id)
        self.assertEqual(retry.newly_notified, ())
        self.assertEqual(len(retry.already_notified), 3)
        with self.assertRaises(TransactionAlreadyDecided):
            reopened.coordinator.commit(tx.txn_id)

        self.assertEqual(
            reopened.consumer("after-abort", self.assignments()).poll_all(), []
        )
        self.assertEqual(len(audit_transaction(self.root, tx.txn_id).propagated), 3)
        # An aborted transaction leaves no LSO behind.
        for progress in reopened.consumer(
            "after-abort-2", self.assignments()
        ).progress():
            self.assertIsNone(progress.lso)


class ConcurrentWritersTests(BrokerCase):
    def test_two_broker_instances_append_to_one_partition(self):
        other = Broker(self.root)
        first = self.broker.producer(transactional=True).begin()
        second = other.producer(transactional=True).begin()
        first.send("orders", 0, "a", 1)
        second.send("orders", 0, "b", 2)
        first.commit()
        second.commit()
        records = self.broker.consumer("cross", [TP("orders", 0)]).poll_all()
        self.assertEqual([r.value for r in records], [1, 2])
        self.assertEqual(len({r.offset for r in records}), 2)
        self.assertEqual(self.broker.verify(), [])

    def test_interleaved_decisions_across_instances_stay_consistent(self):
        other = Broker(self.root)
        left = self.broker.producer(transactional=True).begin()
        right = other.producer(transactional=True).begin()
        left.send("orders", 0, "l", "left")
        right.send("audit", 0, "r", "right")
        # Each instance decides its own transaction while the other is open.
        left.commit()
        right.abort()
        records = self.broker.consumer("mix", self.assignments()).poll_all()
        self.assertEqual([(r.topic, r.value) for r in records], [("orders", "left")])
        self.assertEqual(self.broker.verify(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)

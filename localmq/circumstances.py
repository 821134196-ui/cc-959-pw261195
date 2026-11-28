#!/usr/bin/env python3
"""Inspect and verify localmq state straight from disk.

    python3 -m localmq.circumstances <root> txn <txn-id> [--consumer name]
    python3 -m localmq.circumstances <root> verify [--json]
    python3 -m localmq.circumstances <root> journal

Everything is read-only and independent of any live broker object.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .audit import audit_transaction, verify_state
from .consumer import Consumer
from .framing import read_frames
from .log import PartitionLogSet
from .model import TopicPartition


def _visible_for(root: Path, txn_id: str, consumer_name: str | None):
    manifest = root / "topics.json"
    if not manifest.exists():
        return []
    topics = json.loads(manifest.read_text("utf-8")).get("topics", {})
    assignments = [
        TopicPartition(topic, p)
        for topic, count in sorted(topics.items())
        for p in range(int(count))
    ]
    logs = PartitionLogSet(root)
    consumer = Consumer(
        logs,
        assignments,
        name=consumer_name or "audit-reader",
        offsets_path=None,
        auto_commit=False,
    )
    return [r for r in consumer.poll_all() if r.txn_id == txn_id]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m localmq.circumstances")
    parser.add_argument("root", type=Path)
    sub = parser.add_subparsers(dest="command", required=True)

    txn = sub.add_parser("txn", help="explain one transaction")
    txn.add_argument("txn_id")
    txn.add_argument(
        "--consumer",
        default=None,
        help="label for the read-committed view (read-only, offsets unused)",
    )
    txn.add_argument("--json", action="store_true")

    verify = sub.add_parser("verify", help="cross-check logs against journal")
    verify.add_argument("--json", action="store_true")

    sub.add_parser("journal", help="dump the coordinator journal by LSN")

    args = parser.parse_args(argv)

    if args.command == "txn":
        report = audit_transaction(args.root, args.txn_id)
        visible = _visible_for(args.root, args.txn_id, args.consumer)
        if args.json:
            payload = report.to_dict()
            payload["consumer_visible"] = [
                {
                    "topic": r.topic,
                    "partition": r.partition,
                    "offset": r.offset,
                }
                for r in visible
            ]
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(report.render(visible=visible))
        return 0

    if args.command == "verify":
        findings = verify_state(args.root)
        errors = [f for f in findings if f.severity == "error"]
        if args.json:
            print(
                json.dumps(
                    [
                        {
                            "severity": f.severity,
                            "code": f.code,
                            "detail": f.detail,
                        }
                        for f in findings
                    ],
                    indent=2,
                    sort_keys=True,
                )
            )
        else:
            for finding in findings:
                print(finding)
            print(
                f"\n{len(errors)} error(s), "
                f"{len(findings) - len(errors)} informational finding(s)"
            )
        return 1 if errors else 0

    if args.command == "journal":
        path = args.root / "txn.journal"
        for lsn, entry in enumerate(read_frames(path)):
            print(f"LSN {lsn:>4}  {json.dumps(entry, sort_keys=True)}")
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())

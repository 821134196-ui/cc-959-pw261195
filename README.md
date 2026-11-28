# localmq

A small, durable, single-node message broker with cross-topic transactional
writes and read-committed consumers. Pure Python 3.11+, standard library only.

```
localmq/
  broker.py        Broker / Producer / Transaction facade
  coordinator.py   transaction coordinator + its durable journal
  log.py           per-partition append-only log and marker records
  consumer.py      read-committed consumer with durable offsets
  audit.py         independent, read-only reconstruction from disk
  framing.py       CRC-framed, newline-delimited JSON records
  circumstances.py CLI: explain one transaction / verify all files
  demo.py          end-to-end "coordinator dies mid-propagation" scenario
tests/             39 tests, including real subprocess crashes
```

## Quick start

```python
from localmq import Broker

broker = Broker("/var/lib/localmq")
broker.create_topic("orders", partitions=2)
broker.create_topic("audit", partitions=1)

tx = broker.producer(transactional=True).begin()
tx.send("orders", 0, "order-1", {"amount": 42})
tx.send("audit",  0, "order-1", {"event": "created"})
tx.send("orders", 1, "order-2", {"amount": 7})
tx.commit()

consumer = broker.consumer("billing", broker.logs_of("orders"))
print(consumer.poll_all())
```

Run the crash scenario and the tests:

```bash
python3 -m localmq.demo            # prints the before/after-reconnect view
python3 -m unittest discover -s tests
```

## The model

**One decision, many partitions.** A transaction may append to any number of
partitions across any number of topics. Its outcome is a single `commit` or
`abort`, and it is *not* written into each partition as it happens.

**Where the final decision lives.** In `txn.journal`, as a `decision` frame.
The instant that frame is fsynced the decision is final and immutable. Every
question about a transaction - was it committed, aborted, or is it still
open - is answered by this file. `localmq.circumstances`, `localmq.audit` and
`Broker.verify()` re-read it directly; they never trust in-memory broker
state.

**Where it is still waiting.** Each enrolled partition gets its own `commit`
or `abort` *marker record* appended to `partition.log`. A partition carries a
copy of the decision only once that marker is durable there. Until then the
decision exists but has not propagated to that partition, and its records in
that partition are invisible. `audit_transaction()` reports exactly which
partitions are `propagated` and which are `AWAITING PROPAGATION`, with file
paths and offsets.

Why two places? Telling N partitions is N separate durable appends. There is
no way to make them all land or none land, so the design makes the partial
state *legible* instead of pretending it cannot happen: one authoritative
record (journal) plus copies that are allowed to lag. Recovery is therefore
just "keep copying until the copies match the record", which is idempotent and
can be repeated any number of times.

**Consumers read only committed data.** Visibility is decided solely from the
partition logs: a data record is visible iff the *same partition* contains a
`commit` marker for its transaction. A record whose transaction is open, or
whose marker has not yet propagated, is not visible. The consumer stops at
that record's offset - the log's last stable offset (LSO) for that partition -
instead of skipping ahead to later committed records. Other partitions are
unaffected: an undecided transaction blocks only the partitions it wrote to.

Aborted records are skipped (they never become visible) and, because the
`abort` marker is present, they do not pin the log; later committed records in
the same partition remain readable.

**Which rule wins if files disagree.** They may not. `Broker.verify()` reports
an `error` for a marker whose decision is missing from the journal, a marker
that contradicts the journal, a write the journal never enrolled, or two
conflicting markers for one transaction. A decided-but-unmarked partition is
not an error - it is `pending-propagation`, a normal state that recovery
resolves.

## The coordinator crash scenario

```
python3 -m localmq.demo
```

1. Three writes across two topics, no decision yet. Nothing is visible.
2. The coordinator durably journals `COMMIT`, then dies after writing exactly
   one of the three partition markers. (`CoordinatorExited` describes the
   state that was reached.)
3. Reading only files: the decision is at `txn.journal` LSN 4; `orders:0` has
   it, `audit:0` and `orders:1` are awaiting it.
4. The consumer sees only `orders:0@0`, and reports `blocked=True` with
   `lso=0` on the two unresolved partitions.
5. The same consumer name, reopened from disk (`offsets reloaded`), sees the
   other two records - but only after recovery writes the missing markers. The
   consumer never reads the journal; it simply rechecks the partition markers
   on each poll.
6. `commit` again: idempotent, `newly_notified=[]`, all three reported as
   `already_notified`. `abort` after `commit`: rejected, the decision cannot
   change.
7. `verify` finds zero errors.

`Broker(root, auto_recover=True)` performs step 5's marker completion on
startup. `Broker(root)` does not, so the intermediate state stays inspectable;
call `broker.resume_coordinator()` or `broker.recover()` explicitly.

### Inspecting any run

```bash
python3 -m localmq.circumstances /var/lib/localmq txn txn-abc123
python3 -m localmq.circumstances /var/lib/localmq txn txn-abc123 --json
python3 -m localmq.circumstances /var/lib/localmq verify
python3 -m localmq.circumstances /var/lib/localmq journal
```

`txn` prints where the decision is stored, which partitions carry a copy of it
and which are still waiting, plus the read-committed records visible right now.
`--json` emits the same information as a machine-readable audit record.
`verify` exits non-zero if any file contradicts another.

## Guarantees and trade-offs

- **Durability.** Every record and journal entry is CRC-framed, appended in one
  `write`, and fsynced (including the parent directory on creation). A torn
  tail is dropped on the next reader; the append path truncates it before
  writing. A complete frame that has been corrupted raises `CorruptLogError`
  rather than being silently accepted.
- **Serialisation.** Each partition log has an advisory lock for writers; the
  journal has its own. Multiple `Broker` objects - in one process or several -
  may share a root; offsets are assigned under the lock and journal decisions
  are validated against a fresh read.
- **Atomicity scope.** A producer holds at most one open transaction. Enrollment
  is journaled before data is appended, so recovery can never miss a partition
  the transaction touched. An enrollment that ends up with no data costs one
  harmless marker.
- **Not implemented.** Replication, consumer groups / rebalancing, retention,
  and compaction. Offsets are per consumer name and stored as an
  atomically-replaced JSON file.

## Durability format

```
partition.log   <crc32 8 hex> <json>\n   per record; kind = data|commit|abort
txn.journal     <crc32 8 hex> <json>\n   kind = prepare|enroll|decision|marker
```

Records are identified by their 0-based index in `partition.log`; journal
entries by their `lsn`, which is also their index. Both are stable and
append-only. `decision` entries carry the final, immutable outcome; `marker`
entries are an audit trail of copies the coordinator wrote, and the partition's
own marker is the authoritative copy for readers.

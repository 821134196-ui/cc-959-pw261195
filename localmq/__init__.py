"""localmq - a small, durable, local transactional message broker.

Cross-topic writes with a single final decision, read-committed consumers
that never step past an unresolved write in their own partition, and a
journal that makes partial propagation visible and recoverable.

    from localmq import Broker, TopicPartition

    broker = Broker("/tmp/data")
    broker.create_topic("orders", 2)
    broker.create_topic("audit", 1)

    tx = broker.producer(transactional=True).begin()
    tx.send("orders", 0, "k1", {"amount": 10})
    tx.send("audit", 0, "k1", {"event": "order-created"})
    tx.commit()

    consumer = broker.consumer("c1", broker.logs_of("orders"))
    print(consumer.poll_all())
"""

from .broker import Broker, Producer, Transaction
from .consumer import Consumer
from .coordinator import Coordinator
from .errors import (
    ConfigurationError,
    ConsumerError,
    ConsumerOffsetError,
    CoordinatorExited,
    CoordinatorNotActive,
    CorruptLogError,
    InconsistentStateError,
    LocalMQError,
    TransactionAlreadyDecided,
    TransactionError,
    TransactionNotOpen,
    UnknownPartitionError,
    UnknownTopicError,
    UnknownTransactionError,
)
from .model import (
    LogRecord,
    PartitionMarker,
    PartitionProgress,
    PropagationReport,
    Record,
    SendResult,
    TopicPartition,
    TransactionStatus,
)

__all__ = [
    "Broker",
    "Consumer",
    "Coordinator",
    "LogRecord",
    "PartitionMarker",
    "PartitionProgress",
    "Producer",
    "PropagationReport",
    "Record",
    "SendResult",
    "TopicPartition",
    "Transaction",
    "TransactionStatus",
    "ConfigurationError",
    "ConsumerError",
    "ConsumerOffsetError",
    "CoordinatorExited",
    "CoordinatorNotActive",
    "CorruptLogError",
    "InconsistentStateError",
    "LocalMQError",
    "TransactionAlreadyDecided",
    "TransactionError",
    "TransactionNotOpen",
    "UnknownPartitionError",
    "UnknownTopicError",
    "UnknownTransactionError",
]

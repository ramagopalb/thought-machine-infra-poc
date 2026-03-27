"""
kafka_consumer.py - Banking Transaction Event Consumer

Processes banking transaction events from Kafka/Pub/Sub with:
- At-least-once delivery semantics
- Dead-letter queue handling
- Consumer lag monitoring
- Structured logging for observability
- Graceful shutdown on SIGTERM

This represents the kind of event-driven infrastructure tooling
used in core banking platforms like Thought Machine's Vault.

Usage:
    python kafka_consumer.py --broker localhost:9092 --topic banking-transactions
    python kafka_consumer.py --mode pubsub --project my-gcp-project
"""

import json
import logging
import signal
import time
import threading
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from typing import Callable, Optional
from enum import Enum

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s %(message)s"
)
logger = logging.getLogger("kafka_consumer")


class TransactionType(Enum):
    CREDIT = "CREDIT"
    DEBIT = "DEBIT"
    TRANSFER = "TRANSFER"
    REVERSAL = "REVERSAL"
    FEE = "FEE"


@dataclass
class BankingTransaction:
    """Represents a banking transaction event."""
    transaction_id: str
    account_id: str
    transaction_type: str
    amount: float
    currency: str
    timestamp: str
    metadata: dict = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict) -> "BankingTransaction":
        return cls(
            transaction_id=data["transaction_id"],
            account_id=data["account_id"],
            transaction_type=data["transaction_type"],
            amount=float(data["amount"]),
            currency=data.get("currency", "GBP"),
            timestamp=data.get("timestamp", datetime.now(timezone.utc).isoformat()),
            metadata=data.get("metadata", {})
        )

    def to_dict(self) -> dict:
        return asdict(self)

    def validate(self) -> tuple[bool, list[str]]:
        """Validate transaction fields."""
        errors = []
        if not self.transaction_id:
            errors.append("transaction_id is required")
        if not self.account_id:
            errors.append("account_id is required")
        if self.amount <= 0:
            errors.append("amount must be positive")
        if self.transaction_type not in [t.value for t in TransactionType]:
            errors.append(f"invalid transaction_type: {self.transaction_type}")
        if len(self.currency) != 3:
            errors.append("currency must be 3-letter ISO code")
        return len(errors) == 0, errors


@dataclass
class ConsumerMetrics:
    """Tracks consumer performance metrics."""
    messages_processed: int = 0
    messages_failed: int = 0
    messages_dlq: int = 0
    processing_errors: int = 0
    total_processing_time_ms: float = 0.0
    consumer_lag: int = 0
    last_offset: int = -1
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @property
    def avg_processing_time_ms(self) -> float:
        if self.messages_processed == 0:
            return 0.0
        return self.total_processing_time_ms / self.messages_processed

    @property
    def error_rate(self) -> float:
        total = self.messages_processed + self.messages_failed
        if total == 0:
            return 0.0
        return self.messages_failed / total

    def to_dict(self) -> dict:
        return {
            **asdict(self),
            "avg_processing_time_ms": self.avg_processing_time_ms,
            "error_rate": self.error_rate,
        }


class MessageProcessor:
    """Processes individual banking transaction messages."""

    def __init__(self, max_retries: int = 3):
        self.max_retries = max_retries
        self._handlers: dict[str, Callable] = {}

    def register_handler(self, transaction_type: str, handler: Callable) -> None:
        """Register a handler for a specific transaction type."""
        self._handlers[transaction_type] = handler
        logger.info(f"Registered handler for transaction type: {transaction_type}")

    def process(self, raw_message: bytes) -> tuple[bool, Optional[BankingTransaction], str]:
        """
        Process a raw message.
        Returns (success, transaction, error_message)
        """
        # Deserialize
        try:
            data = json.loads(raw_message.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            return False, None, f"Deserialization failed: {e}"

        # Parse transaction
        try:
            tx = BankingTransaction.from_dict(data)
        except (KeyError, ValueError) as e:
            return False, None, f"Parse error: {e}"

        # Validate
        valid, errors = tx.validate()
        if not valid:
            return False, tx, f"Validation failed: {', '.join(errors)}"

        # Route to handler
        handler = self._handlers.get(tx.transaction_type)
        if handler:
            try:
                handler(tx)
            except Exception as e:
                return False, tx, f"Handler error: {e}"

        return True, tx, ""


class KafkaConsumerWrapper:
    """
    Mock-compatible Kafka consumer wrapper.
    In production: uses confluent_kafka.Consumer.
    Supports graceful shutdown, offset commits, and consumer lag tracking.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        auto_offset_reset: str = "earliest",
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topics = topics
        self.auto_offset_reset = auto_offset_reset
        self._running = False
        self._shutdown_event = threading.Event()
        self.metrics = ConsumerMetrics()
        self.processor = MessageProcessor()
        self._dlq_messages: list[dict] = []

        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGTERM, self._handle_shutdown)
        signal.signal(signal.SIGINT, self._handle_shutdown)

    def _handle_shutdown(self, signum, frame):
        """Graceful shutdown on SIGTERM/SIGINT."""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self._shutdown_event.set()
        self._running = False

    def _create_consumer(self):
        """Create the Kafka consumer (real or mock)."""
        try:
            from confluent_kafka import Consumer
            return Consumer({
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.group_id,
                "auto.offset.reset": self.auto_offset_reset,
                "enable.auto.commit": False,  # Manual commits for at-least-once
                "session.timeout.ms": 30000,
                "max.poll.interval.ms": 300000,
            })
        except ImportError:
            logger.warning("confluent_kafka not available, using mock consumer")
            return MockKafkaConsumer(self.topics)

    def _send_to_dlq(self, message: bytes, error: str, topic: str) -> None:
        """Send failed message to dead-letter queue."""
        dlq_entry = {
            "original_topic": topic,
            "error": error,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "payload": message.decode("utf-8", errors="replace")[:1000]
        }
        self._dlq_messages.append(dlq_entry)
        self.metrics.messages_dlq += 1
        logger.warning(f"Message sent to DLQ: {error}")

        # In production: produce to Kafka DLQ topic or Pub/Sub dead-letter topic
        # producer.produce(f"{topic}-dead-letter", json.dumps(dlq_entry).encode())

    def consume(self, max_messages: Optional[int] = None) -> ConsumerMetrics:
        """
        Start consuming messages.
        Runs until shutdown signal or max_messages reached.
        """
        consumer = self._create_consumer()
        consumer.subscribe(self.topics)
        self._running = True
        messages_consumed = 0

        logger.info(f"Consumer started: group={self.group_id}, topics={self.topics}")

        try:
            while self._running and not self._shutdown_event.is_set():
                if max_messages and messages_consumed >= max_messages:
                    break

                msg = consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if hasattr(msg, 'error') and msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    self.metrics.processing_errors += 1
                    continue

                # Process message
                start_time = time.monotonic()
                raw_value = msg.value() if hasattr(msg, 'value') else msg
                topic = msg.topic() if hasattr(msg, 'topic') else self.topics[0]

                success, tx, error = self.processor.process(raw_value)
                elapsed_ms = (time.monotonic() - start_time) * 1000

                if success:
                    self.metrics.messages_processed += 1
                    self.metrics.total_processing_time_ms += elapsed_ms
                    if tx:
                        logger.info(
                            f"Processed tx={tx.transaction_id} "
                            f"type={tx.transaction_type} "
                            f"amount={tx.amount}{tx.currency} "
                            f"in {elapsed_ms:.1f}ms"
                        )
                    # Commit offset after successful processing
                    if hasattr(consumer, 'commit'):
                        consumer.commit(asynchronous=False)
                else:
                    self.metrics.messages_failed += 1
                    logger.error(f"Processing failed: {error}")
                    if raw_value:
                        self._send_to_dlq(raw_value, error, topic)

                messages_consumed += 1

                # Log metrics periodically
                if messages_consumed % 100 == 0:
                    logger.info(f"Consumer metrics: {json.dumps(self.metrics.to_dict())}")

        finally:
            logger.info("Closing consumer...")
            if hasattr(consumer, 'close'):
                consumer.close()
            logger.info(f"Consumer stopped. Final metrics: {json.dumps(self.metrics.to_dict())}")

        return self.metrics

    def get_consumer_lag(self) -> dict:
        """Get consumer lag per partition."""
        # In production: query Kafka AdminClient for end offsets vs committed offsets
        return {
            "group_id": self.group_id,
            "topics": self.topics,
            "lag": self.metrics.consumer_lag,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }


class MockKafkaConsumer:
    """Mock Kafka consumer for testing without a real Kafka cluster."""

    def __init__(self, topics: list[str], messages: Optional[list[bytes]] = None):
        self.topics = topics
        self._messages = messages or self._generate_sample_messages(10)
        self._index = 0
        self._subscribed = False

    def _generate_sample_messages(self, count: int) -> list[bytes]:
        """Generate sample banking transaction messages."""
        import uuid
        samples = []
        for i in range(count):
            tx_types = ["CREDIT", "DEBIT", "TRANSFER", "FEE"]
            tx = {
                "transaction_id": str(uuid.uuid4()),
                "account_id": f"ACC-{1000 + i:04d}",
                "transaction_type": tx_types[i % len(tx_types)],
                "amount": round(100.0 + i * 50.5, 2),
                "currency": "GBP",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "metadata": {"source": "test", "sequence": i}
            }
            samples.append(json.dumps(tx).encode("utf-8"))
        return samples

    def subscribe(self, topics: list[str]) -> None:
        self._subscribed = True
        logger.debug(f"Mock consumer subscribed to {topics}")

    def poll(self, timeout: float = 1.0) -> Optional[bytes]:
        if self._index >= len(self._messages):
            time.sleep(timeout)
            return None
        msg = self._messages[self._index]
        self._index += 1
        return msg

    def value(self):
        return self

    def topic(self):
        return self.topics[0] if self.topics else "unknown"

    def error(self):
        return None


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Banking Transaction Kafka Consumer")
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--group-id", default="banking-processor")
    parser.add_argument("--topic", default="banking-transactions")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--mode", choices=["kafka", "pubsub", "mock"], default="mock")
    args = parser.parse_args()

    consumer = KafkaConsumerWrapper(
        bootstrap_servers=args.broker,
        group_id=args.group_id,
        topics=[args.topic],
    )

    # Register transaction handlers
    def handle_credit(tx: BankingTransaction):
        logger.info(f"CREDIT: account={tx.account_id} amount={tx.amount}{tx.currency}")

    def handle_debit(tx: BankingTransaction):
        logger.info(f"DEBIT: account={tx.account_id} amount={tx.amount}{tx.currency}")

    def handle_transfer(tx: BankingTransaction):
        logger.info(f"TRANSFER: account={tx.account_id} amount={tx.amount}{tx.currency}")

    consumer.processor.register_handler("CREDIT", handle_credit)
    consumer.processor.register_handler("DEBIT", handle_debit)
    consumer.processor.register_handler("TRANSFER", handle_transfer)

    metrics = consumer.consume(max_messages=args.max_messages)
    print(json.dumps(metrics.to_dict(), indent=2))


if __name__ == "__main__":
    main()

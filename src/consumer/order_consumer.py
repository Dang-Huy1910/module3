import argparse
import base64
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("order_consumer")


class OrderConsumer:
    """Kafka Consumer implementing strict manual commit and quarantine envelope routing."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topic: str = "order-events",
        output_dir: str = "data",
        crash_after_write_event_id: Optional[str] = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.output_dir = Path(output_dir)
        self.crash_after_write_event_id = crash_after_write_event_id

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.processed_path = self.output_dir / "processed.jsonl"
        self.quarantine_path = self.output_dir / "quarantine.jsonl"

        self.conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        self.consumer = Consumer(self.conf)
        self.running = True

    def _append_to_file(self, file_path: Path, data: Dict[str, Any]) -> None:
        """Appends a single JSON envelope to JSONL and calls fsync for disk durability."""
        line = json.dumps(data, ensure_ascii=False) + "\n"
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def process_message(self, msg: Any) -> bool:
        """Processes a single Kafka message.

        Returns True if offset should be committed, False if infrastructure error.
        """
        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()
        raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
        raw_value = msg.value()

        event_payload = None
        quarantine_reason = None

        try:
            if raw_value is None:
                raise ValueError("Empty message payload")
            event_payload = deserialize_event(raw_value)
            validate_order_created(event_payload)
        except (ValueError, TypeError, ValidationError) as err:
            quarantine_reason = str(err)
            logger.warning(
                "[QUARANTINE] Validation failed at %s[%d]@%d: %s",
                topic,
                partition,
                offset,
                quarantine_reason,
            )

        try:
            if quarantine_reason is not None:
                b64_raw = base64.b64encode(raw_value).decode("ascii") if raw_value is not None else None
                quarantine_record = {
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                    "key": raw_key,
                    "reason": quarantine_reason,
                    "raw_payload_base64": b64_raw,
                    "quarantined_at_utc": datetime.now(timezone.utc).isoformat(),
                }
                self._append_to_file(self.quarantine_path, quarantine_record)
            else:
                event_id = event_payload["event_id"]
                processed_record = {
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                    "key": raw_key,
                    "persisted_at_utc": datetime.now(timezone.utc).isoformat(),
                    "event": event_payload,
                }
                self._append_to_file(self.processed_path, processed_record)
                logger.info(
                    "[PERSISTED] event_id=%s topic=%s partition=%d offset=%d",
                    event_id,
                    topic,
                    partition,
                    offset,
                )

                if self.crash_after_write_event_id and self.crash_after_write_event_id == event_id:
                    logger.critical(
                        "*** TEST HOOK: Crashing after write before commit for %s ***",
                        event_id,
                    )
                    os._exit(42)
        except OSError as io_err:
            logger.error(
                "Disk persistence failed at %s[%d]@%d: %s. Offset will NOT be committed.",
                topic,
                partition,
                offset,
                io_err,
            )
            return False

        try:
            self.consumer.commit(message=msg, asynchronous=False)
            logger.info("[OFFSET_COMMITTED] topic=%s partition=%d offset=%d", topic, partition, offset)
            return True
        except KafkaException as commit_err:
            logger.error("Failed to commit offset at %s[%d]@%d: %s", topic, partition, offset, commit_err)
            return False

    def start(self, max_records: Optional[int] = None, idle_timeout: float = 15.0) -> None:
        self.consumer.subscribe([self.topic])
        logger.info("Consumer group '%s' subscribed to topic '%s'. Listening...", self.group_id, self.topic)

        records_processed = 0
        last_msg_time = time.time()

        try:
            while self.running:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    if max_records and (time.time() - last_msg_time > idle_timeout):
                        break
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka error: %s", msg.error())
                    continue

                last_msg_time = time.time()
                if not self.process_message(msg):
                    raise RuntimeError(
                        f"Failed to process {msg.topic()}[{msg.partition()}]@{msg.offset()}; "
                        "stopping before a later commit can skip this offset"
                    )

                records_processed += 1
                if max_records and records_processed >= max_records:
                    break
        except KeyboardInterrupt:
            logger.info("Stopping order consumer...")
        finally:
            self.consumer.close()
            logger.info("Order consumer closed.")


def main():
    parser = argparse.ArgumentParser(description="Consume OrderCreated events and append to JSONL.")
    parser.add_argument("--group", type=str, required=True)
    parser.add_argument("--output-dir", type=str, default="data")
    parser.add_argument("--topic", type=str, default="order-events")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--crash-after-write-event-id", type=str, default=None)
    parser.add_argument("--max-records", type=int, default=None)

    args = parser.parse_args()
    consumer = OrderConsumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group,
        topic=args.topic,
        output_dir=args.output_dir,
        crash_after_write_event_id=args.crash_after_write_event_id,
    )
    consumer.start(max_records=args.max_records)


if __name__ == "__main__":
    main()

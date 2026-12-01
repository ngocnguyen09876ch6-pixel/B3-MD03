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

from jsonschema.exceptions import ValidationError as JSONSchemaValidationError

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
        # TODO: Học viên hoàn thiện logic xử lý tin nhắn:
        # 1. Giải mã payload và validate (validate_order_created)
        # 2. Nếu hợp lệ: ghi vào processed.jsonl -> fsync
        # 3. Nếu sai schema: ghi vào quarantine.jsonl (bọc base64) -> commit offset
        # 4. Gọi commit offset đồng bộ: self.consumer.commit(message=msg, asynchronous=False)
        raw_bytes = msg.value()
        try:   
            event = None 
            try:
                event = deserialize_event(raw_bytes)
                validate_order_created(event)
            except (ValidationError,ValueError,JSONSchemaValidationError) as err :
                reason =  str(err)
                raw_base64 = base64.b64encode(raw_bytes).decode("utf-8")
                processed_at = datetime.now(timezone.utc).isoformat()
                event_id = event.get("event_id") if isinstance(event, dict) else None
                quarantine_record = {
                        "topic": msg.topic(),
                        "partition":msg.partition() ,
                        "offset":msg.offset() ,
                        "raw_base64":raw_base64,
                        "key":msg.key().decode("utf-8"),
                        "reason":reason,
                        "processed_at" :processed_at,
                        "event_id" : event_id
                    }
                self._append_to_file(self.quarantine_path,quarantine_record)
                self.consumer.commit(message=msg, asynchronous=False)
                return True
            else:
                self._append_to_file(self.processed_path,event)
                self.consumer.commit(message=msg, asynchronous=False)
                return True
        except (OSError, KafkaException) as err:
            logger.error(err)
            return False
        
    def start(self, max_records: Optional[int] = None, idle_timeout: float = 15.0) -> None:
        self.consumer.subscribe([self.topic])
        logger.info("Consumer group '%s' subscribed to topic '%s'. Listening...", self.group_id, self.topic)
        # TODO: Học viên hoàn thiện vòng lặp poll() và gọi process_message().
        # Nếu process_message() trả False, dừng consumer trước khi commit offset tiếp theo.
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    raise RuntimeError(str(msg.error()))

                if not self.process_message(msg):
                    break

        finally:
            self.consumer.close()
            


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

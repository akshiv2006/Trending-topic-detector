"""
Kafka Producer - Stream Simulator

Reads sample news-like records from data/sample_articles.json and
continuously publishes them to a Kafka topic, one event every
STREAM_INTERVAL seconds, to simulate a live streaming data source.

Run:
    python producer.py
"""

import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-stream")
STREAM_INTERVAL = float(os.getenv("STREAM_INTERVAL", "2"))

DATA_FILE = Path(__file__).resolve().parent.parent / "data" / "sample_articles.json"


def load_sample_records() -> list[dict]:
    """Load the pool of sample news records from disk."""
    with open(DATA_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def build_producer() -> KafkaProducer:
    """Create and return a KafkaProducer that serializes values as JSON."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def make_event(record: dict, event_id: int) -> dict:
    """Turn a stored sample record into a live streaming event."""
    return {
        "id": event_id,
        "text": record["text"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": record["source"],
    }


def run() -> None:
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS} ...")

    try:
        producer = build_producer()
    except KafkaError as exc:
        print(
            "ERROR: Could not connect to Kafka "
            f"({type(exc).__name__}: {exc}). "
            "Make sure Kafka is running (see kafka/docker-compose.yml) "
            f"and reachable at {KAFKA_BOOTSTRAP_SERVERS}."
        )
        return

    records = load_sample_records()
    print(f"Loaded {len(records)} sample records.")
    print(f"Publishing to topic '{KAFKA_TOPIC}' every {STREAM_INTERVAL}s. Press Ctrl+C to stop.\n")

    event_id = 1001
    try:
        while True:
            record = random.choice(records)
            event = make_event(record, event_id)

            try:
                producer.send(KAFKA_TOPIC, value=event)
                producer.flush()
                print(f"Sent -> id={event['id']} | {event['text'][:60]}...")
            except KafkaError as exc:
                print(f"WARNING: Failed to send event {event['id']} ({exc})")

            event_id += 1
            time.sleep(STREAM_INTERVAL)

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    run()

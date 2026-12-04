"""
Kafka Consumer - Phase 5: Database Persistence

Listens to the Kafka topic, validates each event, cleans the text,
detects a topic, feeds it into the sliding-window trend engine, saves
the article and periodic trend snapshots to the database, and prints a
trending-topics table. The FastAPI/WebSocket layer is added next.

Run:
    python consumer.py
"""

import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import KafkaError

from crud import save_article, save_topic_statistics
from database import SessionLocal, init_db
from preprocessing import clean_text
from topic_detector import detect_topic
from trend_engine import EMERGING_THRESHOLD, TrendEngine

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-stream")
PRINT_INTERVAL_SECONDS = float(os.getenv("PRINT_INTERVAL_SECONDS", "5"))

REQUIRED_FIELDS = ("id", "text", "timestamp")


def safe_deserialize(raw: bytes) -> dict | None:
    """Parse a raw Kafka message value as JSON. Returns None on failure
    instead of raising, so one malformed message can't crash the consumer."""
    try:
        return json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


def validate_event(event: dict | None) -> bool:
    """Check the event has the fields we need before processing it."""
    if not isinstance(event, dict):
        return False
    if not all(field in event for field in REQUIRED_FIELDS):
        return False
    if not isinstance(event.get("text"), str) or not event["text"].strip():
        return False
    return True


def parse_timestamp(raw: str) -> datetime:
    """Parse the event's ISO timestamp; fall back to now if malformed."""
    try:
        ts = datetime.fromisoformat(raw)
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return datetime.now(timezone.utc)


def print_trend_table(trends: list, now: datetime, window) -> None:
    if not trends:
        return

    print(f"\n=== Trending Topics @ {now.strftime('%H:%M:%S')} (window={window}) ===")
    print(f"{'Topic':<24}{'%':>8}{'Growth':>10}{'Score':>8}  Status")
    for t in trends:
        print(f"{t.topic:<24}{t.percentage:>7.2f}%{t.growth:>9.2f}%{t.trend_score:>8.2f}  {t.status}")

    emerging = [t for t in trends if t.count > 0 and t.growth >= EMERGING_THRESHOLD]
    if emerging:
        print("\n🚨 Emerging:")
        for t in emerging:
            print(f"   {t.topic}  growth +{t.growth:.0f}%")
    print()


def build_consumer() -> KafkaConsumer:
    """Create and return a KafkaConsumer that deserializes JSON values."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=safe_deserialize,
        auto_offset_reset="latest",  # only new messages; use "earliest" to replay history
        enable_auto_commit=True,
        group_id="trend-detector-console-consumer",
    )


def run() -> None:
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS} ...")

    try:
        consumer = build_consumer()
    except KafkaError as exc:
        print(
            "ERROR: Could not connect to Kafka "
            f"({type(exc).__name__}: {exc}). "
            "Make sure Kafka is running (see kafka/docker-compose.yml) "
            f"and reachable at {KAFKA_BOOTSTRAP_SERVERS}."
        )
        return

    try:
        init_db()
    except Exception as exc:
        print(f"ERROR: Could not initialize the database ({exc}).")
        consumer.close()
        return

    db = SessionLocal()
    engine = TrendEngine()
    last_printed = datetime.now(timezone.utc)

    print(f"Listening on topic '{KAFKA_TOPIC}'. Press Ctrl+C to stop.\n")

    try:
        for message in consumer:
            event = message.value  # None if JSON was invalid

            if not validate_event(event):
                print(f"WARNING: Skipped invalid/incomplete event: {event}")
                continue

            try:
                cleaned = clean_text(event["text"])
                topic = detect_topic(cleaned)
                ts = parse_timestamp(event["timestamp"])
                engine.add_event(topic, ts)
                print(f"[{topic}] {event['text'][:60]}...")

                try:
                    save_article(db, event["text"], event.get("source"), ts, topic)
                except Exception as exc:
                    print(f"WARNING: Could not save article to database ({exc})")
                    db.rollback()
            except Exception as exc:
                # Never let one bad event crash the consumer.
                print(f"WARNING: Failed to process event {event.get('id')} ({exc})")
                continue

            now = datetime.now(timezone.utc)
            if (now - last_printed).total_seconds() >= PRINT_INTERVAL_SECONDS:
                trends = engine.compute_trends(now)
                print_trend_table(trends, now, engine.window)
                try:
                    save_topic_statistics(db, trends, now - engine.window, now)
                except Exception as exc:
                    print(f"WARNING: Could not save topic statistics ({exc})")
                    db.rollback()
                last_printed = now
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    except KafkaError as exc:
        print(f"ERROR: Lost connection to Kafka ({exc})")
    finally:
        db.close()
        consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    run()




# Real-Time Trending Topic Detector

> Status: **Phase 1 of 9** — Streaming simulation (Kafka producer + consumer)

## What Phase 1 builds

Before we can detect trends, we need a working streaming pipeline:

```
sample_articles.json -> Kafka Producer -> Kafka Topic (news-stream) -> Kafka Consumer -> Console
```

The producer picks a random sample news record every `STREAM_INTERVAL`
seconds, stamps it with the current time and a new id, and publishes it
to Kafka. The consumer subscribes to that topic and prints every event
it receives. Nothing else happens yet — no topic detection, no
database, no dashboard. Those come in later phases.

## Project structure so far

```
trending-topic-detector/
├── backend/
│   ├── producer.py        # sends events to Kafka
│   ├── consumer.py        # prints events received from Kafka
│   ├── requirements.txt
│   └── .env.example
├── data/
│   └── sample_articles.json   # 120 sample news-like records, 7 topics
├── kafka/
│   └── docker-compose.yml     # single-node Kafka (KRaft, no Zookeeper)
└── README.md
```

## 1. Start Kafka

The simplest way to run Kafka locally is with Docker Compose (KRaft
mode — no separate Zookeeper container needed):

```bash
cd trending-topic-detector/kafka
docker compose up -d
```

Check it started:

```bash
docker compose ps
```

You should see the `trend-detector-kafka` container as `Up`.

> No Docker? You can install Kafka directly instead — see
> [Troubleshooting](#troubleshooting) below.

## 2. Set up the Python environment

```bash
cd ../backend
python3 -m venv venv
source venv/bin/activate      # Windows: venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

The topic `news-stream` does not need to be created manually —
`KAFKA_AUTO_CREATE_TOPICS_ENABLE` is on in the compose file, so Kafka
creates it the first time the producer sends to it.

## 3. Run the consumer (in one terminal)

```bash
python consumer.py
```

Expected output:

```
Connecting to Kafka at localhost:9092 ...
Listening on topic 'news-stream'. Press Ctrl+C to stop.
```

It will sit and wait — that's correct, nothing has been sent yet.

## 4. Run the producer (in a second terminal)

```bash
python producer.py
```

Expected output:

```
Connecting to Kafka at localhost:9092 ...
Loaded 120 sample records.
Publishing to topic 'news-stream' every 2.0s. Press Ctrl+C to stop.

Sent -> id=1001 | New artificial intelligence model improves language...
Sent -> id=1002 | India wins an exciting cricket match against Austral...
```

## 5. Verify the pipeline

Switch back to the consumer terminal — you should see matching lines
appear a moment after each producer line, e.g.:

```
Received <- id=1001 | New artificial intelligence model improves language...
Received <- id=1002 | India wins an exciting cricket match against Austral...
```

If ids line up between the two terminals, the streaming pipeline
(producer → Kafka → consumer) is working end to end.

To change how fast events flow, edit `STREAM_INTERVAL` in `.env`
(e.g. `STREAM_INTERVAL=0.5` for faster testing) and restart the
producer.

## Troubleshooting

**`NoBrokersAvailable` error**
Kafka isn't reachable at `localhost:9092`. Check `docker compose ps`,
and check `docker compose logs -f kafka` for startup errors. Kafka can
take 10-20 seconds to become ready after `docker compose up -d`.

**Consumer shows nothing even though producer says "Sent"**
The consumer uses `auto_offset_reset="latest"`, so it only sees events
sent *after* it started. Start the consumer first, then the producer.

**Docker not available**
Install Kafka directly: download it from
[kafka.apache.org](https://kafka.apache.org/downloads), then run it in
KRaft mode following the "Quick Start" on that page. Once a broker is
listening on `localhost:9092`, everything above works the same way.

**Port 9092 already in use**
Something else is already using that port. Either stop it, or change
the port mapping in `kafka/docker-compose.yml` (`"9093:9092"`) and
update `KAFKA_BOOTSTRAP_SERVERS` in `.env` to match.

## Next: Phase 2

Once you've confirmed the pipeline above works, Phase 2 replaces the
plain "print to console" consumer with one that starts structuring the
data — parsing, validating, and preparing each event for topic
detection.

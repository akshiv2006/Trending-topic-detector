"""
Recomputes live trend stats directly from the articles table.

The FastAPI process and the Kafka consumer process are separate Python
processes — they don't share memory. The database is the shared state
between them: the consumer writes articles, this reads them back and
rebuilds a TrendEngine on demand, so /api/trending is always current
even if it's been a while since the consumer last printed a snapshot.
"""

from datetime import datetime, timezone

from sqlalchemy.orm import Session

from db_models import Article
from trend_engine import TopicTrend, TrendEngine, WINDOW_SIZE_MINUTES


def get_live_trends(db: Session, window_minutes: float = WINDOW_SIZE_MINUTES) -> list[TopicTrend]:
    engine = TrendEngine(window_minutes=window_minutes)
    cutoff = datetime.now(timezone.utc) - (engine.window * 2)
    # SQLite stores naive datetimes (always UTC in this app) — compare naive-to-naive.
    cutoff_naive = cutoff.replace(tzinfo=None)

    rows = (
        db.query(Article.topic, Article.timestamp)
        .filter(Article.timestamp >= cutoff_naive)
        .all()
    )
    for topic, ts in rows:
        # SQLite doesn't persist tzinfo, so timestamps read back are naive.
        # They were always stored as UTC (see parse_timestamp in consumer.py).
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        engine.add_event(topic, ts)

    return engine.compute_trends()

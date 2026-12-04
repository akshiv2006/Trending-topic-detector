"""
Data-access helpers — thin wrappers around SQLAlchemy inserts so
consumer.py doesn't need to know ORM details.
"""

from datetime import datetime

from sqlalchemy.orm import Session

from db_models import Article, TopicStatistic
from trend_engine import TopicTrend


def save_article(db: Session, text: str, source: str | None, timestamp: datetime, topic: str) -> None:
    db.add(Article(text=text, source=source, timestamp=timestamp, topic=topic))
    db.commit()


def save_topic_statistics(
    db: Session,
    trends: list[TopicTrend],
    window_start: datetime,
    window_end: datetime,
) -> None:
    for t in trends:
        db.add(TopicStatistic(
            topic=t.topic,
            window_start=window_start,
            window_end=window_end,
            count=t.count,
            percentage=t.percentage,
            growth_percentage=t.growth,
            trend_score=t.trend_score,
            status=t.status,
        ))
    db.commit()

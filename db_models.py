"""
SQLAlchemy models for the two tables described in the spec.
"""

from datetime import datetime, timezone

from sqlalchemy import Column, DateTime, Float, Integer, String

from database import Base


class Article(Base):
    __tablename__ = "articles"

    id = Column(Integer, primary_key=True, autoincrement=True)
    text = Column(String, nullable=False)
    source = Column(String, nullable=True)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    topic = Column(String, nullable=False, index=True)


class TopicStatistic(Base):
    __tablename__ = "topic_statistics"

    id = Column(Integer, primary_key=True, autoincrement=True)
    topic = Column(String, nullable=False, index=True)
    window_start = Column(DateTime(timezone=True), nullable=False)
    window_end = Column(DateTime(timezone=True), nullable=False)
    count = Column(Integer, nullable=False)
    percentage = Column(Float, nullable=False)
    growth_percentage = Column(Float, nullable=False)
    trend_score = Column(Float, nullable=False)
    status = Column(String, nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

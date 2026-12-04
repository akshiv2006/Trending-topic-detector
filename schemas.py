"""
Pydantic response models for the API. Field names match the spec's
example JSON payloads exactly (percentage, growth, trend_score, status).
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict


class HealthOut(BaseModel):
    status: str


class TrendingTopicOut(BaseModel):
    topic: str
    percentage: float
    growth: float
    trend_score: float
    status: str


class ArticleOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    text: str
    source: str | None
    timestamp: datetime
    topic: str

"""
Trend engine.

Core algorithm:
1. Every detected event is stored with its timestamp.
2. "Current window"  = events in the last WINDOW_SIZE_MINUTES.
3. "Previous window" = the WINDOW_SIZE_MINUTES before that.
4. percentage = topic_count / total_count_in_current_window * 100
5. growth = (current_count - previous_count) / previous_count * 100
   (if previous_count == 0: growth = 100 if current_count > 0 else 0)
6. trend_score = 0.6 * normalized_growth + 0.4 * current_percentage
7. status = thresholds on trend_score (see _status_for_score)
"""

import os
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

load_dotenv()

WINDOW_SIZE_MINUTES = float(os.getenv("WINDOW_SIZE_MINUTES", "10"))
EMERGING_THRESHOLD = float(os.getenv("EMERGING_THRESHOLD", "100"))


@dataclass
class TopicTrend:
    topic: str
    count: int
    percentage: float
    growth: float
    trend_score: float
    status: str


def _status_for_score(score: float) -> str:
    if score >= 80:
        return "🔥 Highly Trending"
    if score >= 60:
        return "🚀 Rising"
    if score >= 40:
        return "📈 Growing"
    return "➡ Stable"


def _normalize_growth(growth: float) -> float:
    """Clamp growth% into 0-100 so one huge spike can't dominate the score."""
    return max(0.0, min(growth, 100.0))


class TrendEngine:
    """Tracks topic events in a rolling window and computes trend stats."""

    def __init__(self, window_minutes: float = WINDOW_SIZE_MINUTES):
        self.window = timedelta(minutes=window_minutes)
        self._events: deque[tuple[datetime, str]] = deque()

    def add_event(self, topic: str, timestamp: datetime) -> None:
        self._events.append((timestamp, topic))
        self._prune(timestamp)

    def _prune(self, now: datetime) -> None:
        """Drop events older than 2 full windows — nothing past that is used."""
        cutoff = now - (self.window * 2)
        while self._events and self._events[0][0] < cutoff:
            self._events.popleft()

    def _counts_in_range(self, now: datetime, start_offset: timedelta, end_offset: timedelta) -> dict[str, int]:
        """Half-open range (start, end] — so window boundaries never double-count."""
        start = now - start_offset
        end = now - end_offset
        counts: dict[str, int] = {}
        for ts, topic in self._events:
            if start < ts <= end:
                counts[topic] = counts.get(topic, 0) + 1
        return counts

    def current_window_counts(self, now: datetime) -> dict[str, int]:
        return self._counts_in_range(now, self.window, timedelta(0))

    def previous_window_counts(self, now: datetime) -> dict[str, int]:
        return self._counts_in_range(now, self.window * 2, self.window)

    def compute_trends(self, now: datetime | None = None) -> list[TopicTrend]:
        now = now or datetime.now(timezone.utc)
        current = self.current_window_counts(now)
        previous = self.previous_window_counts(now)
        total_current = sum(current.values())

        trends = []
        for topic in set(current) | set(previous):
            count = current.get(topic, 0)
            prev_count = previous.get(topic, 0)

            percentage = (count / total_current * 100) if total_current else 0.0

            if prev_count == 0:
                growth = 100.0 if count > 0 else 0.0
            else:
                growth = (count - prev_count) / prev_count * 100

            trend_score = 0.6 * _normalize_growth(growth) + 0.4 * min(percentage, 100.0)

            trends.append(TopicTrend(
                topic=topic,
                count=count,
                percentage=round(percentage, 2),
                growth=round(growth, 2),
                trend_score=round(trend_score, 2),
                status=_status_for_score(trend_score),
            ))

        trends.sort(key=lambda t: t.trend_score, reverse=True)
        return trends

    def emerging_topics(
        self, now: datetime | None = None, threshold: float = EMERGING_THRESHOLD
    ) -> list[TopicTrend]:
        """Topics whose growth crosses the emerging threshold and have activity now."""
        return [t for t in self.compute_trends(now) if t.count > 0 and t.growth >= threshold]

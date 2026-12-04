"""
FastAPI backend - Phase 6 (REST) + Phase 7 (WebSocket)

Exposes REST endpoints and a /ws/trends WebSocket over the same
database the Kafka consumer writes to. Run this in its own terminal,
separate from producer.py and consumer.py — they never talk to each
other directly, the database is the shared state.

Run:
    uvicorn main:app --reload --port 8000

Docs (interactive Swagger UI):
    http://localhost:8000/docs
"""

import asyncio
import os
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import func
from sqlalchemy.orm import Session

from database import SessionLocal, init_db
from db_models import Article
from schemas import ArticleOut, HealthOut, TrendingTopicOut
from topics_config import TOPICS
from trend_engine import WINDOW_SIZE_MINUTES, TopicTrend
from trend_query import get_live_trends

load_dotenv()

WS_BROADCAST_INTERVAL_SECONDS = float(os.getenv("WS_BROADCAST_INTERVAL_SECONDS", "3"))

app = FastAPI(title="Real-Time Trending Topic Detector API")

# Dev-friendly CORS so the React dashboard (Phase 8) can call this from
# any local port without extra config. Narrow this before deploying anywhere real.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

VALID_TOPICS = set(TOPICS.keys()) | {"Other"}


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def trend_to_dict(t: TopicTrend) -> dict:
    return {
        "topic": t.topic,
        "percentage": t.percentage,
        "growth": t.growth,
        "trend_score": t.trend_score,
        "status": t.status,
    }


def fetch_snapshot() -> dict:
    """Open a short-lived DB session and build the WebSocket payload:
    live trends plus the header stats the dashboard shows."""
    db = SessionLocal()
    try:
        trends = [trend_to_dict(t) for t in get_live_trends(db)]
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=WINDOW_SIZE_MINUTES)).replace(tzinfo=None)
        total = db.query(func.count(Article.id)).scalar()
        in_window = db.query(func.count(Article.id)).filter(Article.timestamp >= cutoff).scalar()
        return {
            "type": "trends",
            "data": trends,
            "stats": {
                "events_processed": total,
                "window_events": in_window,
                "window_minutes": WINDOW_SIZE_MINUTES,
            },
        }
    finally:
        db.close()


class ConnectionManager:
    """Tracks connected WebSocket clients and broadcasts trend updates to all of them."""

    def __init__(self) -> None:
        self.active: list[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self.active:
            self.active.remove(websocket)

    async def broadcast(self, message: dict) -> None:
        dead: list[WebSocket] = []
        for websocket in self.active:
            try:
                await websocket.send_json(message)
            except Exception:
                dead.append(websocket)
        for websocket in dead:
            self.disconnect(websocket)


manager = ConnectionManager()


async def broadcast_loop() -> None:
    """Background task: every WS_BROADCAST_INTERVAL_SECONDS, push fresh trends
    to every connected client. Only does DB work when someone is listening."""
    while True:
        await asyncio.sleep(WS_BROADCAST_INTERVAL_SECONDS)
        if manager.active:
            await manager.broadcast(await asyncio.to_thread(fetch_snapshot))


@app.on_event("startup")
async def on_startup() -> None:
    init_db()
    asyncio.create_task(broadcast_loop())


@app.get("/api/health", response_model=HealthOut)
def health() -> dict:
    return {"status": "healthy"}


@app.get("/api/trending", response_model=list[TrendingTopicOut])
def trending(db: Session = Depends(get_db)):
    """Current trending topics, recomputed live from recent articles."""
    return [trend_to_dict(t) for t in get_live_trends(db)]


@app.get("/api/topics")
def topics() -> list[str]:
    """All topics the detector knows about (configured + the 'Other' bucket)."""
    return sorted(VALID_TOPICS)


@app.get("/api/topics/{topic_name}", response_model=TrendingTopicOut)
def topic_detail(topic_name: str, db: Session = Depends(get_db)):
    """Live stats for a single topic. 404 only if the topic name is unknown."""
    if topic_name not in VALID_TOPICS:
        raise HTTPException(status_code=404, detail=f"Unknown topic '{topic_name}'")

    trends = {t["topic"]: t for t in (trend_to_dict(t) for t in get_live_trends(db))}
    t = trends.get(topic_name)
    if t is None:
        # Known topic, just no activity in the current/previous window.
        return {
            "topic": topic_name,
            "percentage": 0.0,
            "growth": 0.0,
            "trend_score": 0.0,
            "status": "➡ Stable",
        }
    return t


@app.get("/api/articles", response_model=list[ArticleOut])
def articles(
    limit: int = Query(50, ge=1, le=500),
    topic: str | None = None,
    db: Session = Depends(get_db),
):
    """Most recent articles, newest first. Optionally filter by topic."""
    q = db.query(Article)
    if topic:
        q = q.filter(Article.topic == topic)
    return q.order_by(Article.timestamp.desc()).limit(limit).all()


@app.websocket("/ws/trends")
async def ws_trends(websocket: WebSocket) -> None:
    """Push-based trend updates. Sends a snapshot immediately on connect,
    then another every WS_BROADCAST_INTERVAL_SECONDS via broadcast_loop()."""
    await manager.connect(websocket)
    try:
        await websocket.send_json(await asyncio.to_thread(fetch_snapshot))

        while True:
            # We don't expect messages from the client; this just blocks
            # until the client disconnects, so we can clean up promptly.
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


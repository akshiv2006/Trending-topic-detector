"""
Database setup and session management.

Defaults to a local SQLite file (trend_detector.db) so the project runs
with zero external setup. Point DATABASE_URL at Postgres instead once
you want to run against a real database:

    DATABASE_URL=postgresql://user:password@localhost:5432/trend_detector
"""

import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./trend_detector.db")

# SQLite needs this flag when used from multiple threads (Kafka consumer
# callbacks can run off the main thread); Postgres doesn't need it.
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}

engine = create_engine(DATABASE_URL, connect_args=connect_args)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()


def init_db() -> None:
    """Create tables if they don't exist yet. Safe to call on every startup."""
    import db_models  # noqa: F401  (import registers models on Base)
    Base.metadata.create_all(bind=engine)

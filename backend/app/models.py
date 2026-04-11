"""SQLAlchemy models for the AIReadyData control plane.

State is persisted to SQLite by default; swap ``STATE_DB_URL`` to Postgres
in ``.env`` for multi-node deployments.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (JSON, Column, DateTime, Float, ForeignKey, Integer,
                        String, Text, create_engine)
from sqlalchemy.orm import declarative_base, relationship, sessionmaker

from config import get_settings

settings = get_settings()
engine = create_engine(
    settings.state_db_url,
    connect_args={"check_same_thread": False} if settings.state_db_url.startswith("sqlite") else {},
)
SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)
Base = declarative_base()


class Source(Base):
    __tablename__ = "sources"
    id = Column(Integer, primary_key=True)
    name = Column(String, unique=True, nullable=False)
    source_type = Column(String, nullable=False)  # oracle | postgres | sqlite
    connection_kwargs = Column(JSON, nullable=False, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)
    last_discovery = Column(DateTime, nullable=True)
    ai_readiness_score = Column(Float, nullable=True)
    table_count = Column(Integer, nullable=True)
    status = Column(String, default="registered")

    runs = relationship("PipelineRunRow", back_populates="source_ref")


class PipelineRunRow(Base):
    __tablename__ = "pipeline_runs"
    run_id = Column(String, primary_key=True)
    source_id = Column(Integer, ForeignKey("sources.id"))
    source_name = Column(String)
    table = Column(String)
    mode = Column(String)
    status = Column(String)
    started_at = Column(DateTime, default=datetime.utcnow)
    ended_at = Column(DateTime, nullable=True)
    rows_read = Column(Integer, default=0)
    rows_written = Column(Integer, default=0)
    bytes_written = Column(Integer, default=0)
    duration_seconds = Column(Float, default=0.0)
    dq_score = Column(Float, nullable=True)
    error = Column(Text, nullable=True)

    source_ref = relationship("Source", back_populates="runs")


class DQMetricRow(Base):
    __tablename__ = "dq_metrics"
    id = Column(Integer, primary_key=True)
    batch_id = Column(String, index=True)
    table = Column(String, index=True)
    timestamp = Column(DateTime, default=datetime.utcnow)
    score = Column(Float)
    passed = Column(Integer)
    failed = Column(Integer)
    quarantined = Column(Integer)
    breakdown = Column(JSON)


class QuarantineRow(Base):
    __tablename__ = "quarantine"
    id = Column(Integer, primary_key=True)
    source_table = Column(String, index=True)
    record_json = Column(Text)
    failed_rules = Column(JSON)
    failure_timestamp = Column(DateTime, default=datetime.utcnow)


class AlertRow(Base):
    __tablename__ = "pipeline_alerts"
    id = Column(Integer, primary_key=True)
    level = Column(String, default="error")
    component = Column(String)
    table = Column(String, nullable=True)
    message = Column(Text)
    context = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)


def init_db() -> None:
    """Create all tables (idempotent)."""
    Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

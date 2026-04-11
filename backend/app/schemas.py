"""Pydantic request/response schemas for the API."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

try:
    from pydantic import BaseModel, Field
    _PYDANTIC = True
except ImportError:  # pragma: no cover
    _PYDANTIC = False

    class BaseModel:  # type: ignore
        def __init__(self, **kw: Any) -> None:
            for k, v in kw.items():
                setattr(self, k, v)

        def dict(self) -> Dict[str, Any]:
            return {k: v for k, v in self.__dict__.items() if not k.startswith("_")}

        model_dump = dict

    def Field(default=None, **kwargs):  # type: ignore
        return default


class SourceCreate(BaseModel):
    name: str
    source_type: str
    connection_kwargs: Dict[str, Any] = Field(default_factory=dict)


class SourceRead(BaseModel):
    id: int
    name: str
    source_type: str
    created_at: Optional[datetime] = None
    last_discovery: Optional[datetime] = None
    ai_readiness_score: Optional[float] = None
    table_count: Optional[int] = None
    status: str = "registered"


class RunRequest(BaseModel):
    source_id: int
    tables: List[str] = Field(default_factory=list)
    mode: str = "full"  # full | incremental | cdc


class RunRead(BaseModel):
    run_id: str
    source_name: Optional[str] = None
    table: Optional[str] = None
    mode: str
    status: str
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    rows_read: int = 0
    rows_written: int = 0
    duration_seconds: float = 0.0
    dq_score: Optional[float] = None
    error: Optional[str] = None


class DQMetricSummary(BaseModel):
    table: str
    avg_score: float
    latest_score: float
    runs: int
    trend: List[Dict[str, Any]] = Field(default_factory=list)


class QuarantineRead(BaseModel):
    id: int
    source_table: str
    record_json: str
    failed_rules: List[str]
    failure_timestamp: datetime


class LineageNode(BaseModel):
    id: str
    label: str
    layer: str


class LineageEdgeRead(BaseModel):
    source: str
    target: str
    transform: str
    column_mapping: List[Dict[str, str]] = Field(default_factory=list)


class LineageGraph(BaseModel):
    nodes: List[LineageNode]
    edges: List[LineageEdgeRead]


class ROIRequest(BaseModel):
    scale_factor: float = 1.0
    manual_hours_per_table: float = 40.0
    hourly_rate_usd: float = 120.0


class ROIResponse(BaseModel):
    manual_hours_baseline: float
    automated_hours_actual: float
    hours_saved: float
    dollar_savings: float
    pct_reduction: float
    tables_processed: int

"""Pydantic request/response schemas shared across API routers."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class ErrorEnvelope(BaseModel):
    error: ErrorDetail


class ServiceStatus(BaseModel):
    name: str
    status: Literal["up", "down"]
    latency_ms: float | None = None
    detail: str | None = None


class HealthResponse(BaseModel):
    status: Literal["healthy", "degraded", "down"]
    services: list[ServiceStatus]
    checked_at: datetime


class RawObjectSummary(BaseModel):
    key: str
    size: int
    last_modified: datetime
    content: Any | None = None


class RawListResponse(BaseModel):
    source: str
    count: int
    limit: int
    offset: int
    objects: list[RawObjectSummary]


class StagingListResponse(BaseModel):
    dataset: str
    date: str | None
    count: int
    limit: int
    offset: int
    records: list[dict[str, Any]]


class CuratedListResponse(BaseModel):
    table: str
    count: int
    limit: int
    offset: int
    rows: list[dict[str, Any]]


class ZoneStats(BaseModel):
    object_count: int | None = None
    total_bytes: int | None = None
    row_count: int | None = None


class SourceIngestionStats(BaseModel):
    source: str
    last_success_at: datetime | None
    last_status: str | None
    rows_rejected_total: int


class DagStatus(BaseModel):
    dag_id: str
    last_run_state: str | None
    last_run_at: datetime | None


class StatsResponse(BaseModel):
    generated_at: datetime
    cached: bool
    raw: dict[str, ZoneStats]
    staging: dict[str, ZoneStats]
    curated: dict[str, ZoneStats]
    ingestion: list[SourceIngestionStats]
    dags: list[DagStatus]
    current_model_versions: dict[str, str | None]


class IngestRecord(BaseModel):
    station_id: str
    num_bikes_available: int = Field(ge=0)
    num_ebikes_available: int = Field(ge=0)
    num_docks_available: int = Field(ge=0)
    is_renting: bool
    last_reported: datetime


class IngestData(BaseModel):
    records: list[IngestRecord]


class IngestRequest(BaseModel):
    data: IngestData


class IngestResponse(BaseModel):
    batch_id: str
    records_received: int
    records_valid: int
    records_rejected: int
    timings_ms: dict[str, float]
    pipeline: Literal["baseline", "fast"]
    rejected_reasons: list[str] = Field(default_factory=list)

"""GET /curated — query the curated PostgreSQL zone."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Query

from api.models import CuratedListResponse
from lake.clients import postgres
from lake.common.errors import ValidationFailedError
from lake.config import settings

router = APIRouter(tags=["curated"])

Table = Literal["stations", "availability", "counter_counts", "predictions", "anomalies"]

_TABLE_SQL = {
    "stations": "stations",
    "availability": "station_availability",
    "counter_counts": "counter_counts",
    "predictions": "station_predictions",
    "anomalies": "anomalies",
}


@router.get("/curated", response_model=CuratedListResponse)
def list_curated(
    table: Table = Query(...),
    station_id: str | None = Query(None),
    from_: datetime | None = Query(None, alias="from"),
    to: datetime | None = Query(None),
    min_score: float | None = Query(
        None, description="Minimum anomaly score (table=anomalies only)"
    ),
    limit: int = Query(settings.api_default_page_limit, ge=1, le=settings.api_max_page_limit),
    offset: int = Query(0, ge=0),
) -> CuratedListResponse:
    sql_table = _TABLE_SQL[table]
    time_column = {
        "stations": "last_seen",
        "availability": "observed_at",
        "counter_counts": "observed_at",
        "predictions": "predicted_for",
        "anomalies": "observed_at",
    }[table]

    if min_score is not None and table != "anomalies":
        raise ValidationFailedError("min_score is only applicable to table=anomalies")

    where_clauses: list[str] = []
    params: list[object] = []

    if station_id is not None:
        id_column = "entity_id" if table == "anomalies" else "station_id"
        if table == "counter_counts":
            id_column = "counter_id"
        where_clauses.append(f"{id_column} = %s")
        params.append(station_id)
    if from_ is not None:
        where_clauses.append(f"{time_column} >= %s")
        params.append(from_)
    if to is not None:
        where_clauses.append(f"{time_column} <= %s")
        params.append(to)
    if min_score is not None:
        where_clauses.append("score >= %s")
        params.append(min_score)

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    count_query = f"SELECT COUNT(*) AS n FROM {sql_table} {where_sql}"  # noqa: S608 - table name is whitelisted
    total = postgres.fetch_all(count_query, tuple(params))[0]["n"]

    query = (
        f"SELECT * FROM {sql_table} {where_sql} "  # noqa: S608 - table name is whitelisted
        f"ORDER BY {time_column} DESC LIMIT %s OFFSET %s"
    )
    rows = postgres.fetch_all(query, tuple(params) + (limit, offset))

    return CuratedListResponse(table=table, count=total, limit=limit, offset=offset, rows=rows)

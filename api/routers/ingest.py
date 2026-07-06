"""POST /ingest and POST /ingest_fast — advanced-level synchronous ingestion.

Both endpoints share one contract (api.models.IngestRequest/IngestResponse)
and run the full pipeline synchronously: validate -> raw (S3) -> staging
(Parquet) -> curated (Postgres) -> inference. /ingest is a deliberately
straightforward per-record baseline; /ingest_fast applies the optimizations
documented in docs/PERFORMANCE.md. See api/pipeline/ for the implementations.
"""

from __future__ import annotations

from fastapi import APIRouter

from api.models import IngestRequest, IngestResponse
from api.pipeline.ingest_baseline import run_baseline_ingest
from api.pipeline.ingest_fast import run_fast_ingest

router = APIRouter(tags=["ingest"])


@router.post("/ingest", response_model=IngestResponse)
def ingest(request: IngestRequest) -> IngestResponse:
    return run_baseline_ingest(request)


@router.post("/ingest_fast", response_model=IngestResponse)
async def ingest_fast(request: IngestRequest) -> IngestResponse:
    return await run_fast_ingest(request)

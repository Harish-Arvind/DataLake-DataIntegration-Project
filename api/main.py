"""FastAPI application entrypoint — the API Gateway for paris-cycling-lake.

Exposes exactly the endpoints required by the assignment:
GET /raw, /staging, /curated, /health, /stats, POST /ingest, /ingest_fast.
"""

from __future__ import annotations

import time
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.routers import curated, health, ingest, raw, staging, stats
from lake.common.errors import LakeError
from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)

app = FastAPI(
    title="Paris Cycling Lake — API Gateway",
    description=(
        "Read/write gateway over the paris-cycling-lake data lake "
        "(raw on MinIO, staging in Parquet, curated in PostgreSQL)."
    ),
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[settings.api_cors_origins] if settings.api_cors_origins != "*" else ["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def add_process_time_header(request: Request, call_next):
    request_id = str(uuid.uuid4())
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    response.headers["X-Process-Time-Ms"] = f"{duration_ms:.2f}"
    response.headers["X-Request-Id"] = request_id
    return response


@app.exception_handler(LakeError)
async def lake_error_handler(request: Request, exc: LakeError) -> JSONResponse:
    logger.warning("LakeError on %s %s: %s", request.method, request.url.path, exc.message)
    return JSONResponse(status_code=exc.status_code, content=exc.to_envelope())


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "validation_error",
                "message": "Request validation failed.",
                "details": {"errors": exc.errors()},
            }
        },
    )


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(
        status_code=500,
        content={
            "error": {
                "code": "internal_error",
                "message": "An unexpected error occurred.",
                "details": {},
            }
        },
    )


app.include_router(health.router)
app.include_router(stats.router)
app.include_router(raw.router)
app.include_router(staging.router)
app.include_router(curated.router)
app.include_router(ingest.router)


@app.get("/", include_in_schema=False)
def root() -> dict[str, str]:
    return {"name": "paris-cycling-lake API", "docs": "/docs"}

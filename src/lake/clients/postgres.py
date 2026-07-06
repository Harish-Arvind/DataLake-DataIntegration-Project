"""PostgreSQL access for the curated zone, backed by a pooled connection.

Uses `psycopg2` with a small threaded connection pool so the FastAPI app and
Airflow tasks don't pay a fresh-TCP-handshake cost per query. `execute_values`
is used for bulk upserts (see the fast ingestion path).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2 import OperationalError, pool

from lake.common.errors import DependencyUnavailableError, StorageError
from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)

_pool: pool.ThreadedConnectionPool | None = None


def _get_pool() -> pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        try:
            _pool = psycopg2.pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=10,
                dsn=settings.postgres_curated_dsn,
                connect_timeout=5,
            )
        except OperationalError as exc:
            raise DependencyUnavailableError("Cannot connect to PostgreSQL (curated zone)") from exc
    return _pool


@contextmanager
def get_connection() -> Iterator[psycopg2.extensions.connection]:
    conn_pool = _get_pool()
    conn = conn_pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn_pool.putconn(conn)


def fetch_all(query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    try:
        with (
            get_connection() as conn,
            conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur,
        ):
            cur.execute(query, params)
            return [dict(row) for row in cur.fetchall()]
    except DependencyUnavailableError:
        raise
    except OperationalError as exc:
        raise DependencyUnavailableError("PostgreSQL connection lost") from exc
    except psycopg2.Error as exc:
        logger.error("Query failed: %s | %s", query, exc)
        raise StorageError("Curated zone query failed") from exc


def execute(query: str, params: tuple[Any, ...] = ()) -> int:
    try:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return cur.rowcount
    except DependencyUnavailableError:
        raise
    except OperationalError as exc:
        raise DependencyUnavailableError("PostgreSQL connection lost") from exc
    except psycopg2.Error as exc:
        logger.error("Statement failed: %s | %s", query, exc)
        raise StorageError("Curated zone write failed") from exc


def execute_values(query: str, rows: list[tuple[Any, ...]], page_size: int = 500) -> int:
    """Bulk-insert `rows` using `psycopg2.extras.execute_values` — a single
    round trip instead of one INSERT per row. Used by the fast ingestion path
    and by the staging->curated upsert task."""
    if not rows:
        return 0
    try:
        with get_connection() as conn, conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, query, rows, page_size=page_size)
            return cur.rowcount
    except DependencyUnavailableError:
        raise
    except OperationalError as exc:
        raise DependencyUnavailableError("PostgreSQL connection lost") from exc
    except psycopg2.Error as exc:
        logger.error("Bulk statement failed: %s | %s", query, exc)
        raise StorageError("Curated zone bulk write failed") from exc


def health_check() -> bool:
    try:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return True
    except Exception as exc:  # noqa: BLE001 - health check must never raise
        logger.warning("Postgres health check failed: %s", exc)
        return False

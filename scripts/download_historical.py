#!/usr/bin/env python3
"""Downloads the Paris bike-counter CSV export (full, or date-bounded) from
opendata.paris.fr, for anyone who wants to work with more data than the
committed sample (`data/sample/comptage_velo_sample.csv`, a few thousand
rows) provides. Not required for `make demo` — the pipeline runs fully
offline against the sample by default.

Usage:
    python scripts/download_historical.py
    python scripts/download_historical.py --start-date 2026-01-01 --end-date 2026-06-30
    python scripts/download_historical.py --limit 200000 --output data/downloads/full.csv

The full dataset is large (the live catalog reports 800k+ rows at the time
of writing) — --limit defaults to a conservative 50,000 rows so a bare
`python scripts/download_historical.py` doesn't unexpectedly download a
multi-hundred-MB file.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

from lake.config import settings

DEFAULT_OUTPUT = "data/downloads/comptage_velo_historical.csv"
DEFAULT_LIMIT = 50_000


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=15), reraise=True)
def _download(url: str, params: dict) -> bytes:
    with httpx.Client(timeout=120.0) as client:
        resp = client.get(url, params=params)
        resp.raise_for_status()
        return resp.content


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--output", default=DEFAULT_OUTPUT, help=f"Output path (default: {DEFAULT_OUTPUT})"
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_LIMIT,
        help=f"Max rows to fetch (default: {DEFAULT_LIMIT})",
    )
    parser.add_argument("--start-date", default=None, help="ISO date, e.g. 2026-01-01 (inclusive)")
    parser.add_argument("--end-date", default=None, help="ISO date, e.g. 2026-06-30 (inclusive)")
    args = parser.parse_args()

    where_clauses = []
    if args.start_date:
        where_clauses.append(f"date >= '{args.start_date}'")
    if args.end_date:
        where_clauses.append(f"date <= '{args.end_date}T23:59:59'")

    params = {"limit": args.limit, "use_labels": "true", "delimiter": ";"}
    if where_clauses:
        params["where"] = " AND ".join(where_clauses)

    print(f"Downloading up to {args.limit} rows from {settings.counters_dataset_export_url} ...")
    if where_clauses:
        print(f"Filter: {params['where']}")

    try:
        content = _download(settings.counters_dataset_export_url, params)
    except httpx.HTTPError as exc:
        print(f"Download failed: {exc}", file=sys.stderr)
        return 1

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(content)

    row_count = content.count(b"\n") - 1  # minus the header row
    print(f"Wrote {output_path} ({len(content) / 1_000_000:.1f} MB, ~{max(row_count, 0)} rows)")
    print(
        "\nTo ingest this file instead of the sample, trigger the bootstrap DAG with a custom path:\n"
        f'  airflow dags trigger dag_bootstrap_historical --conf \'{{"csv_path": "/opt/airflow/{output_path}"}}\''
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

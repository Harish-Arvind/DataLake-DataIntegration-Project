#!/usr/bin/env python3
"""Benchmarks POST /ingest vs POST /ingest_fast for real, against the
running docker compose stack, and writes the results into
docs/PERFORMANCE.md + docs/assets/benchmark_chart.png.

Protocol (per the assignment): warm up with 3 unmeasured calls per
endpoint, then 20 measured runs per (endpoint x batch size), for batch
sizes 1 and 100. Reports mean/median/p95/std and the speedup percentage.

The primary metric is the pipeline's own reported `timings_ms.total` (the
server-side, end-to-end pipeline execution time), which is what the
assignment asks to be timed; client-observed wall-clock latency (including
HTTP overhead) is also captured and reported for transparency.

Every number in this script's output comes from an actual HTTP call to a
live stack — nothing here is fabricated or hard-coded.
"""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = REPO_ROOT / "docs"
ASSETS_DIR = DOCS_DIR / "assets"

WARMUP_CALLS = 3
MEASURED_CALLS = 20
BATCH_SIZES = (1, 100)
ENDPOINTS = ("/ingest", "/ingest_fast")


def fetch_real_station_ids(base_url: str, limit: int = 200) -> list[str]:
    resp = httpx.get(
        f"{base_url}/curated", params={"table": "stations", "limit": limit}, timeout=30.0
    )
    resp.raise_for_status()
    rows = resp.json()["rows"]
    if not rows:
        raise RuntimeError(
            "No stations found in the curated zone — run `make demo` (or trigger "
            "dag_ingest_velib_realtime) before benchmarking, so /ingest has real "
            "station_ids to validate against."
        )
    return [r["station_id"] for r in rows]


def build_batch(station_ids: list[str], size: int, salt: str) -> dict:
    now = datetime.now(UTC)
    records = []
    for i in range(size):
        station_id = station_ids[i % len(station_ids)]
        # A unique, monotonically distinct timestamp per record/call avoids
        # (station_id, observed_at) upsert collisions across benchmark
        # iterations, so every call performs a genuine INSERT rather than a
        # cheap no-op ON CONFLICT DO NOTHING.
        ts = now - timedelta(seconds=i) + timedelta(microseconds=hash((salt, i)) % 1_000_000)
        records.append(
            {
                "station_id": station_id,
                "num_bikes_available": (i * 3) % 30,
                "num_ebikes_available": i % 5,
                "num_docks_available": max(30 - (i * 3) % 30, 0),
                "is_renting": True,
                "last_reported": ts.isoformat(),
            }
        )
    return {"data": {"records": records}}


def call_once(
    client: httpx.Client, base_url: str, endpoint: str, payload: dict
) -> tuple[float, float]:
    """Returns (client_wall_ms, server_reported_total_ms)."""
    start = time.perf_counter()
    resp = client.post(f"{base_url}{endpoint}", json=payload, timeout=120.0)
    wall_ms = (time.perf_counter() - start) * 1000
    resp.raise_for_status()
    body = resp.json()
    return wall_ms, body["timings_ms"]["total"]


def summarize(values: list[float]) -> dict[str, float]:
    sorted_values = sorted(values)
    p95_index = min(len(sorted_values) - 1, int(round(0.95 * (len(sorted_values) - 1))))
    return {
        "mean": statistics.mean(values),
        "median": statistics.median(values),
        "p95": sorted_values[p95_index],
        "std": statistics.pstdev(values) if len(values) > 1 else 0.0,
    }


def run_benchmark(base_url: str) -> dict:
    station_ids = fetch_real_station_ids(base_url)
    results: dict[str, dict[int, dict[str, list[float]]]] = {ep: {} for ep in ENDPOINTS}

    with httpx.Client() as client:
        for endpoint in ENDPOINTS:
            for batch_size in BATCH_SIZES:
                print(
                    f"==> {endpoint} batch={batch_size}: warming up ({WARMUP_CALLS} calls)...",
                    file=sys.stderr,
                )
                for i in range(WARMUP_CALLS):
                    payload = build_batch(
                        station_ids, batch_size, salt=f"warmup-{endpoint}-{batch_size}-{i}"
                    )
                    call_once(client, base_url, endpoint, payload)

                print(
                    f"==> {endpoint} batch={batch_size}: measuring ({MEASURED_CALLS} calls)...",
                    file=sys.stderr,
                )
                wall_times, server_times = [], []
                for i in range(MEASURED_CALLS):
                    payload = build_batch(
                        station_ids,
                        batch_size,
                        salt=f"measured-{endpoint}-{batch_size}-{i}-{uuid.uuid4()}",
                    )
                    wall_ms, server_ms = call_once(client, base_url, endpoint, payload)
                    wall_times.append(wall_ms)
                    server_times.append(server_ms)

                results[endpoint][batch_size] = {"wall_ms": wall_times, "server_ms": server_times}

    return results


def compute_summary_table(results: dict) -> list[dict]:
    rows = []
    for batch_size in BATCH_SIZES:
        baseline = summarize(results["/ingest"][batch_size]["server_ms"])
        fast = summarize(results["/ingest_fast"][batch_size]["server_ms"])
        speedup_pct = (baseline["mean"] - fast["mean"]) / baseline["mean"] * 100
        rows.append(
            {
                "batch_size": batch_size,
                "baseline": baseline,
                "fast": fast,
                "speedup_pct": speedup_pct,
            }
        )
    return rows


def render_markdown(rows: list[dict], machine_info: dict) -> str:
    lines = [
        "<!-- AUTO-GENERATED by scripts/benchmark.py — do not edit by hand. Re-run `make bench` to refresh. -->",
        "",
        "# Résultats de performance — `/ingest` vs `/ingest_fast`",
        "",
        f"Généré le {datetime.now(UTC).isoformat()} contre la stack Docker locale.",
        "",
        "## Machine de test",
        "",
        f"- OS: {machine_info['os']}",
        f"- Processeur: {machine_info['processor'] or 'n/a'} ({machine_info['cpu_count']} coeurs logiques)",
        f"- Python: {machine_info['python_version']}",
        "",
        "Les valeurs absolues dépendent de la machine ; c'est le **ratio** "
        "(pourcentage de gain) qui doit être comparé d'un environnement à l'autre.",
        "",
        "## Résultats (temps d'exécution du pipeline, rapporté par le serveur — `timings_ms.total`)",
        "",
        "| Batch size | Pipeline | Mean (ms) | Median (ms) | P95 (ms) | Std (ms) | Speedup |",
        "|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        b, f = row["baseline"], row["fast"]
        lines.append(
            f"| {row['batch_size']} | `/ingest` (baseline) | {b['mean']:.2f} | {b['median']:.2f} | "
            f"{b['p95']:.2f} | {b['std']:.2f} | — |"
        )
        lines.append(
            f"| {row['batch_size']} | `/ingest_fast` | {f['mean']:.2f} | {f['median']:.2f} | "
            f"{f['p95']:.2f} | {f['std']:.2f} | **{row['speedup_pct']:.1f}%** |"
        )
    lines += [
        "",
        "## Résumé",
        "",
    ]
    for row in rows:
        verdict = (
            "✅ objectif (>=30%) atteint" if row["speedup_pct"] >= 30 else "❌ objectif non atteint"
        )
        lines.append(
            f"- Batch={row['batch_size']}: **{row['speedup_pct']:.1f}%** plus rapide — {verdict}"
        )
    lines += [
        "",
        "![Benchmark chart](assets/benchmark_chart.png)",
        "",
        "## Méthodologie",
        "",
        f"- {WARMUP_CALLS} appels d'échauffement (non mesurés) par (endpoint, taille de batch).",
        f"- {MEASURED_CALLS} appels mesurés par (endpoint, taille de batch).",
        "- Chaque appel utilise des `station_id` réels (issus de la zone curated) et un "
        "`last_reported` unique, pour que chaque appel déclenche un véritable INSERT "
        "plutôt qu'un `ON CONFLICT DO NOTHING` artificiellement rapide.",
        "- La métrique rapportée est `timings_ms.total`, calculée côté serveur par le "
        "pipeline lui-même (voir `api/pipeline/ingest_baseline.py` et `api/pipeline/ingest_fast.py`).",
        "- Voir `docs/CHOIX_TECHNIQUES.md` pour le détail de chaque optimisation appliquée "
        "dans `/ingest_fast` et pourquoi elle accélère le pipeline.",
        "",
    ]
    return "\n".join(lines)


def render_chart(rows: list[dict], output_path: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    batch_labels = [str(r["batch_size"]) for r in rows]
    baseline_means = [r["baseline"]["mean"] for r in rows]
    fast_means = [r["fast"]["mean"] for r in rows]

    x = range(len(rows))
    width = 0.35

    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.bar(
        [i - width / 2 for i in x],
        baseline_means,
        width,
        label="/ingest (baseline)",
        color="#6b7280",
    )
    ax.bar([i + width / 2 for i in x], fast_means, width, label="/ingest_fast", color="#2563eb")

    for i, row in enumerate(rows):
        ax.annotate(
            f"-{row['speedup_pct']:.0f}%",
            xy=(i, max(row["baseline"]["mean"], row["fast"]["mean"])),
            xytext=(0, 6),
            textcoords="offset points",
            ha="center",
            fontsize=10,
            fontweight="bold",
        )

    ax.set_xticks(list(x))
    ax.set_xticklabels([f"batch={label}" for label in batch_labels])
    ax.set_ylabel("Pipeline execution time (ms, mean)")
    ax.set_yscale("log")
    ax.set_title("/ingest vs /ingest_fast — pipeline execution time")
    ax.legend()
    fig.tight_layout()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument(
        "--json-out", default=None, help="Optional path to dump raw results as JSON"
    )
    args = parser.parse_args()

    print(f"Benchmarking {args.base_url} ...", file=sys.stderr)
    results = run_benchmark(args.base_url)
    rows = compute_summary_table(results)

    machine_info = {
        "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "processor": platform.processor(),
        "cpu_count": __import__("os").cpu_count(),
        "python_version": platform.python_version(),
    }

    markdown = render_markdown(rows, machine_info)
    (DOCS_DIR / "PERFORMANCE.md").write_text(markdown, encoding="utf-8")
    render_chart(rows, ASSETS_DIR / "benchmark_chart.png")

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps({"results": results, "summary": rows}, indent=2, default=str)
        )

    print("\n" + markdown)
    print(
        f"\nWritten to {DOCS_DIR / 'PERFORMANCE.md'} and {ASSETS_DIR / 'benchmark_chart.png'}",
        file=sys.stderr,
    )

    for row in rows:
        if row["speedup_pct"] < 30:
            print(
                f"WARNING: speedup for batch={row['batch_size']} is below the 30% target",
                file=sys.stderr,
            )

    return 0


if __name__ == "__main__":
    sys.exit(main())

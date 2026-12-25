"""SMARD (Bundesnetzagentur) ingestion.

SMARD serves each series as weekly JSON chunks, plus an index listing the chunk start times.
Recent chunks are revised as data arrives, so the newest ones are always fetched again.
"""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa

from . import storage
from .config import Series
from .http import get

BASE_URL = os.environ.get("SMARD_BASE_URL", "https://www.smard.de/app/chart_data")
TABLE = "smard"
REFRESH_CHUNKS = 6

SCHEMA = pa.schema(
    [
        ("filter_id", pa.int32()),
        ("region", pa.string()),
        ("resolution", pa.string()),
        ("chunk_ts", pa.int64()),
        ("ts_ms", pa.int64()),
        ("value", pa.float64()),
        ("source_url", pa.string()),
        ("ingested_at", pa.timestamp("us")),
    ]
)


def index_url(s: Series) -> str:
    return f"{BASE_URL}/{s.filter_id}/{s.region}/index_{s.resolution}.json"


def chunk_url(s: Series, chunk: int) -> str:
    name = f"{s.filter_id}_{s.region}_{s.resolution}_{chunk}.json"
    return f"{BASE_URL}/{s.filter_id}/{s.region}/{name}"


def select_chunks(
    available: list[int], landed: set[int], start: date, refresh: int = REFRESH_CHUNKS
) -> list[int]:
    """Chunks covering `start` onwards that are new, or recent enough to be revised."""
    # A chunk covers one week, so the one holding `start` begins up to 8 days earlier (UTC slack).
    cutoff = datetime(start.year, start.month, start.day, tzinfo=UTC) - timedelta(days=8)
    in_range = sorted(c for c in available if c >= cutoff.timestamp() * 1000)
    recent = set(in_range[-refresh:]) if refresh else set()
    return [c for c in in_range if c not in landed or c in recent]


def parse_chunk(s: Series, chunk: int, payload: dict, ingested_at: datetime) -> list[dict]:
    """One row per point. Nulls (not published yet) are kept: bronze mirrors the source."""
    url = chunk_url(s, chunk)
    return [
        {
            "filter_id": s.filter_id,
            "region": s.region,
            "resolution": s.resolution,
            "chunk_ts": chunk,
            "ts_ms": int(ts),
            "value": None if value is None else float(value),
            "source_url": url,
            "ingested_at": ingested_at,
        }
        for ts, value in payload["series"]
    ]


def ingest(
    http: httpx.Client,
    bronze: Path,
    run_id: str,
    series: list[Series],
    start: date,
    full_refresh: bool = False,
) -> int:
    ingested_at = datetime.now(UTC).replace(tzinfo=None)
    landed: dict[str, set[int]] = {}
    if not full_refresh:
        for fid, region, res, chunk in storage.distinct(
            bronze, TABLE, "filter_id, region, resolution, chunk_ts"
        ):
            landed.setdefault(Series(fid, region, res).key, set()).add(chunk)

    def plan(s: Series) -> list[tuple[Series, int]]:
        available = get(http, index_url(s)).json()["timestamps"]
        return [(s, c) for c in select_chunks(available, landed.get(s.key, set()), start)]

    def fetch(job: tuple[Series, int]) -> list[dict]:
        s, chunk = job
        return parse_chunk(s, chunk, get(http, chunk_url(s, chunk)).json(), ingested_at)

    with ThreadPoolExecutor(8) as pool:
        jobs = [job for planned in pool.map(plan, series) for job in planned]
        rows = [row for chunk_rows in pool.map(fetch, jobs) for row in chunk_rows]
    if rows:
        storage.append(bronze, TABLE, run_id, pa.Table.from_pylist(rows, schema=SCHEMA))
    print(f"smard: {len(jobs)} chunks, {len(rows):,} rows")
    return len(rows)

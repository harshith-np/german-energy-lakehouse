"""Append-only bronze storage: every run adds one immutable Parquet file per table."""

import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def new_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")


def append(bronze: Path, table: str, run_id: str, data: pa.Table) -> Path:
    """Write atomically, so a crash never leaves a half-written file for dbt to read."""
    target = bronze / table / f"run={run_id}" / "part-0.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".tmp")
    pq.write_table(data, tmp, compression="zstd")
    os.replace(tmp, target)
    return target


def distinct(bronze: Path, table: str, columns: str) -> set[tuple]:
    """Distinct values already landed in a bronze table; empty if it does not exist yet."""
    if not any((bronze / table).glob("run=*/*.parquet")):
        return set()
    glob = (bronze / table / "run=*" / "*.parquet").as_posix()
    with duckdb.connect() as con:
        return set(
            con.execute(f"select distinct {columns} from read_parquet(?)", [glob]).fetchall()
        )

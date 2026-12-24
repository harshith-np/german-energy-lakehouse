"""Cut a small bronze sample from a real load, so CI can run dbt offline.

Covers 29 September to 2 November 2025: the switch to 15-minute prices, negative prices and the
end of daylight saving time. Usage: `uv run python tests/make_fixture.py` after an ingest.
"""

from pathlib import Path

import duckdb

from energy_lakehouse.config import lakehouse_dir

OUT = Path(__file__).parent / "fixtures" / "bronze"
FILTERS = {
    "smard": "epoch_ms(ts_ms) >= '2025-09-28 22:00' and epoch_ms(ts_ms) < '2025-11-02 23:00'",
    "dwd_wind": "mess_datum[:8] between '20250928' and '20251102'",
    "dwd_air_temperature": "mess_datum[:8] between '20250928' and '20251102'",
    "dwd_solar": "mess_datum[:8] between '20250928' and '20251102'",
}

for table, condition in FILTERS.items():
    source = (lakehouse_dir() / "bronze" / table / "run=*" / "*.parquet").as_posix()
    target = OUT / table / "run=fixture" / "part-0.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    duckdb.sql(
        f"""copy (select * exclude (run) from read_parquet('{source}', hive_partitioning = true)
                  where {condition} order by all)
            to '{target.as_posix()}' (format parquet, compression zstd)"""
    )
    print(table, target.stat().st_size // 1024, "KB")

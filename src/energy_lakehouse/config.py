"""Paths, stations and series. The SMARD series list lives in the dbt seed."""

import csv
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "dbt"
DEFAULT_START = date(2023, 1, 1)


def lakehouse_dir() -> Path:
    return Path(os.environ.get("LAKEHOUSE_DIR", PROJECT_ROOT / "data")).resolve()


@dataclass(frozen=True)
class Series:
    filter_id: int
    region: str
    resolution: str

    @property
    def key(self) -> str:
        return f"{self.filter_id}/{self.region}/{self.resolution}"


def _seed(name: str) -> list[dict[str, str]]:
    with (DBT_DIR / "seeds" / name).open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def smard_series() -> list[Series]:
    return [
        Series(int(r["filter_id"]), r["region"], r["resolution"]) for r in _seed("smard_series.csv")
    ]


def dwd_stations() -> list[str]:
    return [r["station_id"].zfill(5) for r in _seed("dwd_stations.csv")]

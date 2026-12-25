"""DWD Climate Data Center ingestion: hourly wind, air temperature and solar radiation.

Wind and temperature come as a quality-controlled `historical` archive plus a rolling `recent`
one. Solar is a single archive per station that DWD updates about once a month.
Values land as the strings DWD wrote; typing and missing-value handling belong to silver.
"""

import csv
import hashlib
import io
import os
import re
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa

from . import storage
from .http import get

BASE_URL = os.environ.get(
    "DWD_BASE_URL",
    "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly",
)


@dataclass(frozen=True)
class Parameter:
    name: str
    code: str
    folders: tuple[str, ...]
    columns: tuple[str, ...]

    @property
    def table(self) -> str:
        return f"dwd_{self.name}"


PARAMETERS = (
    Parameter("wind", "FF", ("historical/", "recent/"), ("QN_3", "F", "D")),
    Parameter("air_temperature", "TU", ("historical/", "recent/"), ("QN_9", "TT_TU", "RF_TU")),
    Parameter("solar", "ST", ("",), ("QN_592", "FD_LBERG", "FG_LBERG", "SD_LBERG")),
)


def list_archives(
    listing: str, parameter: Parameter, stations: list[str], start: date
) -> list[str]:
    """Archive names for our stations, skipping historical ones that end before `start`."""
    pattern = rf'href="(stundenwerte_{parameter.code}_(\d{{5}})(?:_\d{{8}}_(\d{{8}}))?_\w+\.zip)"'
    return sorted(
        name
        for name, station, end in set(re.findall(pattern, listing))
        if station in stations and (not end or end >= start.strftime("%Y%m%d"))
    )


def parse_archive(content: bytes, parameter: Parameter, start: date) -> list[dict]:
    """Rows of the `produkt_*` file from the day before `start` (local midnight is 23:00 UTC)."""
    first = (start - timedelta(days=1)).strftime("%Y%m%d")
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        products = [n for n in archive.namelist() if n.startswith("produkt_")]
        if len(products) != 1:
            raise ValueError(f"expected one produkt file, found {products}")
        text = archive.read(products[0]).decode("latin-1")
    reader = csv.reader(io.StringIO(text), delimiter=";")
    header = [h.strip() for h in next(reader)]
    wanted = ("STATIONS_ID", "MESS_DATUM", *parameter.columns)
    missing = set(wanted) - set(header)
    if missing:
        raise ValueError(f"DWD {parameter.name} file lacks columns {sorted(missing)}")
    index = [(c.lower(), header.index(c)) for c in wanted]
    when = header.index("MESS_DATUM")
    return [
        {column: line[i].strip() for column, i in index}
        for line in reader
        if len(line) >= len(header) - 1 and line[when].strip()[:8] >= first
    ]


def schema(parameter: Parameter) -> pa.Schema:
    raw = ("stations_id", "mess_datum", *(c.lower() for c in parameter.columns))
    return pa.schema(
        [(c, pa.string()) for c in raw]
        + [
            ("source_url", pa.string()),
            ("source_sha256", pa.string()),
            ("ingested_at", pa.timestamp("us")),
        ]
    )


def ingest(
    http: httpx.Client,
    bronze: Path,
    run_id: str,
    stations: list[str],
    start: date,
    full_refresh: bool = False,
) -> int:
    ingested_at = datetime.now(UTC).replace(tzinfo=None)
    total = 0
    for parameter in PARAMETERS:
        landed = (
            set()
            if full_refresh
            else storage.distinct(bronze, parameter.table, "source_url, source_sha256")
        )
        landed_urls = {url for url, _ in landed}
        urls = []
        for folder in parameter.folders:
            base = f"{BASE_URL}/{parameter.name}/{folder}"
            names = list_archives(get(http, base).text, parameter, stations, start)
            found = {name.split("_")[2] for name in names}
            if folder != "historical/" and (absent := set(stations) - found):
                raise RuntimeError(f"DWD {parameter.name}: no archive for stations {absent}")
            # Historical file names carry their end date, so a known name is a known file.
            urls += [
                base + n for n in names if folder != "historical/" or base + n not in landed_urls
            ]

        def fetch(url: str, parameter=parameter, landed=landed) -> list[dict]:
            content = get(http, url).content
            sha = hashlib.sha256(content).hexdigest()
            if (url, sha) in landed:
                return []
            meta = {"source_url": url, "source_sha256": sha, "ingested_at": ingested_at}
            return [row | meta for row in parse_archive(content, parameter, start)]

        with ThreadPoolExecutor(6) as pool:
            rows = [row for part in pool.map(fetch, urls) for row in part]
        if rows:
            table = pa.Table.from_pylist(rows, schema=schema(parameter))
            storage.append(bronze, parameter.table, run_id, table)
        print(f"dwd {parameter.name}: {len(urls)} archives, {len(rows):,} new rows")
        total += len(rows)
    return total

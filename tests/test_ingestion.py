import io
import zipfile
from datetime import UTC, date, datetime

import duckdb
import httpx
import pytest

from energy_lakehouse import dwd, smard, storage
from energy_lakehouse.config import Series, dwd_stations, smard_series
from energy_lakehouse.http import get

WEEK = 7 * 24 * 3600 * 1000
FIRST = int(datetime(2022, 12, 25, 23, tzinfo=UTC).timestamp() * 1000)
LOAD = Series(410, "DE", "hour")
WIND, TEMPERATURE, SOLAR = dwd.PARAMETERS


def mock_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_seeds_are_consistent():
    keys = [s.key for s in smard_series()]
    assert len(keys) == len(set(keys)) == 16
    assert all(len(s) == 5 for s in dwd_stations())


def test_select_chunks_covers_start_and_refreshes_recent():
    available = [FIRST - WEEK * 5] + [FIRST + WEEK * i for i in range(10)]
    start = date(2023, 1, 1)
    first_load = smard.select_chunks(available, set(), start)
    assert first_load == available[1:], "the week containing 1 January is included, older is not"
    later = smard.select_chunks(available, set(first_load), start, refresh=2)
    assert later == available[-2:]
    hole = set(first_load) - {available[3]}
    assert available[3] in smard.select_chunks(available, hole, start, refresh=2)


def test_parse_chunk_keeps_nulls():
    rows = smard.parse_chunk(LOAD, 1, {"series": [[1, 5], [2, None]]}, datetime(2024, 1, 1))
    assert [r["value"] for r in rows] == [5.0, None]


def smard_handler(request: httpx.Request) -> httpx.Response:
    if "index_" in request.url.path:
        return httpx.Response(200, json={"timestamps": [FIRST + WEEK * i for i in range(10)]})
    chunk = int(request.url.path.rsplit("_", 1)[1].removesuffix(".json"))
    return httpx.Response(200, json={"series": [[chunk, 1.0]]})


def test_smard_ingest_is_incremental_and_append_only(tmp_path):
    http = mock_client(smard_handler)
    start = date(2023, 1, 1)
    assert smard.ingest(http, tmp_path, "a", [LOAD], start) == 10
    before = (tmp_path / "smard/run=a/part-0.parquet").read_bytes()
    assert smard.ingest(http, tmp_path, "b", [LOAD], start) == smard.REFRESH_CHUNKS
    assert (tmp_path / "smard/run=a/part-0.parquet").read_bytes() == before
    assert smard.ingest(http, tmp_path, "c", [LOAD], start, full_refresh=True) == 10


def test_failed_download_lands_nothing(tmp_path):
    def handler(request):
        if "index_" in request.url.path:
            return smard_handler(request)
        return httpx.Response(404)

    with pytest.raises(httpx.HTTPStatusError):
        smard.ingest(mock_client(handler), tmp_path, "a", [LOAD], date(2023, 1, 1))
    assert not list(tmp_path.rglob("*.parquet"))


def test_get_retries_transient_errors_only():
    calls = []

    def flaky(request):
        calls.append(1)
        return httpx.Response(503 if len(calls) < 3 else 200, text="ok")

    assert get(mock_client(flaky), "https://x.test", backoff=0).text == "ok"
    assert len(calls) == 3

    calls.clear()

    def missing(request):
        calls.append(1)
        return httpx.Response(404)

    with pytest.raises(httpx.HTTPStatusError):
        get(mock_client(missing), "https://x.test", backoff=0)
    assert len(calls) == 1


def archive(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("Metadaten_x.txt", "ignored")
        z.writestr("produkt_ff_stunde.txt", text)
    return buffer.getvalue()


WIND_FILE = """STATIONS_ID;MESS_DATUM;QN_3;   F;   D;eor
        691;2022123000;   10;   1.2; 110;eor
        691;2022123123;   10;   2.4; 130;eor
        691;2023010100;   10;  -999;-999;eor
"""


def test_parse_archive_trims_filters_and_keeps_raw_missing_values():
    rows = dwd.parse_archive(archive(WIND_FILE), WIND, date(2023, 1, 1))
    assert rows == [
        {"stations_id": "691", "mess_datum": "2022123123", "qn_3": "10", "f": "2.4", "d": "130"},
        {"stations_id": "691", "mess_datum": "2023010100", "qn_3": "10", "f": "-999", "d": "-999"},
    ]


def test_parse_archive_rejects_changed_layout():
    with pytest.raises(ValueError, match="lacks columns"):
        dwd.parse_archive(archive("STATIONS_ID;MESS_DATUM;X;eor\n"), WIND, date(2023, 1, 1))


def test_list_archives_filters_station_and_period():
    names = [
        "stundenwerte_FF_00691_19260101_20251231_hist.zip",
        "stundenwerte_FF_00691_19260101_20101231_hist.zip",
        "stundenwerte_FF_00003_19370101_20251231_hist.zip",
    ]
    listing = "".join(f'<a href="{n}">{n}</a>' for n in names)
    assert dwd.list_archives(listing, WIND, ["00691"], date(2023, 1, 1)) == names[:1]
    solar = '<a href="stundenwerte_ST_00691_row.zip">x</a>'
    assert dwd.list_archives(solar, SOLAR, ["00691"], date(2023, 1, 1)) == [
        "stundenwerte_ST_00691_row.zip"
    ]


def test_dwd_ingest_skips_unchanged_archives_and_fails_on_missing_station(tmp_path, monkeypatch):
    monkeypatch.setattr(dwd, "PARAMETERS", (WIND,))
    content = archive(WIND_FILE)

    def handler(request):
        if request.url.path.endswith(".zip"):
            return httpx.Response(200, content=content)
        if "historical" in request.url.path:
            return httpx.Response(200, text="")
        return httpx.Response(200, text='<a href="stundenwerte_FF_00691_akt.zip">x</a>')

    http = mock_client(handler)
    start = date(2023, 1, 1)
    assert dwd.ingest(http, tmp_path, "a", ["00691"], start) == 2
    assert dwd.ingest(http, tmp_path, "b", ["00691"], start) == 0
    with pytest.raises(RuntimeError, match="no archive"):
        dwd.ingest(http, tmp_path, "c", ["00691", "99999"], start)


def test_storage_distinct_on_missing_table(tmp_path):
    assert storage.distinct(tmp_path, "nothing", "a") == set()


def test_fixture_covers_the_cases_ci_relies_on():
    path = "tests/fixtures/bronze/smard/run=fixture/part-0.parquet"
    negative, resolutions = duckdb.sql(
        f"""select count(*) filter (where filter_id = 4169 and value < 0),
                   count(distinct resolution) from read_parquet('{path}')"""
    ).fetchall()[0]
    assert negative > 0 and resolutions == 2

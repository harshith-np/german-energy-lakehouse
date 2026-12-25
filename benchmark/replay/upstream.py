"""Offline stand-ins for SMARD and DWD, serving the five weeks stored in tests/fixtures.

`drift` changes what the servers return, to imitate an upstream API change or outage.
"""

import io
import json
import threading
import zipfile
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import duckdb

BRONZE = Path(__file__).parent / "bronze"
DWD_COLUMNS = {
    "wind": ["qn_3", "f", "d"],
    "air_temperature": ["qn_9", "tt_tu", "rf_tu"],
    "solar": ["qn_592", "fd_lberg", "fg_lberg", "sd_lberg"],
}


def rows(table: str) -> list[dict]:
    with duckdb.connect() as con:
        cursor = con.execute(f"select * from read_parquet('{BRONZE}/{table}/*/*.parquet')")
        names = [c[0] for c in cursor.description]
        return [dict(zip(names, r, strict=True)) for r in cursor.fetchall()]


def smard_pages(drift: str | None) -> dict[str, bytes]:
    chunks: dict[tuple, dict[int, list]] = defaultdict(lambda: defaultdict(list))
    for r in rows("smard"):
        key = (r["filter_id"], r["region"], r["resolution"])
        chunks[key][r["chunk_ts"]].append([r["ts_ms"], r["value"]])
    # Nuclear has no data in this period, but its index exists.
    chunks.setdefault((1224, "DE", "hour"), {})
    pages = {}
    for (fid, region, resolution), by_chunk in chunks.items():
        base = f"/smard/{fid}/{region}"
        index = {"timestamps": sorted(by_chunk)}
        pages[f"{base}/index_{resolution}.json"] = json.dumps(index).encode()
        for chunk, points in by_chunk.items():
            points = sorted(points)
            body: dict = {"meta_data": {"version": 1}, "series": points}
            if drift == "smard_key_renamed":
                body = {"meta_data": {"version": 2}, "data": points}
            elif drift == "smard_points_as_objects":
                body["series"] = [{"timestamp": t, "value": v} for t, v in points]
            elif drift == "smard_corrupt_prices" and fid == 4169:
                body["series"] = [[t, None if v is None else v * 1000] for t, v in points]
            pages[f"{base}/{fid}_{region}_{resolution}_{chunk}.json"] = json.dumps(body).encode()
    return pages


def dwd_pages(drift: str | None) -> dict[str, bytes]:
    pages: dict[str, bytes] = {}
    listings: dict[str, list[str]] = defaultdict(list)
    for parameter, columns in DWD_COLUMNS.items():
        archives = defaultdict(list)
        for r in rows(f"dwd_{parameter}"):
            archives[urlparse(r["source_url"]).path.split("/hourly/")[1]].append(r)
        for folder in ("",) if parameter == "solar" else ("historical/", "recent/"):
            listings.setdefault(f"/dwd/{parameter}/{folder}", [])
        for path, lines in archives.items():
            folder, name = path.rsplit("/", 1)
            header = ["STATIONS_ID", "MESS_DATUM", *(c.upper() for c in columns)]
            if drift == "dwd_column_renamed":
                header = ["FF" if h == "F" else h for h in header]
            text = ";".join([*header, "eor"]) + "\n"
            for r in sorted(lines, key=lambda r: r["mess_datum"]):
                values = [r["stations_id"].rjust(11), r["mess_datum"], *(r[c] for c in columns)]
                text += ";".join([*values, "eor"]) + "\n"
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
                z.writestr(f"produkt_{name[:-4]}.txt", text)
            content = buffer.getvalue()
            if drift == "dwd_truncated_archives" and parameter == "solar":
                content = content[: len(content) // 2]
            pages[f"/dwd/{folder}/{name}"] = content
            listings[f"/dwd/{folder}/"].append(name)
    for folder, names in listings.items():
        links = (f'<a href="{n}">{n}</a>' for n in sorted(names))
        pages[folder] = "\n".join(links).encode()
    return pages


def serve(drift: str | None, port: int) -> ThreadingHTTPServer:
    pages = smard_pages(drift) | dwd_pages(drift)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = pages.get(self.path)
            status = 200 if body is not None else 404
            if drift == "smard_outage" and self.path.startswith("/smard/"):
                status, body = 503, b"Service Unavailable"
            self.send_response(status)
            self.send_header("Content-Length", str(len(body or b"")))
            self.end_headers()
            self.wfile.write(body or b"")

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server

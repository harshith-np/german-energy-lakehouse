"""Command line entry point: `lakehouse ingest | build | dashboard | run`."""

import argparse
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

from . import dashboard, dwd, smard, storage
from .config import DBT_DIR, DEFAULT_START, PROJECT_ROOT, dwd_stations, lakehouse_dir, smard_series
from .http import client


def ingest(start: date, full_refresh: bool, source: str = "all") -> None:
    bronze = lakehouse_dir() / "bronze"
    run_id = storage.new_run_id()
    with client() as http:
        if source in ("smard", "all"):
            smard.ingest(http, bronze, run_id, smard_series(), start, full_refresh)
        if source in ("dwd", "all"):
            dwd.ingest(http, bronze, run_id, dwd_stations(), start, full_refresh)


LAYERS = {"all": [], "silver": ["--exclude", "gold"], "gold": ["--select", "gold"]}


def build(layer: str = "all") -> None:
    """Run seeds, models and tests. dbt stops downstream models when a test fails.

    `silver` covers everything up to silver: seeds, bronze views and silver models.
    """
    root = lakehouse_dir()
    for folder in ("silver", "gold"):
        (root / folder).mkdir(parents=True, exist_ok=True)
    env = os.environ | {"LAKEHOUSE_DIR": root.as_posix(), "PYTHONUTF8": "1"}
    command = [
        sys.executable, "-c", "from dbt.cli.main import cli; cli()", "build",
        "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), *LAYERS[layer],
    ]  # fmt: skip
    result = subprocess.run(command, env=env, cwd=PROJECT_ROOT)
    if result.returncode:
        raise SystemExit(result.returncode)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name, text in (
        ("ingest", "download SMARD and DWD data into bronze"),
        ("build", "build and test silver and gold with dbt"),
        ("dashboard", "render the dashboard from gold"),
        ("run", "ingest, build and render"),
    ):
        p = sub.add_parser(name, help=text)
        if name in ("ingest", "run"):
            p.add_argument("--start", type=date.fromisoformat, default=DEFAULT_START)
            p.add_argument("--source", choices=["smard", "dwd", "all"], default="all")
            p.add_argument("--full-refresh", action="store_true", help="fetch every chunk again")
        if name in ("build", "run"):
            p.add_argument("--layer", choices=list(LAYERS), default="all")
        if name in ("dashboard", "run"):
            p.add_argument("--out", type=Path, default=PROJECT_ROOT / "site" / "index.html")
    args = parser.parse_args(argv)

    if args.command in ("ingest", "run"):
        ingest(args.start, args.full_refresh, args.source)
    if args.command in ("build", "run"):
        build(args.layer)
    if args.command in ("dashboard", "run"):
        print(f"dashboard: {dashboard.render(lakehouse_dir() / 'gold', args.out)}")


if __name__ == "__main__":
    main()

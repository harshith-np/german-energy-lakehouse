"""Container entry point: run the real Airflow DAG once and record what happened in /out.

Writes run.log (scheduler view), logs/<task>.log and status.json. The status includes a
fingerprint of the gold tables, which tells a real repair from one that only looks green.
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import duckdb

OUT = Path("/out")
PORT = 9099


def fingerprint(lake: Path) -> dict | None:
    """Row count plus a sum per column for every gold table; None if a table is missing."""
    expected = [
        "agg_generation_mix_monthly", "agg_negative_prices_by_hour",
        "agg_negative_prices_by_renewable_share", "agg_negative_prices_by_weather",
        "agg_power_daily", "agg_power_monthly", "fct_power_hourly",
    ]  # fmt: skip
    result = {}
    with duckdb.connect() as con:
        for table in expected:
            path = lake / "gold" / f"{table}.parquet"
            if not path.exists():
                return None
            source = f"read_parquet('{path}')"
            entry = {"rows": con.execute(f"select count(*) from {source}").fetchall()[0][0]}
            for name, kind, *_ in con.execute(f"describe select * from {source}").fetchall():
                if kind.startswith(("TIMESTAMP", "DATE")):
                    value = f'epoch("{name}"::timestamp)'
                elif kind == "VARCHAR":
                    value = f'hash("{name}") % 1000003'
                else:
                    value = f'"{name}"'
                total, filled = con.execute(
                    f'select coalesce(sum(({value})::double), 0), count("{name}") from {source}'
                ).fetchall()[0]
                entry[name] = [float(f"{total:.9g}"), filled]
            result[table] = entry
    result["dashboard"] = {"rows": int((lake / "site" / "index.html").exists())}
    return result


def clean(line: str) -> str:
    """Drop colour codes and logger metadata that Airflow adds to every line."""
    line = re.sub(r"\x1b\[[0-9;]*m|\[0m|\[3\dm", "", line)
    return re.sub(
        r"\s+\[(airflow\.task|task|py\.warnings)\S*\].*? ?loc=\S+(?= |$)", "", line
    ).rstrip()


def split_by_task(log: str) -> dict[str, str]:
    parts = re.split(r"(?m)^.*\[DAG TEST\] starting task_id=(\w+).*$", log)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def main() -> None:
    options = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {}
    env = dict(os.environ)
    if options.get("replay", True):
        import upstream

        upstream.serve(options.get("drift"), PORT)
        env |= {
            "SMARD_BASE_URL": f"http://127.0.0.1:{PORT}/smard",
            "DWD_BASE_URL": f"http://127.0.0.1:{PORT}/dwd",
        }
    run = subprocess.run(
        ["airflow", "dags", "test", "energy_lakehouse"],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
    )  # fmt: skip
    log = run.stdout
    imports = subprocess.run(
        ["python", "-c", IMPORT_CHECK],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
    ).stdout if run.returncode else ""  # fmt: skip

    log = "\n".join(clean(line) for line in (log + imports).splitlines()) + "\n"
    (OUT / "logs").mkdir(exist_ok=True)
    (OUT / "run.log").write_text(log, encoding="utf-8")
    failed = []
    for task, text in split_by_task(log).items():
        (OUT / "logs" / f"{task}.log").write_text(text, encoding="utf-8")
        if "Task failed with exception" in text or "new_state=failed" in text:
            failed.append(task)
    checks = sum(int(n) for n in re.findall(r"Done\. PASS=(\d+)", log))
    status = {
        "exit_code": run.returncode,
        "failed_tasks": sorted(set(failed)),
        "checks_passed": checks,
        "gold": fingerprint(Path(os.environ["LAKEHOUSE_DIR"])),
    }
    (OUT / "status.json").write_text(json.dumps(status, indent=1), encoding="utf-8")


IMPORT_CHECK = """
import runpy, traceback, glob, os
for f in sorted(glob.glob(os.environ["AIRFLOW__CORE__DAGS_FOLDER"] + "/*.py")):
    try:
        runpy.run_path(f)
    except BaseException:
        print("DAG import error in", f)
        traceback.print_exc()
"""

if __name__ == "__main__":
    main()

"""Daily load of the energy lakehouse: ingest, build silver, build gold, render the dashboard."""

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = "/repo"
LAKEHOUSE = "/opt/venv/bin/python -m energy_lakehouse.cli"


def report_incident(context) -> None:
    """Leave a note for the repair agent. It runs elsewhere and needs no access to Airflow."""
    folder = os.environ.get("INCIDENT_DIR")
    if not folder:
        return
    ti = context["ti"]
    incident = {
        "dag_id": ti.dag_id,
        "run_id": ti.run_id,
        "task_id": ti.task_id,
        "try_number": ti.try_number,
        "failed_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    name = f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{ti.task_id}.json"
    Path(folder, name).write_text(json.dumps(incident, indent=2))


def step(task_id: str, command: str, minutes: int = 15) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{LAKEHOUSE} {command}",
        cwd=REPO,
        env={"PYTHONPATH": f"{REPO}/src"},
        append_env=True,
        execution_timeout=timedelta(minutes=minutes),
    )


with DAG(
    dag_id="energy_lakehouse",
    description=__doc__,
    schedule="23 10 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": report_incident},
    tags=["energy", "dbt"],
):
    ingest_smard = step("ingest_smard", "ingest --source smard")
    ingest_dwd = step("ingest_dwd", "ingest --source dwd")
    build_silver = step("build_silver", "build --layer silver")
    build_gold = step("build_gold", "build --layer gold")
    dashboard = step("dashboard", "dashboard --out $LAKEHOUSE_DIR/site/index.html")

    [ingest_smard, ingest_dwd] >> build_silver >> build_gold >> dashboard

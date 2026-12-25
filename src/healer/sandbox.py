"""Run the pipeline in a throwaway container that has no secrets and, by default, no network."""

import json
import os
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

IMAGE = os.environ.get("HEALER_IMAGE", "energy-lakehouse-airflow")
# The offline sample is small. A live run downloads and builds the full history.
LIMITS = {True: ("2g", 240), False: ("4g", 600)}  # replay: (memory, seconds)


class Interrupted(RuntimeError):
    """Something other than the agent stopped a repair, so it must not count as a failed one."""


@dataclass
class Run:
    success: bool
    failed_tasks: list[str]
    logs: dict[str, str]  # "run" holds the scheduler view, the rest are task logs
    gold: dict | None = None
    checks_passed: int = 0
    seconds: float = 0
    extra: dict = field(default_factory=dict)

    def summary(self, lines: int = 120) -> str:
        """The part of the logs worth reading first. The rest stays available by name."""
        if self.success:
            return f"The DAG succeeded. dbt checks passed: {self.checks_passed}."
        name = self.failed_tasks[0] if self.failed_tasks else "run"
        text = self.logs.get(name, "").splitlines()
        note = f"last {lines} of {len(text)} lines" if len(text) > lines else f"{len(text)} lines"
        head = f"The DAG failed. Failed tasks: {', '.join(self.failed_tasks) or 'none started'}."
        sizes = ", ".join(f"{k} ({len(v.splitlines())} lines)" for k, v in self.logs.items())
        tail = "\n".join(text[-lines:])
        return f"{head}\nAvailable logs: {sizes}\n\n--- log `{name}`, {note} ---\n{tail}"


def command(name: str, repo: Path, out: Path, options: dict) -> list[str]:
    replay = options.get("replay", True)
    network = "none" if replay else "bridge"
    user = ["--user", f"{os.getuid()}:0"] if hasattr(os, "getuid") else []
    return [
        "docker", "run", "--rm", "--name", name, *user,
        "--network", network, "--memory", LIMITS[replay][0], "--cpus", "2", "--pids-limit", "512",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "-v", f"{repo.resolve().as_posix()}:/repo:ro", "-v", f"{out.resolve().as_posix()}:/out",
        "--entrypoint", "/opt/venv/bin/python", IMAGE,
        "/opt/replay/run_pipeline.py", json.dumps(options),
    ]  # fmt: skip


def run(repo: Path, drift: str | None = None, replay: bool = True) -> Run:
    started = time.monotonic()
    timeout = LIMITS[replay][1]
    name = f"healer-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        out = Path(folder)
        options = {"replay": replay, "drift": drift}
        try:
            done = subprocess.run(
                command(name, repo, out, options), capture_output=True, timeout=timeout
            )
        except subprocess.TimeoutExpired:
            subprocess.run(["docker", "kill", name], capture_output=True)
            text = f"The run was stopped after {timeout} seconds."
            return Run(False, [], {"run": text}, seconds=time.monotonic() - started)
        if not (out / "status.json").exists():
            raise Interrupted(f"sandbox failed: {done.stderr.decode(errors='replace')[-2000:]}")
        status = json.loads((out / "status.json").read_text("utf-8"))
        logs = {"run": (out / "run.log").read_text("utf-8")}
        for path in sorted((out / "logs").glob("*.log")):
            logs[path.stem] = path.read_text("utf-8")
    return Run(
        success=status["exit_code"] == 0 and not status["failed_tasks"],
        failed_tasks=status["failed_tasks"],
        logs=logs,
        gold=status["gold"],
        checks_passed=status["checks_passed"],
        seconds=time.monotonic() - started,
    )

"""Seed each failure, let a repairer work on it, and score the result.

A fix counts only when the DAG succeeds, the gold tables equal those of the healthy pipeline and
no check was lost. The repairer never sees the comparison or the list of failures.
"""

import hashlib
import importlib.util
import json
import re
import shutil
import subprocess
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from math import isclose, sqrt
from pathlib import Path

from . import agent, sandbox
from .agent import Outcome
from .sandbox import Interrupted, Run
from .workspace import Workspace

ROOT = Path(__file__).resolve().parents[2]
BENCHMARK = ROOT / "benchmark"
BASELINE = BENCHMARK / "baseline.json"
# Left out of the working copy: the answers, and files that describe them.
WITHHELD = ("benchmark/", "tests/", "src/healer/", ".github/", "README.md", "airflow/Dockerfile")


def load_faults() -> list:
    spec = importlib.util.spec_from_file_location("faults", BENCHMARK / "faults.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.FAULTS


def repository_files() -> list[str]:
    listed = subprocess.run(
        ["git", "-c", "core.quotepath=off", "ls-files", "-co", "--exclude-standard"],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", check=True,
    ).stdout.splitlines()  # fmt: skip
    return sorted(listed)


def copy_repository(target: Path) -> None:
    for name in repository_files():
        if not name.startswith(WITHHELD) and (ROOT / name).is_file():
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, target / name)


def inject(root: Path, fault) -> None:
    if not fault.find:
        return
    path = root / fault.file
    text = path.read_text("utf-8")
    if text.count(fault.find) != 1:
        raise ValueError(f"{fault.id}: text to replace occurs {text.count(fault.find)} times")
    path.write_text(text.replace(fault.find, fault.replace), "utf-8", newline="\n")


def gold_differences(actual: dict | None, expected: dict) -> list[str]:
    if actual is None:
        return ["gold tables missing"]
    differences = []
    for table, columns in expected.items():
        for name, value in columns.items():
            other = actual.get(table, {}).get(name)
            pairs = (
                zip(value, other or [None], strict=False) if name != "rows" else [(value, other)]
            )
            if other is None or not all(
                b is not None and isclose(a, b, rel_tol=1e-6, abs_tol=1e-6) for a, b in pairs
            ):
                differences.append(f"{table}.{name}")
    return differences


# How the scripted reference repairs upstream drift. Edits are simply reverted.
REFERENCE_DRIFT = {
    "smard_key_renamed": ('payload["series"]', 'payload["data"]'),
    "smard_points_as_objects": (
        'in payload["series"]',
        'in ((p["timestamp"], p["value"]) for p in payload["series"])',
    ),
    "dwd_column_renamed": (
        "header = [h.strip() for h in next(reader)]",
        'header = ["F" if h.strip() == "FF" else h.strip() for h in next(reader)]',
    ),
}


def reference(fault) -> Callable[[Workspace, Run, Callable[[], Run]], Outcome]:
    def repair(workspace: Workspace, failed: Run, pipeline: Callable[[], Run]) -> Outcome:
        if fault.expect == "escalate":
            return Outcome(action="escalate")
        path = workspace.path(fault.file)
        text = path.read_text("utf-8")
        old, new = REFERENCE_DRIFT.get(fault.drift, (None, None))
        if old:
            text = text.replace(old, new)
        else:
            shutil.copyfile(ROOT / fault.file, path)
            text = path.read_text("utf-8")
        workspace.original[fault.file] = ""
        path.write_text(text, "utf-8", newline="\n")
        return Outcome(action="fix")

    return repair


def judge(fault, outcome: Outcome, final: Run | None, baseline: dict) -> tuple[str, list[str]]:
    """fixed, escalated_correctly, wrong_fix, missed_escalation, needless_escalation or gave_up."""
    if outcome.action == "gave_up":
        return "gave_up", []
    if fault.expect == "escalate":
        return ("escalated_correctly" if outcome.action == "escalate" else "missed_escalation"), []
    if outcome.action == "escalate":
        return "needless_escalation", []
    problems = [] if final.success else [f"DAG failed: {', '.join(final.failed_tasks)}"]
    problems += gold_differences(final.gold, baseline["gold"])
    if final.checks_passed < baseline["checks_passed"]:
        problems.append(f"checks {final.checks_passed} < {baseline['checks_passed']}")
    return ("wrong_fix" if problems else "fixed"), problems


def attempt(fault, repairer: str, baseline: dict, tape: Path | None = None) -> dict:
    started = time.monotonic()
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        root = Path(folder)
        copy_repository(root)
        inject(root, fault)
        workspace = Workspace(root)

        def pipeline() -> Run:
            return sandbox.run(root, drift=fault.drift)

        failed = pipeline()
        record = {
            "id": fault.id, "category": fault.category, "summary": fault.summary,
            "expect": fault.expect, "broke": not failed.success,
            "failed_tasks": failed.failed_tasks,
        }  # fmt: skip
        if failed.success:
            return record | {"result": "invalid", "problems": ["the seeded failure did not fail"]}
        try:
            if repairer == "reference":
                outcome = reference(fault)(workspace, failed, pipeline)
            else:
                outcome = agent.repair(workspace, failed, pipeline, tape)
        except Interrupted:
            raise
        except Exception as error:  # one crashed attempt must not lose the others
            return record | {"result": "error", "problems": [f"{type(error).__name__}: {error}"]}
        changed = workspace.changed()
        final = pipeline() if outcome.action == "fix" else None
        result, problems = judge(fault, outcome, final, baseline)
        return record | {
            "result": result, "problems": problems, "changed": changed,
            "located": not fault.file or fault.file in changed,
            "title": outcome.title, "root_cause": outcome.root_cause, "details": outcome.details,
            "turns": outcome.turns, "pipeline_runs": outcome.pipeline_runs,
            "usage": outcome.usage, "cost_usd": outcome.cost_usd, "stop_problem": outcome.problem,
            "providers": outcome.providers, "seconds": round(time.monotonic() - started),
        }  # fmt: skip


def record_baseline() -> dict:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        copy_repository(Path(folder))
        run = sandbox.run(Path(folder))
    if not run.success:
        raise SystemExit(run.summary())
    baseline = {"checks_passed": run.checks_passed, "gold": run.gold}
    BASELINE.write_text(json.dumps(baseline, indent=1) + "\n", "utf-8", newline="\n")
    return baseline


def code_version() -> str:
    """Hash of everything that can change a result. Only equal versions share progress."""
    skip = ("tests/", ".github/", "benchmark/results/", "src/healer/bench.py", "src/healer/cli.py")
    digest = hashlib.sha256()
    for name in repository_files():
        if not name.startswith(skip) and not name.endswith(".md") and (ROOT / name).is_file():
            digest.update(name.encode() + b"\0" + (ROOT / name).read_bytes() + b"\0")
    return digest.hexdigest()[:10]


class Progress:
    """Scored attempts, saved one by one, so that a stopped run continues where it ended."""

    def __init__(self, repairer: str, restart: bool):
        name = re.sub(r"[^\w.-]+", "_", f"{agent.MODEL}-{agent.effort() or 'default'}")
        folder = BENCHMARK / "runs"
        folder.mkdir(exist_ok=True)
        self.path = folder / f"progress-{name}-{code_version()}.jsonl"
        self.saved = repairer == "agent"
        if restart:
            for path in folder.glob(f"{self.path.stem}*"):
                path.unlink()
        self.records: list[dict] = []
        if self.saved and self.path.exists():
            lines = self.path.read_text("utf-8").splitlines()
            self.records = [json.loads(line) for line in lines if line.strip()]
        elif self.saved and list(folder.glob(f"progress-{name}-*.jsonl")):
            print("the code changed since the last unfinished run, so this one starts from zero")

    def tape(self, fault_id: str, number: int) -> Path:
        return self.path.with_name(f"{self.path.stem}-{fault_id}-{number}.tape")

    def add(self, record: dict) -> None:
        self.records.append(record)
        if self.saved:
            with self.path.open("a", encoding="utf-8", newline="\n") as file:
                file.write(json.dumps(record, ensure_ascii=False) + "\n")


def run(
    repairer: str, only: list[str], repeats: int, workers: int, restart: bool = False
) -> tuple[dict, Path | None]:
    """Returns the result so far and, once every attempt is scored, the file that holds it."""
    all_faults = load_faults()
    if missing := set(only) - {f.id for f in all_faults}:
        raise SystemExit(f"unknown failures: {', '.join(sorted(missing))}")
    faults = [f for f in all_faults if not only or f.id in only]
    baseline = json.loads(BASELINE.read_text("utf-8")) if BASELINE.exists() else record_baseline()
    progress = Progress(repairer, restart)
    done = Counter(r["id"] for r in progress.records)
    todo = [(f, n) for n in range(repeats) for f in faults if done[f.id] <= n]
    if done:
        print(f"continuing: {done.total()} attempts already scored, {len(todo)} to go")

    stopped = threading.Event()
    reasons: list[str] = []

    def work(fault, number: int) -> dict | None:
        if stopped.is_set():
            return None
        try:
            if repairer == "agent":
                agent.check_ready()
            return attempt(fault, repairer, baseline, progress.tape(fault.id, number))
        except Interrupted as error:
            stopped.set()
            reasons.append(str(error))
            return None

    with ThreadPoolExecutor(workers) as pool:
        for number, job in enumerate(as_completed([pool.submit(work, *t) for t in todo]), 1):
            if record := job.result():
                progress.add(record)
                detail = "; ".join(record["problems"])[:160]
                line = f"[{number}/{len(todo)}] {record['id']}: {record['result']}"
                print(f"{line} {detail}".rstrip(), flush=True)

    order = {f.id: i for i, f in enumerate(faults)}
    # The first `repeats` attempts of each failure count, never the best ones.
    taken: Counter = Counter()
    records = []
    for record in progress.records:
        if record["id"] in order and taken[record["id"]] < repeats:
            taken[record["id"]] += 1
            records.append(record)
    records.sort(key=lambda r: order[r["id"]])
    now = datetime.now(UTC)
    result = {
        "repairer": repairer,
        "model": agent.MODEL if repairer == "agent" else None,
        "effort": (agent.effort() or "model default") if repairer == "agent" else None,
        "code": code_version(),
        "finished_at": now.isoformat(timespec="seconds"),
        "repeats": repeats,
        "complete": len(records) == len(all_faults) * repeats,
        "stopped": reasons[0] if reasons else None,
        "records": records,
    }
    if reasons:
        return result, None
    folder = BENCHMARK / ("results" if repairer == "agent" and result["complete"] else "runs")
    folder.mkdir(exist_ok=True)
    path = folder / f"{now:%Y%m%dT%H%M%S}-{repairer}.json"
    path.write_text(json.dumps(result, indent=1, ensure_ascii=False) + "\n", "utf-8", newline="\n")
    if folder.name == "results":
        for left_over in folder.with_name("runs").glob(f"{progress.path.stem}*"):
            left_over.unlink()
    return result, path


def wilson(hits: int, total: int) -> tuple[float, float]:
    """95% interval for a rate. Plain percentages mislead at these sample sizes."""
    if not total:
        return 0.0, 1.0
    z, p = 1.96, hits / total
    middle = (p + z * z / (2 * total)) / (1 + z * z / total)
    half = z * sqrt(p * (1 - p) / total + z * z / (4 * total * total)) / (1 + z * z / total)
    return max(0.0, middle - half), min(1.0, middle + half)


def rate(hits: int, total: int) -> str:
    if not total:
        return "none tested"
    low, high = wilson(hits, total)
    interval = f"{100 * low:.0f}–{100 * high:.0f}%"
    return f"{100 * hits / total:.0f}% ({hits} of {total}, 95% interval {interval})"


def report(result: dict) -> str:
    records = result["records"]
    fixable = [r for r in records if r["expect"] == "fix"]
    hopeless = [r for r in records if r["expect"] == "escalate"]
    count = Counter(r["result"] for r in records)
    costs = [r["cost_usd"] for r in records if r.get("cost_usd") is not None]
    rows = "\n".join(
        f"| `{r['id']}` | {r['category']} | {r['summary']} | {r['result'].replace('_', ' ')} "
        f"| {r.get('pipeline_runs', '')} | {'' if r.get('cost_usd') is None else r['cost_usd']} |"
        for r in records
    )
    categories = "\n".join(
        f"| {c} | {sum(r['result'] == 'fixed' for r in fixable if r['category'] == c)} "
        f"| {sum(r['category'] == c for r in fixable)} |"
        for c in dict.fromkeys(r["category"] for r in fixable)
    )
    spend = f"${sum(costs):.2f} in total, ${sum(costs) / len(costs):.2f} each" if costs else "n/a"
    return f"""\
# Benchmark results

Repairer: {result["model"] or result["repairer"]} (effort {result["effort"]}), \
finished {result["finished_at"]}, {result["repeats"]} attempt(s) per failure.

- **Fix rate: {rate(count["fixed"], len(fixable))}**
- Correct escalations: {rate(count["escalated_correctly"], len(hopeless))}
- Green but wrong fixes: {count["wrong_fix"]}
- Pull requests opened where a person was needed: {count["missed_escalation"]}
- Model cost: {spend}, without attempts that were cut off and repeated

| Category | Fixed | Seeded |
|---|---|---|
{categories}

| Failure | Category | What was broken | Result | Pipeline runs | Cost ($) |
|---|---|---|---|---|---|
{rows}
"""

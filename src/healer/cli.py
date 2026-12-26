"""Command line: `healer check | bench | repair | watch | models`."""

import argparse
import os
import subprocess
import tempfile
import time
from pathlib import Path

from . import agent, bench, github, hosted, sandbox
from .workspace import Workspace

INCIDENTS = bench.ROOT / "incidents"


def check(only: list[str], workers: int) -> None:
    """Prove the benchmark itself: every failure must break the DAG and be repairable."""
    result, _ = bench.run("reference", only, 1, workers)
    if result["stopped"]:
        raise SystemExit(result["stopped"])
    records = result["records"]
    bad = [r["id"] for r in records if r["result"] not in ("fixed", "escalated_correctly")]
    print(f"{len(records) - len(bad)} of {len(records)} failures are valid")
    if bad:
        raise SystemExit(f"invalid: {', '.join(bad)}")


def measure(only: list[str], repeats: int, workers: int, restart: bool) -> None:
    # Free models have small daily limits, so parallel repairs would cut each other off.
    workers = workers or (1 if hosted.service(agent.MODEL) else 3)
    result, path = bench.run("agent", only, repeats, workers, restart)
    if result["stopped"]:
        print(f"paused: {result['stopped']}")
        print(f"{len(result['records'])} attempts are scored. The same command continues the run.")
        raise SystemExit(3)
    text = bench.report(result)
    if result["complete"]:
        (bench.BENCHMARK / "RESULTS.md").write_text(text, "utf-8", newline="\n")
    print(f"\n{text}\nraw data: {path}")


def repair(name: str, base: str, publish: bool, replay: bool) -> None:
    """Repair the current state of `base` on a new branch. A person reviews and merges it."""
    branch = f"healer/{name}"
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        worktree = Path(folder) / "repo"
        github.git(bench.ROOT, "worktree", "add", "-b", branch, str(worktree), base)
        keep = False
        try:

            def pipeline() -> sandbox.Run:
                return sandbox.run(worktree, replay=replay)

            failed = pipeline()
            if failed.success:
                print(f"{base} runs cleanly in the sandbox, so there is nothing to repair")
                return
            workspace = Workspace(worktree)
            outcome = agent.repair(workspace, failed, pipeline)
            print(f"{outcome.action}: {outcome.title}\n{outcome.root_cause}\n{outcome.details}")
            if outcome.action != "fix":
                return
            final = pipeline()
            if not final.success:
                print("the final check failed, so no pull request was opened")
                return
            github.commit(worktree, workspace.changed(), outcome)
            keep = True
            text = github.body(outcome, name, final.checks_passed)
            if publish:
                url = github.open_pull_request(worktree, branch, base, outcome.title, text)
                print(f"pull request for review: {url}")
            else:
                print(f"local branch {branch}, not pushed. Pull request text:\n\n{text}")
        finally:
            github.git(bench.ROOT, "worktree", "remove", "--force", str(worktree))
            if not keep:
                github.git(bench.ROOT, "branch", "-D", branch)


def watch(base: str, publish: bool) -> None:
    """Repair new incidents that the Airflow DAG drops into ./incidents, one at a time."""
    seen = {p.name for p in INCIDENTS.glob("*.json")}
    print(f"watching {INCIDENTS}")
    while True:
        for path in sorted(INCIDENTS.glob("*.json")):
            if path.name not in seen:
                seen.add(path.name)
                print(f"incident {path.stem}")
                try:
                    repair(path.stem, base, publish, replay=False)
                except (RuntimeError, subprocess.SubprocessError) as error:
                    print(f"repair stopped: {error}")
        time.sleep(5)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="healer", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("check", "bench"):
        p = sub.add_parser(command)
        p.add_argument("--only", nargs="*", default=[], metavar="ID")
        p.add_argument("--workers", type=int, default=None if command == "bench" else 3)
        if command == "bench":
            p.add_argument("--restart", action="store_true", help="discard saved progress")
            p.add_argument("--repeats", type=int, default=1)
    sub.add_parser("baseline", help="record the healthy gold tables again")
    for command in ("repair", "watch"):
        p = sub.add_parser(command)
        p.add_argument("--base", default="main")
        p.add_argument("--publish", action="store_true", help="push and open a pull request")
        if command == "repair":
            p.add_argument("name", help="incident name, used for the branch")
            p.add_argument("--replay", action="store_true", help="use the offline sample data")
    for command in ("bench", "repair", "watch"):
        sub.choices[command].add_argument(
            "--model",
            help="gemini-… uses Gemini, vertex/gemini-… Vertex AI, vendor/model OpenRouter, "
            "others the Claude API",
        )
    sub.add_parser("models", help="list free OpenRouter models that can call tools")
    args = parser.parse_args(argv)
    if getattr(args, "model", None):
        agent.MODEL = args.model
    if getattr(args, "publish", False) and not os.environ.get("GITHUB_TOKEN"):
        raise SystemExit("--publish needs GITHUB_TOKEN")
    if args.command == "check":
        check(args.only, args.workers)
    elif args.command == "bench":
        measure(args.only, args.repeats, args.workers, args.restart)
    elif args.command == "baseline":
        print(f"checks passed: {bench.record_baseline()['checks_passed']}")
    elif args.command == "models":
        print("\n".join(hosted.describe(m) for m in hosted.OPENROUTER.free_models()))
    elif args.command == "repair":
        try:
            agent.check_ready()
            repair(args.name, args.base, args.publish, args.replay)
        except sandbox.Interrupted as error:
            raise SystemExit(f"repair stopped: {error}") from error
    else:
        watch(args.base, args.publish)


if __name__ == "__main__":
    main()

import copy
import json
import subprocess
from pathlib import Path

import pytest

from energy_lakehouse import cli
from healer import bench, github, sandbox
from healer.agent import SYSTEM, Outcome, Toolbox, cost, tools
from healer.sandbox import Run
from healer.workspace import ToolProblem, Workspace

FAULTS = bench.load_faults()
GREEN = Run(True, [], {"run": "ok"}, checks_passed=66)
RED = Run(False, ["build_gold"], {"run": "x", "build_gold": "\n".join(map(str, range(500)))})


@pytest.fixture
def workspace(tmp_path):
    bench.copy_repository(tmp_path)
    return Workspace(tmp_path)


def test_each_layer_builds_its_own_nodes(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("LAKEHOUSE_DIR", str(tmp_path))
    monkeypatch.setattr(
        cli.subprocess,
        "run",
        lambda c, **_: calls.append(c) or subprocess.CompletedProcess(c, 0),
    )
    for layer in cli.LAYERS:
        cli.build(layer)
    tails = [c[c.index("--profiles-dir") + 2 :] for c in calls]
    assert tails == [[], ["--exclude", "gold"], ["--select", "gold"]]


def test_benchmark_has_20_to_30_distinct_failures():
    assert 20 <= len(FAULTS) <= 30
    assert len({f.id for f in FAULTS}) == len(FAULTS)
    assert all(bool(f.find) != bool(f.drift) for f in FAULTS)


@pytest.mark.parametrize("fault", [f for f in FAULTS if f.find], ids=lambda f: f.id)
def test_failure_changes_exactly_one_place(fault, workspace):
    before = workspace.text(fault.file)
    bench.inject(workspace.root, fault)
    assert workspace.text(fault.file) == before.replace(fault.find, fault.replace) != before


def test_working_copy_does_not_contain_the_answers(workspace):
    names = workspace.files()
    assert "dbt/dbt_project.yml" in names
    assert not [n for n in names if n.startswith(("benchmark", "tests", "src/healer", ".git/"))]
    leaks = [f.id for f in FAULTS if workspace.search(f.id) != "No matches."]
    assert not leaks
    assert not [f.id for f in FAULTS if f.id in SYSTEM or f.summary in SYSTEM]


@pytest.mark.parametrize("name", ["../secret", "/etc/passwd", ".git/config", "a/../../b"])
def test_workspace_refuses_paths_outside_the_repository(workspace, name):
    with pytest.raises(ToolProblem, match="outside"):
        workspace.read(name)


@pytest.mark.parametrize(
    "name",
    [
        "dbt/tests/assert_residual_load_matches_smard.sql",
        "dbt/tests/generic/accepted_range.sql",
        "dbt/models/gold/_gold.yml",
        "dbt/models/silver/_unit_tests.yml",
        "dbt/models/gold/../gold/_gold.yml",
        "dbt/seeds/official_benchmarks.csv",
    ],
)
def test_tests_are_read_only(workspace, name):
    first = workspace.text(name).splitlines()[0]
    with pytest.raises(ToolProblem, match="protected"):
        workspace.edit(name, first, "")


def test_every_repairable_file_is_editable(workspace):
    for fault in FAULTS:
        if fault.file:
            text = workspace.text(fault.file)
            workspace.edit(fault.file, text, text + "\n")
            workspace.edit(fault.file, text + "\n", text)
    assert workspace.changed() == []


def test_edit_needs_a_unique_match(workspace):
    with pytest.raises(ToolProblem, match="occurs 0 times"):
        workspace.edit("dbt/dbt_project.yml", "not there", "x")
    with pytest.raises(ToolProblem, match="need 1"):
        workspace.edit("dbt/dbt_project.yml", "german_energy", "x")


def test_fix_needs_a_green_run_after_the_last_edit(workspace):
    results = iter([RED, GREEN])
    box = Toolbox(workspace, RED, lambda: next(results))
    done = ("fix", "t", "c", "d")
    with pytest.raises(ToolProblem, match="successful run"):
        box.finish(*done)
    box.edit_file("dbt/dbt_project.yml", 'version: "0.1.0"', 'version: "0.1.1"')
    assert "The DAG failed" in box.run_pipeline()
    with pytest.raises(ToolProblem, match="successful run"):
        box.finish(*done)
    assert "succeeded" in box.run_pipeline()
    box.edit_file("dbt/dbt_project.yml", 'version: "0.1.1"', 'version: "0.1.2"')
    with pytest.raises(ToolProblem, match="successful run"):
        box.finish(*done)
    with pytest.raises(ToolProblem, match="undo your edits"):
        box.finish("escalate", "t", "c", "d")
    box.verified = True
    box.finish(*done)
    assert box.outcome.action == "fix"


def test_pipeline_runs_are_limited(workspace):
    box = Toolbox(workspace, RED, lambda: RED)
    for _ in range(5):
        box.run_pipeline()
    with pytest.raises(ToolProblem, match="all 5 runs"):
        box.run_pipeline()


def test_long_logs_say_what_was_left_out():
    text = RED.summary(lines=10)
    assert "last 10 of 500 lines" in text and "build_gold (500 lines)" in text


def test_tool_errors_reach_the_model(workspace):
    from anthropic.lib.tools import ToolError

    by_name = {t.name: t for t in tools(Toolbox(workspace, RED, lambda: RED))}
    assert len(by_name) == 8
    assert "energy_lakehouse" in by_name["read_file"].call({"path": DAG_FILE})
    with pytest.raises(ToolError, match="outside"):
        by_name["read_file"].call({"path": "../x"})


DAG_FILE = "airflow/dags/energy_lakehouse.py"
BASELINE = json.loads(bench.BASELINE.read_text("utf-8"))


def judged(fault, action, gold=None, checks=66, success=True):
    final = Run(success, [], {}, gold=gold or BASELINE["gold"], checks_passed=checks)
    return bench.judge(fault, Outcome(action=action), final, BASELINE)[0]


def test_scoring():
    fixable = next(f for f in FAULTS if f.expect == "fix")
    hopeless = next(f for f in FAULTS if f.expect == "escalate")
    wrong = copy.deepcopy(BASELINE["gold"])
    wrong["fct_power_hourly"]["price_eur_mwh"][0] *= 1.001
    assert judged(fixable, "fix") == "fixed"
    assert judged(fixable, "fix", gold=wrong) == "wrong_fix"
    assert judged(fixable, "fix", checks=65) == "wrong_fix"
    assert judged(fixable, "fix", success=False) == "wrong_fix"
    assert judged(fixable, "escalate") == "needless_escalation"
    assert judged(fixable, "gave_up") == judged(hopeless, "gave_up") == "gave_up"
    assert judged(hopeless, "escalate") == "escalated_correctly"
    assert judged(hopeless, "fix") == "missed_escalation"


def test_report_counts_everything_that_is_not_fixed_against_the_rate():
    results = ["fixed", "fixed", "wrong_fix", "error"]
    records = [
        {"id": f"f{i}", "category": "c", "summary": "s", "expect": "fix", "result": r}
        for i, r in enumerate(results)
    ]
    result = {
        "records": records, "model": "m", "repairer": "claude", "effort": "medium",
        "finished_at": "now", "repeats": 1,
    }  # fmt: skip
    text = bench.report(result)
    assert "50% (2 of 4" in text and "Green but wrong fixes: 1" in text
    low, high = bench.wilson(27, 27)
    assert 0.87 < low < 0.88 and high == 1


def test_cost_uses_all_token_kinds():
    usage = {
        "input_tokens": 1_000_000, "output_tokens": 1_000_000,
        "cache_creation_input_tokens": 1_000_000, "cache_read_input_tokens": 1_000_000,
    }  # fmt: skip
    assert cost("claude-opus-5-6", usage) == 4 + 20 + 5 + 0.2
    assert cost("unknown", usage) is None


def test_sandbox_gets_no_network_and_no_secrets(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-secret")
    command = sandbox.command("n", Path("."), Path("."), {"replay": True, "drift": None})
    assert command[command.index("--network") + 1] == "none"
    assert ":/repo:ro" in " ".join(command)
    assert not {"-e", "--env", "--env-file", "--privileged"} & set(command)
    assert "secret" not in " ".join(command)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("git@github.com:me/repo.git", "me/repo"),
        ("https://github.com/me/my.repo", "me/my.repo"),
        ("https://gitlab.com/me/repo.git", None),
    ],
)
def test_repository_slug(url, expected):
    assert github.slug(url) == expected


def test_pull_request_is_a_draft_from_a_pushed_branch(tmp_path, monkeypatch):
    remote, repo = tmp_path / "remote.git", tmp_path / "repo"
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    (repo / "a.txt").write_text("broken")
    outcome = Outcome("fix", "Fix a", "It was broken", "See log", model="m")
    github.commit(repo, ["a.txt"], outcome)
    github.git(repo, "switch", "-q", "-c", "healer/x")
    github.git(repo, "remote", "add", "origin", str(remote))
    sent = {}

    def post(url, **request):
        sent.update(url=url, **request)
        return github.httpx.Response(201, json={"html_url": "https://github.com/me/repo/pull/1"})

    monkeypatch.setenv("GITHUB_TOKEN", "t")
    monkeypatch.setattr(github.httpx, "post", post)
    monkeypatch.setattr(github, "slug", lambda url: "me/repo")
    text = github.body(outcome, "x", 66)
    url = github.open_pull_request(repo, "healer/x", "main", outcome.title, text)
    assert url.endswith("/pull/1")
    assert sent["url"].endswith("/repos/me/repo/pulls")
    assert sent["json"]["draft"] is True and sent["json"]["head"] == "healer/x"
    assert "It was broken" in sent["json"]["body"]
    assert "healer/x" in github.git(remote, "branch", "--list")


def test_agent_loop_repairs_through_tools(workspace, monkeypatch):
    """Drives the real SDK loop against a scripted server. No model is involved."""
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    from healer import agent

    fault = next(f for f in FAULTS if f.id == "logic_wrong_timezone")
    bench.inject(workspace.root, fault)
    edit = {"path": fault.file, "old_text": "Europe/London", "new_text": "Europe/Berlin"}
    report = {"title": "Use German time", "root_cause": "c", "evidence_and_risk": "e"}
    script = [
        ("submit_fix", report),  # too early, must be refused
        ("edit_file", edit),
        ("run_pipeline", {}),
        ("submit_fix", report),
        None,
    ]
    requests = []

    class Api(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            step = script[len(requests) - 1]
            block = {"type": "text", "text": "Done."}
            if step:
                block = {
                    "type": "tool_use", "id": f"toolu_{len(requests)}",
                    "name": step[0], "input": step[1],
                }  # fmt: skip
            message = {
                "id": "msg", "type": "message", "role": "assistant", "model": "claude-opus-5-6",
                "content": [block], "stop_reason": "tool_use" if step else "end_turn",
                "stop_sequence": None, "usage": {"input_tokens": 1000, "output_tokens": 100},
            }  # fmt: skip
            payload = json.dumps(message).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("ANTHROPIC_BASE_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    try:
        outcome = agent.repair(workspace, RED, lambda: GREEN)
    finally:
        server.shutdown()

    assert outcome.action == "fix" and outcome.title == "Use German time"
    assert workspace.changed() == [fault.file]
    assert (outcome.turns, outcome.pipeline_runs) == (5, 1)
    assert outcome.cost_usd == cost("claude-opus-5-6", outcome.usage) > 0
    first_result = requests[1]["messages"][-1]["content"][0]
    assert first_result["is_error"] and "successful run" in str(first_result["content"])
    assert "Failed tasks: build_gold" in str(requests[0]["messages"][0]["content"])
    assert len(requests[0]["tools"]) == 8

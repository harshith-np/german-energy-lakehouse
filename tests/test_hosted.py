"""Gemini, OpenRouter and the resumable benchmark, against a scripted server. No model."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

from healer import agent, bench, cli, hosted
from healer.agent import Outcome
from healer.sandbox import Interrupted, Run
from healer.workspace import Workspace

MODEL = "vendor/model:free"
GEMINI = "gemini-helium"
GREEN = Run(True, [], {"run": "ok"}, checks_passed=66)
RED = Run(False, ["build_gold"], {"run": "x", "build_gold": "boom"})
FAULTS = {f.id: f for f in bench.load_faults()}


def listed(name, **extra):
    base = {
        "id": name, "created": 1, "context_length": 10, "supported_parameters": ["tools"],
        "top_provider": {"max_completion_tokens": 9000}, "expiration_date": None,
    }  # fmt: skip
    return base | extra


def says(*calls, finish=None, **message):
    """A model answer with (tool name, arguments) calls."""
    tool_calls = [
        {
            "id": f"c{i}",
            "type": "function",
            "function": {"name": n, "arguments": a if isinstance(a, str) else json.dumps(a)},
        }
        for i, (n, a) in enumerate(calls)
    ]
    return 200, {
        "provider": "P",
        "choices": [
            {
                "finish_reason": finish or ("tool_calls" if calls else "stop"),
                "message": {"role": "assistant", "content": None, "tool_calls": tool_calls}
                | message,
            }
        ],
        "usage": {
            "prompt_tokens": 100, "completion_tokens": 10, "cost": 0.001,
            "prompt_tokens_details": {"cached_tokens": 40},
        },
    }  # fmt: skip


def fails(status, text="no", http=None, **metadata):
    return http or status, {"error": {"code": status, "message": text, "metadata": metadata}}


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(
        script=[],
        requests=[],
        left=50,
        waits=[],
        models=[listed(MODEL), {"id": f"models/{GEMINI}"}, {"id": "models/gemini-flash-latest"}],
    )

    class Handler(BaseHTTPRequestHandler):
        def answer(self, status, body):
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            if self.path == "/models":
                return self.answer(200, {"data": state.models})
            data = {"free_model_daily_requests": {"remaining": state.left}}
            self.answer(200, {"data": data})

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            state.requests.append(request)
            state.authorization = self.headers["Authorization"]
            step = state.script.pop(0)
            self.answer(*(step() if callable(step) else step))

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for host in (hosted.OPENROUTER, hosted.GEMINI):
        monkeypatch.setattr(host, "url", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(hosted.OPENROUTER, "spacing", 0)
    monkeypatch.setattr(hosted.time, "sleep", state.waits.append)
    monkeypatch.setattr(agent, "MODEL", MODEL)
    monkeypatch.setattr(agent, "EFFORT", None)
    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_API_KEY", "gemini-key")
    hosted.OpenRouter.check_model.cache_clear()
    hosted.Gemini.check_model.cache_clear()
    yield state
    server.shutdown()
    hosted.OpenRouter.check_model.cache_clear()
    hosted.Gemini.check_model.cache_clear()


@pytest.fixture
def broken(tmp_path):
    bench.copy_repository(tmp_path)
    bench.inject(tmp_path, FAULTS["logic_wrong_timezone"])
    return Workspace(tmp_path)


EDIT = {"path": "dbt/macros/time.sql", "old_text": "Europe/London", "new_text": "Europe/Berlin"}
FIX = {"title": "Use German time", "root_cause": "c", "evidence_and_risk": "e"}


def test_repair_through_tools(api, broken):
    api.script = [
        says(("submit_fix", FIX)),  # too early, must be refused
        says(("edit_file", EDIT), ("run_pipeline", {}), reasoning_details=[{"type": "r"}]),
        says(("submit_fix", FIX)),
    ]
    outcome = agent.repair(broken, RED, lambda: GREEN)

    assert (outcome.action, outcome.title) == ("fix", "Use German time")
    assert broken.changed() == ["dbt/macros/time.sql"]
    assert (outcome.turns, outcome.pipeline_runs, outcome.providers) == (3, 1, ["P"])
    assert outcome.cost_usd == 0.003
    assert outcome.usage["input_tokens"] == 180 and outcome.usage["cache_read_input_tokens"] == 120
    first, second, third = api.requests
    assert first["model"] == MODEL and len(first["tools"]) == 8 and "reasoning" not in first
    assert first["max_tokens"] == 9000
    assert api.authorization == "Bearer test-key"
    assert "successful run" in second["messages"][-1]["content"]
    assert third["messages"][-3]["reasoning_details"] == [{"type": "r"}]
    assert [m["tool_call_id"] for m in third["messages"][-2:]] == ["c0", "c1"]


def test_mistakes_in_tool_calls_go_back_to_the_model(api, broken):
    bad = [("nope", {}), ("read_file", "{not json"), ("read_file", {}), ("read_file", "[1]")]
    api.script = [says(*bad), says()]
    outcome = agent.repair(broken, RED, lambda: GREEN)
    replies = [m["content"] for m in api.requests[1]["messages"][-4:]]
    assert outcome.action == "gave_up"
    assert all(r.startswith("Error: ") for r in replies)
    assert "no tool nope" in replies[0] and "path" in replies[2]


def test_cut_off_answer_runs_no_tools(api, broken):
    api.script = [says(("edit_file", EDIT), finish="length")]
    outcome = agent.repair(broken, RED, lambda: GREEN)
    assert outcome.problem == "stopped with length" and broken.changed() == []


def test_temporary_errors_are_retried(api, broken):
    api.script = [fails(503), fails(429), fails(502, http=200), (200, {"choices": []}), says()]
    assert agent.repair(broken, RED, lambda: GREEN).turns == 1
    assert [w for w in api.waits if w > 1] == [5, 10, 20, 40]


@pytest.mark.parametrize(
    ("script", "left", "reason"),
    [
        ([fails(429)], 0, "free requests are used up"),
        ([fails(401, "bad key")], 50, "401: bad key"),
        ([fails(404, "no endpoints match your data policy")], 50, "data policy"),
        ([fails(400, "bad parameter")], 50, "bad parameter"),
        ([fails(503)] * 5, 50, "kept failing"),
    ],
)
def test_outside_problems_interrupt(api, broken, script, left, reason):
    api.script, api.left = script, left
    with pytest.raises(Interrupted, match=reason) as caught:
        agent.repair(broken, RED, lambda: GREEN)
    assert "test-key" not in str(caught.value)


def test_overfull_context_counts_against_the_agent(api, broken):
    api.script = [says(("list_files", {})), fails(400, "context length")]
    with pytest.raises(RuntimeError, match="context length") as caught:
        agent.repair(broken, RED, lambda: GREEN)
    assert not isinstance(caught.value, Interrupted)


def test_only_fixed_models_with_tools_are_accepted(api, monkeypatch):
    api.models += [listed("~vendor/latest:free"), listed("vendor/paid")]
    api.models.append(listed("vendor/plain:free", supported_parameters=[]))
    assert [m["id"] for m in hosted.OPENROUTER.free_models()] == [MODEL]
    refused = ["~vendor/latest:free", "openrouter/free", "vendor/plain:free", "vendor/none"]
    for name in [*refused, "gemini-flash-latest", "gemini-none"]:
        with pytest.raises(Interrupted):
            hosted.service(name).check_model(name)


@pytest.mark.parametrize(
    ("model", "key"), [(MODEL, "OPENROUTER_API_KEY"), (GEMINI, "GEMINI_API_KEY")]
)
def test_missing_key_interrupts(api, monkeypatch, model, key):
    monkeypatch.setattr(agent, "MODEL", model)
    monkeypatch.delenv(key)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    with pytest.raises(Interrupted, match=f"{key} is not set"):
        agent.check_ready()


# --- Gemini ---


def google_error(status, message, *details):
    """Google wraps errors in a list on this endpoint."""
    return status, [{"error": {"code": status, "message": message, "details": list(details)}}]


def quota(name, retry="17.5s"):
    return google_error(
        429,
        "You exceeded your current quota",
        {"@type": "QuotaFailure", "violations": [{"quotaId": name}]},
        {"@type": "RetryInfo", "retryDelay": retry},
    )


MINUTE = quota("GenerateRequestsPerMinutePerProjectPerModel-FreeTier")
DAY = quota("GenerateRequestsPerDayPerProjectPerModel-FreeTier")


@pytest.fixture
def gemini(api, monkeypatch):
    monkeypatch.setattr(agent, "MODEL", GEMINI)
    return api


def test_gemini_repair_keeps_thought_signatures(gemini, broken, monkeypatch):
    monkeypatch.setattr(agent, "EFFORT", "high")
    signed = says(("edit_file", EDIT), ("run_pipeline", {}))
    call = signed[1]["choices"][0]["message"]["tool_calls"][0]
    call["extra_content"] = {"google": {"thought_signature": "abc"}}
    del signed[1]["usage"]["cost"]
    last = says(("submit_fix", FIX))
    del last[1]["usage"]["cost"]
    gemini.script = [signed, last]
    outcome = agent.repair(broken, RED, lambda: GREEN)
    assert outcome.action == "fix" and outcome.cost_usd is None
    assert gemini.authorization == "Bearer gemini-key"
    assert gemini.requests[0]["reasoning_effort"] == "high"
    sent_back = gemini.requests[1]["messages"][2]["tool_calls"][0]
    assert sent_back["extra_content"]["google"]["thought_signature"] == "abc"


def test_gemini_minute_limit_waits_as_long_as_asked(gemini, broken):
    gemini.script = [MINUTE, says()]
    assert agent.repair(broken, RED, lambda: GREEN).turns == 1
    assert 18.5 in gemini.waits


def test_gemini_bad_key_interrupts_at_any_point(gemini, broken):
    gemini.script = [says(("list_files", {})), google_error(400, "API key not valid.")]
    with pytest.raises(Interrupted, match="API key not valid"):
        agent.repair(broken, RED, lambda: GREEN)


def test_repair_continues_after_the_daily_limit(gemini, tmp_path_factory):
    tape = tmp_path_factory.mktemp("tape") / "x.tape"

    def fresh():
        root = tmp_path_factory.mktemp("copy")
        bench.copy_repository(root)
        bench.inject(root, FAULTS["logic_wrong_timezone"])
        return Workspace(root)

    gemini.script = [says(("read_file", {"path": EDIT["path"]})), says(("edit_file", EDIT)), DAY]
    with pytest.raises(Interrupted, match="daily limit"):
        agent.repair(fresh(), RED, lambda: GREEN, tape)
    assert len(gemini.requests) == 3  # the daily limit is not retried

    gemini.script = [says(("run_pipeline", {})), says(("submit_fix", FIX))]
    workspace = fresh()
    outcome = agent.repair(workspace, RED, lambda: GREEN, tape)
    assert outcome.action == "fix" and workspace.changed() == [EDIT["path"]]
    assert outcome.turns == 4 and len(gemini.requests) == 5  # two answers came from the tape
    assert outcome.usage["output_tokens"] == 40


def test_missing_claude_credentials_interrupt(broken, monkeypatch):
    import anthropic

    def refuse(**_):
        raise TypeError("Could not resolve authentication method.")
        yield  # the SDK sends nothing before the first iteration

    client = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(tool_runner=refuse)))
    monkeypatch.setattr(agent, "MODEL", "claude-opus-5-6")
    monkeypatch.setattr(anthropic, "Anthropic", lambda: client)
    with pytest.raises(Interrupted, match="credentials"):
        agent.repair(broken, RED, lambda: GREEN)


# --- resuming ---


@pytest.fixture
def lab(tmp_path, monkeypatch):
    """A benchmark with three failures and a repairer that can only do so many a day."""
    state = SimpleNamespace(budget=2, tried=[], version="v1", results={})
    (tmp_path / "baseline.json").write_text("{}")
    names = ["sql_wrong_ref", "logic_wrong_timezone", "escalate_smard_outage"]
    monkeypatch.setattr(bench, "BENCHMARK", tmp_path)
    monkeypatch.setattr(bench, "BASELINE", tmp_path / "baseline.json")
    monkeypatch.setattr(bench, "load_faults", lambda: [FAULTS[n] for n in names])
    monkeypatch.setattr(bench, "code_version", lambda: state.version)
    monkeypatch.setattr(agent, "MODEL", MODEL)
    monkeypatch.setattr(agent, "check_ready", lambda: None)

    def attempt(fault, repairer, baseline, tape):
        tape.write_text("answer")
        if state.budget == 0:
            raise Interrupted("daily limit")
        state.budget -= 1
        state.tried.append(fault.id)
        good = "fixed" if fault.expect == "fix" else "escalated_correctly"
        result = state.results.get(fault.id, good)
        return {
            "id": fault.id, "category": fault.category, "summary": fault.summary,
            "expect": fault.expect, "result": result, "problems": [],
        }  # fmt: skip

    monkeypatch.setattr(bench, "attempt", attempt)
    state.path, state.names = tmp_path, names
    return state


def test_benchmark_continues_after_the_daily_limit(lab, capsys):
    lab.results["sql_wrong_ref"] = "wrong_fix"
    with pytest.raises(SystemExit) as stop:
        cli.main(["bench"])
    assert stop.value.code == 3
    assert "paused: daily limit" in capsys.readouterr().out
    assert not (lab.path / "RESULTS.md").exists()

    lab.budget = 5
    cli.main(["bench"])
    assert lab.tried == lab.names  # nothing was repeated, not even the failed repair
    text = (lab.path / "RESULTS.md").read_text("utf-8")
    assert MODEL in text and "50% (1 of 2" in text
    assert len(list((lab.path / "results").glob("*.json"))) == 1
    assert not list((lab.path / "runs").iterdir())


def test_trial_counts_towards_the_full_run_but_publishes_nothing(lab):
    lab.budget = 9
    cli.main(["bench", "--only", "sql_wrong_ref"])
    assert not (lab.path / "RESULTS.md").exists() and not (lab.path / "results").exists()
    cli.main(["bench"])
    assert lab.tried == lab.names


def test_progress_is_not_shared_between_versions_models_or_after_restart(lab, monkeypatch):
    lab.budget = 99
    trial = ["bench", "--only", "sql_wrong_ref"]
    cli.main(trial)
    cli.main(trial)
    assert len(lab.tried) == 1
    lab.version = "v2"
    cli.main(trial)
    assert len(lab.tried) == 2
    cli.main([*trial, "--restart"])
    assert len(lab.tried) == 3
    monkeypatch.setattr(agent, "MODEL", "vendor/other:free")
    cli.main(trial)
    assert len(lab.tried) == 4


def test_repeats_take_the_first_attempts(lab):
    lab.budget = 4
    result, path = bench.run("agent", [], 2, 1)
    assert result["stopped"] and path is None and len(result["records"]) == 4
    lab.budget = 9
    result, path = bench.run("agent", [], 2, 1)
    assert result["complete"] and sorted(lab.tried) == sorted(lab.names * 2)


def test_interrupted_attempt_is_not_scored(monkeypatch):
    monkeypatch.setattr(bench.sandbox, "run", lambda *_, **__: RED)

    def interrupted(*_):
        raise Interrupted("limit")

    monkeypatch.setattr(agent, "repair", interrupted)
    with pytest.raises(Interrupted):
        bench.attempt(FAULTS["sql_wrong_ref"], "agent", {})
    monkeypatch.setattr(agent, "repair", lambda *_: Outcome())
    assert bench.attempt(FAULTS["sql_wrong_ref"], "agent", {})["result"] == "gave_up"


# --- Vertex AI ---


@pytest.fixture
def vertex(api, monkeypatch):
    """A throwaway key made here, and Google's sign-in replaced by a counter."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from google.oauth2 import service_account

    private = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    api.key = json.dumps(
        {
            "type": "service_account", "project_id": "from-key", "private_key_id": "1",
            "private_key": private.decode(), "client_email": "a@from-key.example",
            "token_uri": "https://oauth2.googleapis.com/token",
        }
    )  # fmt: skip
    api.sign_ins = 0

    def refresh(self, request):
        api.sign_ins += 1
        self.token, self.expiry = f"token-{api.sign_ins}", None

    monkeypatch.setattr(service_account.Credentials, "refresh", refresh)
    monkeypatch.setattr(hosted.VERTEX, "_credentials", None)
    monkeypatch.setenv("GCP_SERVICE_ACCOUNT_KEY", api.key)
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
    monkeypatch.delenv("GCP_LOCATION", raising=False)
    monkeypatch.setattr(agent, "MODEL", "vertex/gemini-helium")
    return api


def test_vertex_address(vertex, monkeypatch):
    path = "aiplatform.googleapis.com/v1/projects/{}/locations/{}/endpoints/openapi"
    assert hosted.VERTEX.url == "https://" + path.format("from-key", "global")
    monkeypatch.setenv("GCP_PROJECT_ID", "mine")
    monkeypatch.setenv("GCP_LOCATION", "europe-west3")
    assert hosted.VERTEX.url == "https://europe-west3-" + path.format("mine", "europe-west3")
    monkeypatch.setenv("GCP_LOCATION", "evil.example/")
    with pytest.raises(Interrupted, match="not valid"):
        _ = hosted.VERTEX.url


def test_vertex_repair_signs_in_once(vertex, broken, monkeypatch):
    monkeypatch.setattr(hosted.Vertex, "url", hosted.GEMINI.url)
    vertex.script = [says(("edit_file", EDIT), ("run_pipeline", {})), says(("submit_fix", FIX))]
    vertex.script[0][1]["usage"]["total_tokens"] = 135  # 100 in, 10 out, 25 thinking
    outcome = agent.repair(broken, RED, lambda: GREEN)
    assert outcome.action == "fix" and outcome.usage["output_tokens"] == 35 + 10
    assert vertex.requests[0]["model"] == "google/gemini-helium"
    assert vertex.authorization == "Bearer token-1" and vertex.sign_ins == 1


@pytest.mark.parametrize("form", ["{}", '"{}"'])
def test_vertex_key_may_be_a_file(vertex, monkeypatch, tmp_path, form):
    (tmp_path / "key.json").write_text(vertex.key, "utf-8")
    monkeypatch.setenv("GCP_SERVICE_ACCOUNT_KEY", form.format(tmp_path / "key.json"))
    agent.check_ready()
    assert vertex.sign_ins == 1


@pytest.mark.parametrize("value", ["", "{SECRET", '{"private_key": "SECRET"}', "SECRET.json"])
def test_vertex_bad_key_interrupts_without_showing_it(vertex, monkeypatch, value):
    monkeypatch.setenv("GCP_SERVICE_ACCOUNT_KEY", value)
    with pytest.raises(Interrupted, match="GCP_SERVICE_ACCOUNT_KEY") as caught:
        agent.check_ready()
    assert "SECRET" not in str(caught.value) and caught.value.__suppress_context__ is bool(value)

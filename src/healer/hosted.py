"""Run the repair agent on Gemini, Vertex AI or OpenRouter.

All offer the same chat format. They differ in sign-in, limits and errors.
"""

import json
import os
import re
import threading
import time
from datetime import date
from functools import lru_cache
from pathlib import Path

import httpx

from .sandbox import Interrupted

RETRIES = 5
MAX_TOKENS = 32000  # reasoning counts towards this


class Service:
    name: str
    url: str
    keys: tuple[str, ...]  # environment variables that may hold the key
    spacing = 0.0  # seconds between requests

    def __init__(self):
        self._lock, self._next = threading.Lock(), 0.0

    def headers(self) -> dict[str, str]:
        key = next((os.environ[k] for k in self.keys if os.environ.get(k)), None)
        if not key:
            raise Interrupted(f"{self.keys[0]} is not set")
        return {"Authorization": f"Bearer {key}"}

    def get(self, path: str, auth: bool = True):
        try:
            headers = self.headers() if auth else {}
            response = httpx.get(f"{self.url}/{path}", headers=headers, timeout=30)
        except httpx.HTTPError as error:
            raise Interrupted(f"{self.name} is unreachable: {error!r}") from error
        if response.status_code != 200:
            text = parse_error(response)[2]
            raise Interrupted(f"{self.name} {response.status_code}: {text}")
        return response.json()["data"]

    def pace(self) -> None:
        with self._lock:
            now = time.monotonic()
            slot = max(now, self._next)
            self._next = slot + self.spacing
        time.sleep(slot - now)

    def check_model(self, model: str) -> int:
        """Raise if the model cannot be used, else return its output limit."""
        raise NotImplementedError

    def model_name(self, model: str) -> str:
        """The name the service itself uses."""
        return model

    def check_quota(self, model: str) -> None:
        """Raise if today's requests are known to be used up."""

    def day_is_over(self, response: httpx.Response) -> bool:
        return False

    def reasoning(self, effort: str) -> dict:
        raise NotImplementedError


class OpenRouter(Service):
    name = "OpenRouter"
    url = "https://openrouter.ai/api/v1"
    keys = ("OPENROUTER_API_KEY",)
    spacing = 3.1  # free models allow 20 requests a minute

    @lru_cache  # noqa: B019 - one instance lives as long as the process
    def check_model(self, model: str) -> int:
        if model.startswith(("~", "openrouter/")):
            raise Interrupted(f"{model} can change between requests, so choose a fixed model")
        info = next((m for m in self.get("models", auth=False) if m["id"] == model), None)
        if info is None:
            raise Interrupted(f"OpenRouter has no model {model}, see `healer models`")
        if "tools" not in (info.get("supported_parameters") or []):
            raise Interrupted(f"{model} cannot call tools")
        return (info.get("top_provider") or {}).get("max_completion_tokens") or MAX_TOKENS

    def check_quota(self, model: str) -> None:
        left = (self.get("key").get("free_model_daily_requests") or {}).get("remaining")
        if model.endswith(":free") and left is not None and left < 1:
            raise Interrupted("today's free requests are used up, more follow at 00:00 UTC")

    def reasoning(self, effort: str) -> dict:
        return {"reasoning": {"effort": effort}}

    def free_models(self) -> list[dict]:
        """Free models that can call tools, newest first, without aliases that change over time."""
        usable = [
            m
            for m in self.get("models", auth=False)
            if m["id"].endswith(":free")
            and not m["id"].startswith("~")
            and "tools" in (m.get("supported_parameters") or [])
        ]
        return sorted(usable, key=lambda m: -m["created"])


class Gemini(Service):
    name = "Gemini"
    url = "https://generativelanguage.googleapis.com/v1beta/openai"
    keys = ("GEMINI_API_KEY", "GOOGLE_API_KEY")

    @lru_cache  # noqa: B019 - one instance lives as long as the process
    def check_model(self, model: str) -> int:
        if model.endswith("-latest"):
            raise Interrupted(f"{model} can change between requests, so choose a fixed model")
        names = {m["id"].removeprefix("models/") for m in self.get("models")}
        if model not in names:
            raise Interrupted(f"this Gemini key has no model {model}")
        return MAX_TOKENS

    def day_is_over(self, response: httpx.Response) -> bool:
        # Google names the exhausted quota, for example GenerateRequestsPerDayPerProjectPerModel.
        return bool(re.search(r"per_?day", response.text, re.IGNORECASE))

    def reasoning(self, effort: str) -> dict:
        return {"reasoning_effort": effort}


class Vertex(Gemini):
    """Gemini billed to a Google Cloud project. Signs in with a service account."""

    name = "Vertex AI"
    keys = ("GCP_SERVICE_ACCOUNT_KEY",)

    def __init__(self):
        super().__init__()
        self._credentials, self._sign_in = None, threading.Lock()

    @property
    def url(self) -> str:
        project = os.environ.get("GCP_PROJECT_ID") or self.credentials().project_id
        place = os.environ.get("GCP_LOCATION") or "global"
        for value in (project, place):
            if not re.fullmatch(r"[a-z0-9][a-z0-9:.-]*", value or ""):
                raise Interrupted("GCP_PROJECT_ID or GCP_LOCATION is not valid")
        host = "" if place == "global" else f"{place}-"
        return (
            f"https://{host}aiplatform.googleapis.com/v1"
            f"/projects/{project}/locations/{place}/endpoints/openapi"
        )

    def credentials(self):
        """From GCP_SERVICE_ACCOUNT_KEY, which holds the JSON itself or the path of its file."""
        from google.oauth2 import service_account

        if self._credentials is None:
            value = os.environ.get(self.keys[0], "").strip()
            if value[:1] == value[-1:] == '"':  # Windows copies paths with quotes
                value = value[1:-1]
            if not value:
                raise Interrupted(f"{self.keys[0]} is not set")
            try:
                text = value if value.startswith("{") else Path(value).read_text("utf-8-sig")
                self._credentials = service_account.Credentials.from_service_account_info(
                    json.loads(text), scopes=["https://www.googleapis.com/auth/cloud-platform"]
                )
            except (OSError, ValueError, AttributeError):
                # The original error is dropped because it could quote the key.
                raise Interrupted(f"{self.keys[0]} holds no usable service account key") from None
        return self._credentials

    def headers(self) -> dict[str, str]:
        from google.auth.exceptions import GoogleAuthError
        from google.auth.transport.requests import Request

        with self._sign_in:
            credentials = self.credentials()
            if not credentials.valid:  # tokens last an hour, a benchmark can take longer
                try:
                    credentials.refresh(Request())
                except GoogleAuthError as error:
                    raise Interrupted(f"{self.name} sign-in failed: {error.args[0]}") from None
            return {"Authorization": f"Bearer {credentials.token}"}

    def check_model(self, model: str) -> int:
        if model.endswith("-latest"):
            raise Interrupted(f"{model} can change between requests, so choose a fixed model")
        self.headers()
        return MAX_TOKENS

    def model_name(self, model: str) -> str:
        return "google/" + model.removeprefix("vertex/")


OPENROUTER, GEMINI, VERTEX = OpenRouter(), Gemini(), Vertex()


def service(model: str) -> Service | None:
    """OpenRouter names models vendor/model. None means the Claude API."""
    if model.startswith("vertex/"):
        return VERTEX
    if "/" in model:
        return OPENROUTER
    return GEMINI if model.startswith("gemini-") else None


def parse_error(response: httpx.Response) -> tuple[int, str, str]:
    """Status, type and text of an error. Google wraps the body in a list."""
    status = response.status_code if response.status_code != 200 else 502
    try:
        data = response.json()
    except ValueError:
        return status, "", "no JSON"
    if isinstance(data, list):
        data = data[0] if data else {}
    choice = (data.get("choices") or [{}])[0]
    error = data.get("error") or choice.get("error") or "empty response"
    error = error if isinstance(error, dict) else {"message": str(error)}
    if response.status_code == 200 and isinstance(error.get("code"), int):
        status = error["code"]
    metadata = error.get("metadata") or {}
    text = f"{error.get('message')} {metadata.get('raw') or ''}".strip()
    return status, str(metadata.get("error_type") or ""), text[:400]


def is_answer(response: httpx.Response) -> bool:
    """OpenRouter also reports errors with status 200."""
    if response.status_code != 200:
        return False
    try:
        data = response.json()
    except ValueError:
        return False
    choice = (data.get("choices") or [{}])[0] if isinstance(data, dict) else {}
    return bool(choice.get("message")) and not (data.get("error") or choice.get("error"))


def requested_wait(response: httpx.Response) -> float:
    """Seconds the service asks to wait: a header, or Google's retryDelay in the body."""
    header = response.headers.get("retry-after", "")
    if header.isdigit():
        return float(header)
    found = re.search(r'"retryDelay":\s*"([\d.]+)s"', response.text)
    return float(found[1]) + 1 if found else 0.0


def complete(host: Service, request: dict, first: bool) -> dict:
    """One model request. Raises Interrupted when the service, not the model, is the problem."""
    seen = ""
    for attempt in range(RETRIES):
        host.pace()
        wait = 5.0 * 2**attempt
        try:
            response = httpx.post(
                f"{host.url}/chat/completions", headers=host.headers(), json=request, timeout=600
            )
        except httpx.HTTPError as error:
            seen = repr(error)
        else:
            if is_answer(response):
                return response.json()
            status, kind, text = parse_error(response)
            seen = f"{status}: {text}"
            asked = requested_wait(response)
            if kind == "content_policy_violation":
                raise RuntimeError(f"{host.name} {seen}")
            if status == 429:
                if host.day_is_over(response):
                    raise Interrupted(f"{host.name} daily limit reached, {seen}")
                host.check_quota(request["model"])
            elif status in (401, 402, 403, 404) and not (status == 402 and asked):
                raise Interrupted(f"{host.name} {seen}")
            elif 400 <= status < 500 and status not in (402, 408):
                # On the first request the setup is wrong. Later the conversation is, for
                # example when the model filled its context, and that counts against it.
                setup = first or "api key" in text.lower()
                raise (Interrupted if setup else RuntimeError)(f"{host.name} {seen}")
            wait = max(wait, min(asked, 120.0))
        if attempt < RETRIES - 1:
            time.sleep(wait)
    raise Interrupted(f"{host.name} kept failing, last answer {seen}")


class Tape:
    """Model answers on disk. A repair that was cut off replays them instead of asking again.

    The tools do run again, which rebuilds the working copy without using any requests.
    """

    def __init__(self, path: Path | None):
        self.path = path
        self.answers: list[dict] = []
        if path and path.exists():
            self.answers = [json.loads(line) for line in path.read_text("utf-8").splitlines()]

    def answer(self, turn: int, ask) -> dict:
        if turn < len(self.answers):
            return self.answers[turn]
        answer = ask()
        self.answers.append(answer)
        if self.path:
            with self.path.open("a", encoding="utf-8", newline="\n") as file:
                file.write(json.dumps(answer) + "\n")
        return answer


def call_tool(by_name: dict, call: dict) -> str:
    """Run one tool call. Mistakes go back to the model, as they do with Claude."""
    from anthropic.lib.tools import ToolError

    function = call.get("function") or {}
    tool = by_name.get(function.get("name"))
    if tool is None:
        return f"Error: no tool {function.get('name')}, available: {', '.join(by_name)}"
    try:
        arguments = json.loads(function.get("arguments") or "{}")
        if not isinstance(arguments, dict):
            raise ValueError("arguments must be a JSON object")
        return str(tool.call(arguments))
    except (ToolError, ValueError, TypeError) as error:
        return f"Error: {error}"


def converse(
    model: str,
    effort: str | None,
    system: str,
    first: str,
    tools: list,
    turns: int,
    outcome,
    tape: Tape,
) -> None:
    host = service(model)
    limit = host.check_model(model)
    by_name = {tool.name: tool for tool in tools}
    specs = [tool.to_dict() for tool in tools]
    request = {
        "model": host.model_name(model),
        "max_tokens": min(MAX_TOKENS, limit),
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": first}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": s["name"],
                    "description": s["description"],
                    "parameters": s["input_schema"],
                },
            }
            for s in specs
        ],
    }
    if effort:
        request |= host.reasoning(effort)
    for turn in range(turns):
        answer = tape.answer(turn, lambda: complete(host, request, first=turn == 0))  # noqa: B023
        outcome.turns += 1
        usage = answer.get("usage") or {}
        cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
        prompt, output = usage.get("prompt_tokens") or 0, usage.get("completion_tokens") or 0
        # Google bills thinking as output but counts it only in the total.
        output = max(output, (usage.get("total_tokens") or 0) - prompt)
        outcome.usage["input_tokens"] += prompt - cached
        outcome.usage["cache_read_input_tokens"] += cached
        outcome.usage["output_tokens"] += output
        if usage.get("cost") is not None:  # only OpenRouter reports it
            outcome.cost_usd = round((outcome.cost_usd or 0) + usage["cost"], 6)
        provider = answer.get("provider")
        if provider and provider not in outcome.providers:
            outcome.providers.append(provider)

        choice = answer["choices"][0]
        message = choice["message"]
        calls = message.get("tool_calls") or []
        if choice.get("finish_reason") not in ("tool_calls", "stop"):
            outcome.problem = f"stopped with {choice.get('finish_reason')}"
        # A cut-off answer may hold half a tool call, so nothing in it is run.
        if not calls or choice.get("finish_reason") == "length":
            return
        # Sent back unchanged: Gemini keeps its thought signatures inside the calls.
        reply = {"role": "assistant", "content": message.get("content"), "tool_calls": calls}
        if message.get("reasoning_details"):
            reply["reasoning_details"] = message["reasoning_details"]
        request["messages"].append(reply)
        for call in calls:
            result = {"role": "tool", "tool_call_id": call.get("id"), "content": ""}
            result["content"] = call_tool(by_name, call)
            request["messages"].append(result)
        if outcome.action != "gave_up":
            return  # submitted or escalated: a closing remark would only use up a request


def describe(model: dict) -> str:
    released = date.fromtimestamp(model["created"])
    ends = model.get("expiration_date")
    note = f"  (ends {ends})" if ends else ""
    return f"{model['id']:<52} {model['context_length']:>9,} tokens  {released}{note}"

"""File access for the agent: confined to one checkout, with the safety net kept read-only."""

import fnmatch
import re
from pathlib import Path

# The agent may read these but never change them. Otherwise it could go green by weakening a test.
PROTECTED = (
    "dbt/tests/*", "dbt/models/*/_*.yml", "dbt/seeds/official_benchmarks.csv",
    "tests/*", "benchmark/*", "src/healer/*", ".github/*", "airflow/Dockerfile*",
    "docker-compose.yml", "pyproject.toml", "uv.lock",
)  # fmt: skip
# Source definitions hold paths, not tests, so they stay editable.
EDITABLE = ("dbt/models/bronze/_sources.yml",)
HIDDEN = {".git", ".venv", "data", "site", "target", "logs", "__pycache__", "incidents", "runs"}
MAX_LINES = 400


class ToolProblem(Exception):
    """Something the agent can correct. The message goes back to it."""


class Workspace:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.original: dict[str, str] = {}

    def path(self, name: str) -> Path:
        target = (self.root / name).resolve()
        if not target.is_relative_to(self.root) or HIDDEN & set(
            target.relative_to(self.root).parts
        ):
            raise ToolProblem(f"{name} is outside the repository")
        return target

    def files(self) -> list[str]:
        found = (p.relative_to(self.root) for p in self.root.rglob("*") if p.is_file())
        return sorted(
            p.as_posix() for p in found if not HIDDEN & set(p.parts) and p.suffix != ".parquet"
        )

    def text(self, name: str) -> str:
        target = self.path(name)
        if not target.is_file():
            raise ToolProblem(f"{name} does not exist")
        return target.read_text("utf-8")

    def read(self, name: str, start: int = 1) -> str:
        return numbered(self.text(name), start)

    def search(self, pattern: str) -> str:
        try:
            regex = re.compile(pattern)
        except re.error as error:
            raise ToolProblem(f"invalid pattern: {error}") from error
        hits = [
            f"{name}:{number}: {line.strip()[:200]}"
            for name in self.files()
            for number, line in enumerate(self.text(name).splitlines(), 1)
            if regex.search(line)
        ]
        more = f"\n({len(hits) - 100} more matches, narrow the pattern)" if len(hits) > 100 else ""
        return "\n".join(hits[:100]) + more if hits else "No matches."

    def edit(self, name: str, old: str, new: str) -> str:
        relative = self.path(name).relative_to(self.root).as_posix()
        if relative not in EDITABLE and any(fnmatch.fnmatch(relative, p) for p in PROTECTED):
            raise ToolProblem(f"{relative} is protected and only a human may change it")
        text = self.text(name)
        if not old or text.count(old) != 1:
            raise ToolProblem(f"old_text occurs {text.count(old) if old else 0} times, need 1")
        self.original.setdefault(relative, text)
        self.path(name).write_text(text.replace(old, new), "utf-8", newline="\n")
        return f"Edited {relative}."

    def changed(self) -> list[str]:
        return sorted(n for n, before in self.original.items() if self.text(n) != before)


def numbered(text: str, start: int = 1) -> str:
    lines = text.splitlines()
    start = max(1, start)
    part = lines[start - 1 : start - 1 + MAX_LINES]
    body = "\n".join(f"{i}\t{line}" for i, line in enumerate(part, start))
    end = start + len(part) - 1
    more = f"\n(lines {start}-{end} of {len(lines)}, continue with start={end + 1})"
    return body + (more if end < len(lines) else "")

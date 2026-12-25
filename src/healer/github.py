"""Turn a verified fix into a branch and a pull request. Nothing here can merge."""

import os
import re
import subprocess
from pathlib import Path

import httpx

from .agent import Outcome


def git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", *args], cwd=repo, capture_output=True, text=True, encoding="utf-8"
    )
    if done.returncode:
        raise RuntimeError(f"git {args[0]} failed: {done.stderr.strip()}")
    return done.stdout.strip()


def slug(url: str) -> str | None:
    """owner/name for a github.com remote, in SSH or HTTPS form."""
    match = re.search(r"github\.com[:/]([\w.-]+/[\w.-]+?)(?:\.git)?/?$", url)
    return match[1] if match else None


def body(outcome: Outcome, incident: str, checks: int) -> str:
    return f"""\
> Written by the pipeline repair agent ({outcome.model}). It cannot merge. Please review the change.

**Incident:** {incident}

## Root cause
{outcome.root_cause}

## Evidence and what to check
{outcome.details}

## Verification
The full DAG succeeded in an isolated container with this change, with {checks} dbt checks passed. \
The agent cannot edit tests or their definitions.
"""


def commit(worktree: Path, files: list[str], outcome: Outcome) -> None:
    git(worktree, "add", "--", *files)
    git(
        worktree, "-c", "user.name=pipeline-healer", "-c", "user.email=healer@localhost",
        "commit", "-m", outcome.title, "-m", outcome.root_cause,
    )  # fmt: skip


def open_pull_request(worktree: Path, branch: str, base: str, title: str, text: str) -> str:
    """Push the branch and open a draft pull request. Needs GITHUB_TOKEN; returns its URL."""
    repository = slug(git(worktree, "remote", "get-url", "origin"))
    if not repository:
        raise RuntimeError("origin is not a github.com repository")
    git(worktree, "push", "origin", branch)
    response = httpx.post(
        f"https://api.github.com/repos/{repository}/pulls",
        headers={
            "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
            "Accept": "application/vnd.github+json",
        },
        json={"title": title, "body": text, "head": branch, "base": base, "draft": True},
        timeout=30,
    )
    if response.status_code != 201:
        raise RuntimeError(f"GitHub answered {response.status_code}: {response.text[:300]}")
    return response.json()["html_url"]

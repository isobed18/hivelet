"""``doctor`` checks this computer. ``skill`` teaches your own Claude Code or Codex to lead a team."""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from importlib.resources import files
from pathlib import Path

from hivelet.server import discover_adapters

SKILL_FOLDERS = {"claude": ".claude/skills", "codex": ".agents/skills"}


def _version(path: str) -> str:
    try:
        done = subprocess.run([path, "--version"], capture_output=True, text=True, encoding="utf-8", errors="replace",
                              timeout=30, stdin=subprocess.DEVNULL, check=False)
    except (OSError, subprocess.SubprocessError):
        return ""
    return next(iter(done.stdout.split("\n")), "").strip() if done.returncode == 0 else ""


def cmd_doctor(_: argparse.Namespace) -> int:
    lines, working = [], 0
    git = shutil.which("git")
    lines.append(f"ok       git: {_version(git) or git}" if git else "missing  git: install it first")
    adapters, installed = discover_adapters()
    for provider, adapter in adapters.items():
        if not installed[provider]:
            lines.append(f"missing  {provider}: not found. Fine if you do not use it")
        elif version := _version(adapter.executable):
            working += 1
            lines.append(f"ok       {provider}: {version}")
        else:
            lines.append(f"broken   {provider}: found, but `--version` failed. Open it once in a terminal")
    lines.append("ok       gh: found, used for GitHub issues" if shutil.which("gh")
                 else "missing  gh: only needed for GitHub issues")
    if sys.platform == "win32" and installed.get("codex"):
        lines.append("note     codex on Windows may be read-only without --full-access. See the README, Known limits")
    lines.append("note     logins are not checked. An agent whose CLI is logged out says so on its first task")
    print("\n".join(lines))
    if not working:
        print("No working provider CLI. Install Claude Code, Codex or Antigravity and log in.", file=sys.stderr)
    return 0 if git and working else 1


def cmd_skill(args: argparse.Namespace) -> int:
    text = files("hivelet").joinpath("skill", "SKILL.md").read_text(encoding="utf-8")
    target = Path.home() / SKILL_FOLDERS[args.provider] / "hivelet" / "SKILL.md"
    try:
        if target.exists() and "\nname: hivelet\n" not in target.read_text(encoding="utf-8"):
            print(f"{target} belongs to something else. Nothing was changed.", file=sys.stderr)
            return 1
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8", newline="\n")
    except (OSError, UnicodeError) as exc:
        print(f"Could not write {target}: {exc}.", file=sys.stderr)
        return 1
    print(f"Installed {target}. New {args.provider} sessions know how to lead a team. Delete the folder to undo.")
    return 0

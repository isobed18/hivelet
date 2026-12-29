"""The setup check and the skill that teaches a CLI to lead."""

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from hivelet import setup
from hivelet.cli import main


def adapters(**paths):
    return ({name: SimpleNamespace(executable=path or name) for name, path in paths.items()},
            {name: path is not None for name, path in paths.items()})


def test_doctor_reports_working_broken_and_missing(monkeypatch, capsys):
    monkeypatch.setattr(setup, "discover_adapters",
                        lambda: adapters(claude=sys.executable, codex="no-such-program", antigravity=None))
    monkeypatch.setattr(setup.shutil, "which", lambda name: sys.executable if name == "git" else None)
    assert main(["doctor"]) == 0
    out = capsys.readouterr().out
    assert "ok       claude: Python" in out and "broken   codex" in out and "missing  antigravity" in out


def test_doctor_fails_without_any_provider(monkeypatch, capsys):
    monkeypatch.setattr(setup, "discover_adapters", lambda: adapters(claude=None))
    assert main(["doctor"]) == 1
    assert "No working provider CLI" in capsys.readouterr().err


@pytest.mark.parametrize(("provider", "folder"), [("claude", ".claude"), ("codex", ".agents")])
def test_skill_installs_updates_and_leaves_foreign_files(tmp_path, monkeypatch, provider, folder):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    target = tmp_path / folder / "skills" / "hivelet" / "SKILL.md"
    assert main(["skill", "--provider", provider]) == 0
    text = target.read_text(encoding="utf-8")
    assert text.startswith("---\nname: hivelet\n")
    target.write_text(text + "old", encoding="utf-8")
    assert main(["skill", "--provider", provider]) == 0
    assert target.read_text(encoding="utf-8") == text
    target.write_text("mine", encoding="utf-8")
    assert main(["skill", "--provider", provider]) == 1
    assert target.read_text(encoding="utf-8") == "mine"

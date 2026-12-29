"""Resolve operator-provisioned native CLI homes. Never inspect their contents."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass, field
from pathlib import Path

from .quota import sanitize_account_label
from .store import Store

_HOME_KEYS = {"codex": "CODEX_HOME", "claude": "CLAUDE_CONFIG_DIR"}
_DEFAULT_ONLY = "Current CLI login only. Hivelet has no verified named profile selector for this provider."
# Pass OS plumbing only. Provider credentials, endpoints, model overrides and
# process-specific session variables must not bleed into a named login.
_INHERIT = (
    "SystemRoot", "WINDIR", "COMSPEC", "PATH", "PATHEXT", "TEMP", "TMP",
    "USERPROFILE", "HOME", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA",
    "ProgramData", "ProgramFiles", "ProgramFiles(x86)", "CommonProgramFiles",
    "LANG", "TERM", "COLORTERM", "HIVELET_PROFILES_DIR",
)


def profile_capability(provider: str) -> dict[str, str | bool | None]:
    """Describe configuration support without enumerating homes or probing a login."""
    key = _HOME_KEYS.get(provider)
    return {
        "supports_named_profiles": key is not None,
        "selector": key,
        "verifies_login": False,
        "note": (
            f"Use a local alias for a provisioned {key} directory. The CLI controls login."
            if key else _DEFAULT_ONLY
        ),
    }


@dataclass(frozen=True)
class NativeProfile:
    key: str
    directory: Path = field(repr=False)

    def environment(self) -> dict[str, str]:
        env = {k: os.environ[k] for k in _INHERIT if k in os.environ}
        env[self.key] = str(self.directory)
        return env


def native_profile(store: Store, provider: str, label: str | None, *, bind: bool = False) -> NativeProfile | None:
    """Bind each named alias to one native home, including across supervisor restarts."""
    if label in (None, "default"):
        return None
    key = _HOME_KEYS.get(provider)
    if not key:
        raise ValueError(_DEFAULT_ONLY)
    if sanitize_account_label(label) != label or label != label.lower() or label.endswith("."):
        raise ValueError("Use a lowercase local profile alias without a trailing period.")
    root = Path(os.environ.get("HIVELET_PROFILES_DIR", ""))
    if not root.is_absolute():
        raise ValueError("Set HIVELET_PROFILES_DIR to an absolute directory for named profiles.")
    try:
        path = root.resolve(strict=True) / provider / label
        if not path.is_dir() or path.resolve(strict=True) != path:
            raise ValueError("Named provider profile is missing or redirected.")
    except (OSError, RuntimeError):
        raise ValueError("Cannot access the named provider profile directory.") from None

    digest = hashlib.sha256(os.fsencode(os.path.normcase(path))).hexdigest()
    with store.atomic() as db:
        row = db.execute("SELECT location FROM profile_bindings WHERE provider=? AND alias=?",
                         (provider, label)).fetchone()
        if row and row["location"] != digest:
            raise ValueError("The named profile directory changed. Restore its original location.")
        if not row:
            # A label on a pre-profile session does not prove which CLI login was used.
            if db.execute(
                "SELECT 1 FROM sessions s JOIN agents a ON a.id=s.agent_id "
                "WHERE a.provider=? AND a.account_ref=? AND s.provider_session_ref IS NOT NULL LIMIT 1",
                (provider, label),
            ).fetchone():
                raise ValueError("Unverified legacy profile binding. Use a new agent and alias.")
            if bind:
                db.execute("INSERT INTO profile_bindings VALUES(?,?,?)", (provider, label, digest))
    return NativeProfile(key, path)

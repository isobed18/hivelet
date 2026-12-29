"""GitHub repository onboarding backend foundation for Hivelet (Issue #4).

Responsibilities:
- Check GitHub authentication state via authenticated ``gh`` CLI (headless, no tokens exposed).
- List authorized repositories cleanly via ``gh repo list --json``.
- Clone or validate an existing local checkout without touching any other project directory.
- Detect repository tech stack (Python, Node/TS, Rust, Go, Docker, tests) strictly read-only.
- Build a clean, transparent prompt asking an agent to propose a team structure
  (the agent owns all reasoning; Hivelet never rewrites or judges the agent's answer).

All subprocess invocations on Windows pass ``subprocess.CREATE_NO_WINDOW``.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Callable, Mapping, Optional, Sequence


_FULL_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$")
_GITHUB_HTTPS_RE = re.compile(
    r"^https?://(?:[^/@]+@)?github\.com[:/](?P<repo>[A-Za-z0-9._-]+/[A-Za-z0-9._-]+?)(?:\.git)?/?$",
    re.IGNORECASE,
)
_GITHUB_SSH_RE = re.compile(
    r"^(?:ssh://)?git@github\.com[:/](?P<repo>[A-Za-z0-9._-]+/[A-Za-z0-9._-]+?)(?:\.git)?/?$",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_SECRET_TOKEN_RE = re.compile(
    r"(?:Bearer\s+[A-Za-z0-9._\-]+|\b(?:gh[pousr]_[A-Za-z0-9]{10,}|github_pat_[A-Za-z0-9_]{10,}))",
    re.IGNORECASE,
)

_IGNORED_SCAN_DIRS = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        "node_modules",
        ".venv",
        "venv",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        "dist",
        "build",
        "target",
        ".next",
        ".vite",
    }
)


class GitHubOnboardingError(RuntimeError):
    """Base error raised for GitHub onboarding failures."""


class RepoAttachError(GitHubOnboardingError):
    """Raised when attaching or cloning a repository would be unsafe or invalid."""


@dataclass(frozen=True)
class CommandResult:
    """Minimal result shape returned by a subprocess command runner."""

    returncode: int
    stdout: str
    stderr: str


CommandRunner = Callable[[Sequence[str], float, Optional[Mapping[str, str]]], CommandResult]


def windows_creationflags() -> int:
    """Return ``CREATE_NO_WINDOW`` on Windows to prevent popup console windows."""
    if sys.platform == "win32":
        return int(getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return 0


def run_cli_command(
    args: Sequence[str],
    timeout_seconds: float = 30.0,
    env: Optional[Mapping[str, str]] = None,
) -> CommandResult:
    """Run a CLI command (``gh`` or ``git``) headlessly with ``CREATE_NO_WINDOW`` on Windows."""
    if not args:
        raise ValueError("Command args must be non-empty")

    argv = list(args)
    resolved = shutil.which(argv[0])
    if resolved:
        argv[0] = resolved

    kwargs: dict[str, Any] = {
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "timeout": timeout_seconds,
    }
    if env is not None:
        kwargs["env"] = dict(env)

    creationflags = windows_creationflags()
    if creationflags:
        kwargs["creationflags"] = creationflags

    completed = subprocess.run(argv, **kwargs)
    return CommandResult(
        returncode=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
    )


def validate_repo_full_name(full_name: str) -> str:
    """Validate a GitHub ``owner/repo`` identifier and reject traversal or injection."""
    cleaned = full_name.strip()
    if not cleaned or ".." in cleaned or not _FULL_NAME_RE.match(cleaned):
        raise ValueError(f"Invalid GitHub repository full_name: {full_name!r}")
    owner, repo = cleaned.split("/", 1)
    if owner in (".", "..") or repo in (".", ".."):
        raise ValueError(f"Invalid GitHub repository full_name: {full_name!r}")
    return cleaned


def sanitize_display_handle(raw_handle: Optional[str]) -> Optional[str]:
    """Return a display-only, redacted account handle with zero tokens or emails."""
    if not raw_handle or not raw_handle.strip():
        return None
    handle = raw_handle.strip()
    if _SECRET_TOKEN_RE.search(handle):
        return "[redacted]"
    if "@" in handle:
        # Never expose an email address; reduce to masked display handle.
        local = handle.split("@", 1)[0].strip()
        handle = local or "account"
    if len(handle) <= 3:
        return handle[0] + "*" * (len(handle) - 1)
    return f"{handle[:2]}***{handle[-1]}"


def extract_github_full_name_from_remote(remote_url: str) -> Optional[str]:
    """Extract ``owner/repo`` from a GitHub HTTPS or SSH remote URL."""
    url = remote_url.strip()
    for pattern in (_GITHUB_HTTPS_RE, _GITHUB_SSH_RE):
        match = pattern.match(url)
        if match:
            return match.group("repo")
    return None


@dataclass(frozen=True)
class GitHubAuthStatus:
    """Authentication status reported by ``gh auth status`` (zero tokens)."""

    authenticated: bool
    account_handle: Optional[str]
    scopes: tuple[str, ...]
    host: str = "github.com"
    error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "authenticated": self.authenticated,
            "account_handle": self.account_handle,
            "scopes": list(self.scopes),
            "host": self.host,
            "error": self.error,
        }


@dataclass(frozen=True)
class RepoSummary:
    """Summary metadata for an authorized GitHub repository."""

    full_name: str
    private: bool
    default_branch: str
    url: str
    description: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "full_name": self.full_name,
            "private": self.private,
            "default_branch": self.default_branch,
            "url": self.url,
            "description": self.description,
        }


@dataclass(frozen=True)
class AttachedRepo:
    """Result of cloning or attaching to a local repository checkout."""

    full_name: str
    local_path: Path
    action: str  # "cloned" | "attached"
    remote_url: Optional[str] = None
    current_branch: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "full_name": self.full_name,
            "local_path": str(self.local_path),
            "action": self.action,
            "remote_url": self.remote_url,
            "current_branch": self.current_branch,
        }


@dataclass(frozen=True)
class DetectedStack:
    """Read-only summary of languages, tooling, Docker, and test signals in a repo."""

    languages: tuple[str, ...]
    tools: tuple[str, ...]
    has_docker: bool
    has_tests: bool
    test_indicators: tuple[str, ...]
    config_files: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "languages": list(self.languages),
            "tools": list(self.tools),
            "has_docker": self.has_docker,
            "has_tests": self.has_tests,
            "test_indicators": list(self.test_indicators),
            "config_files": list(self.config_files),
        }


def detect_repo_stack(repo_path: Path | str, *, max_depth: int = 3) -> DetectedStack:
    """Lightweight, strictly read-only repository stack detector.

    Inspects repository manifests, top-level/shallow file extensions, Dockerfiles,
    and test indicators without executing any code or modifying files.
    """
    root = Path(repo_path)
    if not root.exists() or not root.is_dir():
        raise FileNotFoundError(f"Repository path does not exist or is not a directory: {root}")

    languages: set[str] = set()
    tools: set[str] = set()
    test_indicators: set[str] = set()
    config_files: set[str] = set()
    has_docker = False

    def _walk(current: Path, depth: int) -> None:
        nonlocal has_docker
        if depth > max_depth:
            return
        try:
            entries = sorted(current.iterdir(), key=lambda p: p.name.lower())
        except OSError:
            return

        for entry in entries:
            name = entry.name
            lower = name.lower()

            if entry.is_dir():
                if name in _IGNORED_SCAN_DIRS:
                    continue
                if lower in ("tests", "test", "__tests__", "spec", "specs"):
                    test_indicators.add(f"{name}/")
                if lower == ".github":
                    workflows = entry / "workflows"
                    if workflows.is_dir():
                        tools.add("GitHub Actions")
                _walk(entry, depth + 1)
                continue

            if not entry.is_file():
                continue

            rel = entry.relative_to(root).as_posix()

            # Python signals
            if lower in ("pyproject.toml", "setup.py", "setup.cfg", "requirements.txt", "pipfile"):
                languages.add("Python")
                config_files.add(rel)
                if lower == "pyproject.toml":
                    try:
                        content = entry.read_text(encoding="utf-8", errors="ignore")
                        if "pytest" in content.lower():
                            test_indicators.add("pytest")
                            tools.add("pytest")
                    except OSError:
                        pass
            elif lower == "pytest.ini" or lower == "conftest.py":
                languages.add("Python")
                test_indicators.add("pytest")
                tools.add("pytest")
                config_files.add(rel)
            elif lower.endswith(".py"):
                languages.add("Python")
                if lower.startswith("test_") or lower.endswith("_test.py"):
                    test_indicators.add(rel)

            # Node / JS / TS signals
            if lower == "package.json":
                tools.add("Node.js")
                config_files.add(rel)
                try:
                    pkg = json.loads(entry.read_text(encoding="utf-8", errors="ignore"))
                    if isinstance(pkg, dict):
                        deps: dict[str, Any] = {}
                        for section in ("dependencies", "devDependencies"):
                            sec_val = pkg.get(section)
                            if isinstance(sec_val, dict):
                                deps.update(sec_val)
                        if "typescript" in deps:
                            languages.add("TypeScript")
                        else:
                            languages.add("JavaScript")
                        scripts = pkg.get("scripts")
                        if isinstance(scripts, dict) and "test" in scripts:
                            test_indicators.add("npm test")
                        for runner in ("vitest", "jest", "playwright", "mocha"):
                            if runner in deps:
                                test_indicators.add(runner)
                                tools.add(runner)
                except (OSError, json.JSONDecodeError):
                    languages.add("JavaScript")
            elif lower == "tsconfig.json":
                languages.add("TypeScript")
                config_files.add(rel)
            elif lower in ("pnpm-lock.yaml", "yarn.lock", "package-lock.json"):
                tools.add("Node.js")
                config_files.add(rel)
            elif lower.endswith((".ts", ".tsx")):
                languages.add("TypeScript")
                if ".test." in lower or ".spec." in lower:
                    test_indicators.add(rel)
            elif lower.endswith((".js", ".jsx", ".mjs", ".cjs")):
                languages.add("JavaScript")
                if ".test." in lower or ".spec." in lower:
                    test_indicators.add(rel)
            elif lower.startswith(("vitest.config.", "jest.config.")):
                test_indicators.add(name)
                config_files.add(rel)

            # Rust signals
            if lower == "cargo.toml":
                languages.add("Rust")
                tools.add("Cargo")
                config_files.add(rel)
            elif lower.endswith(".rs"):
                languages.add("Rust")

            # Go signals
            if lower == "go.mod":
                languages.add("Go")
                tools.add("Go Modules")
                config_files.add(rel)
            elif lower.endswith(".go"):
                languages.add("Go")
                if lower.endswith("_test.go"):
                    test_indicators.add(rel)

            # Docker signals
            if (
                lower == "dockerfile"
                or lower.startswith("dockerfile.")
                or lower in ("docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml")
            ):
                has_docker = True
                tools.add("Docker")
                config_files.add(rel)

    _walk(root, 0)

    return DetectedStack(
        languages=tuple(sorted(languages)),
        tools=tuple(sorted(tools)),
        has_docker=has_docker,
        has_tests=bool(test_indicators),
        test_indicators=tuple(sorted(test_indicators)[:12]),
        config_files=tuple(sorted(config_files)[:20]),
    )


def build_team_proposal_prompt(
    repo_summary: RepoSummary,
    detected_stack: DetectedStack,
) -> str:
    """Build a transparent prompt asking an agent to propose a team structure.

    Ownership boundary: the agent owns all reasoning, role design, and provider
    assignments. Hivelet constructs the factual repository brief and delivers
    the agent's response verbatim without rewriting or judging it.
    """
    visibility = "private" if repo_summary.private else "public"
    description = repo_summary.description.strip() or "(no repository description provided)"
    default_branch = repo_summary.default_branch.strip() or "(uninitialized / none)"
    languages_str = ", ".join(detected_stack.languages) if detected_stack.languages else "none detected"
    tools_str = ", ".join(detected_stack.tools) if detected_stack.tools else "none detected"
    configs_str = (
        ", ".join(detected_stack.config_files) if detected_stack.config_files else "none detected"
    )
    tests_str = (
        f"yes ({', '.join(detected_stack.test_indicators)})"
        if detected_stack.has_tests
        else "no test suite detected yet"
    )
    docker_str = "yes" if detected_stack.has_docker else "no"

    return (
        "You are proposing an initial multi-agent team structure for a GitHub repository "
        "being onboarded into Hivelet.\n\n"
        "Repository Summary:\n"
        f"- Repository: {repo_summary.full_name} ({visibility})\n"
        f"- Default branch: {default_branch}\n"
        f"- Description: {description}\n\n"
        "Detected Tech Stack (read-only local scan):\n"
        f"- Languages: {languages_str}\n"
        f"- Tooling: {tools_str}\n"
        f"- Docker: {docker_str}\n"
        f"- Tests: {tests_str}\n"
        f"- Key config files: {configs_str}\n\n"
        "Task:\n"
        "Propose a right-sized team (or solo agent if appropriate) to work on this repository. "
        "Include:\n"
        "1. Recommended agent roles and clear file/module ownership boundaries.\n"
        "2. Suggested provider distribution (e.g., pairing two distinct providers for "
        "implementation and review when beneficial).\n"
        "3. Concrete verification and PR workflow suited to the detected stack.\n"
        "4. Any immediate risks, missing tests, or onboarding prerequisites to clarify "
        "with the repository owner.\n\n"
        "Note: You own the reasoning and structure of your proposal; Hivelet will present "
        "your answer directly to the user without rewriting or judging it."
    )


class GitHubOnboardingService:
    """Authenticated ``gh`` CLI onboarding service with dependency injection for testing."""

    def __init__(
        self,
        *,
        gh_executable: str = "gh",
        git_executable: str = "git",
        host: str = "github.com",
        timeout_seconds: float = 30.0,
        command_runner: CommandRunner = run_cli_command,
    ) -> None:
        self.gh_executable = gh_executable
        self.git_executable = git_executable
        self.host = host
        self.timeout_seconds = timeout_seconds
        self.command_runner = command_runner

    def check_auth_status(self) -> GitHubAuthStatus:
        """Inspect ``gh auth status --json hosts`` without ever requesting tokens."""
        try:
            result = self.command_runner(
                [self.gh_executable, "auth", "status", "--json", "hosts"],
                self.timeout_seconds,
                None,
            )
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error=f"gh CLI unavailable ({type(exc).__name__})",
            )

        if result.returncode != 0 and not result.stdout.strip():
            err_msg = _SECRET_TOKEN_RE.sub(
                "[redacted]",
                _EMAIL_RE.sub("[redacted-email]", (result.stderr or "").strip()),
            )
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error=err_msg or f"gh auth status exited with code {result.returncode}",
            )

        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError:
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error="Unable to parse JSON output from gh auth status",
            )

        hosts = payload.get("hosts") if isinstance(payload, dict) else None
        if not isinstance(hosts, dict):
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error="No authenticated GitHub hosts found",
            )

        entries = hosts.get(self.host)
        if not isinstance(entries, list) or not entries:
            # Fall back to first host entry if custom host wasn't matched.
            for host_entries in hosts.values():
                if isinstance(host_entries, list) and host_entries:
                    entries = host_entries
                    break

        if not isinstance(entries, list) or not entries:
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error="No active GitHub accounts found",
            )

        active_entry = next(
            (e for e in entries if isinstance(e, dict) and e.get("active")),
            entries[0] if isinstance(entries[0], dict) else None,
        )
        if not isinstance(active_entry, dict):
            return GitHubAuthStatus(
                authenticated=False,
                account_handle=None,
                scopes=(),
                host=self.host,
                error="Malformed gh auth status account entry",
            )

        state = str(active_entry.get("state") or "").strip().lower()
        authenticated = state == "success"
        raw_login = active_entry.get("login")
        handle = sanitize_display_handle(str(raw_login) if isinstance(raw_login, str) else None)
        raw_scopes = active_entry.get("scopes") or ""
        scopes = tuple(
            sorted(
                {
                    part.strip().strip("'\"")
                    for part in str(raw_scopes).split(",")
                    if part.strip().strip("'\"")
                }
            )
        )
        resolved_host = str(active_entry.get("host") or self.host)

        return GitHubAuthStatus(
            authenticated=authenticated,
            account_handle=handle,
            scopes=scopes,
            host=resolved_host,
            error=None if authenticated else f"GitHub auth state is '{state or 'unknown'}'",
        )

    def list_authorized_repos(
        self,
        *,
        limit: int = 50,
        owner: Optional[str] = None,
    ) -> list[RepoSummary]:
        """List authorized GitHub repositories via ``gh repo list --json``."""
        if limit < 1 or limit > 1000:
            raise ValueError("limit must be between 1 and 1000")

        cmd = [self.gh_executable, "repo", "list"]
        if owner is not None:
            cleaned_owner = owner.strip()
            if not re.match(r"^[A-Za-z0-9._-]+$", cleaned_owner):
                raise ValueError(f"Invalid GitHub owner: {owner!r}")
            cmd.append(cleaned_owner)
        cmd.extend(
            [
                "--limit",
                str(limit),
                "--json",
                "nameWithOwner,isPrivate,defaultBranchRef,url,description",
            ]
        )

        try:
            result = self.command_runner(cmd, self.timeout_seconds, None)
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
            raise GitHubOnboardingError(
                f"Failed to execute gh repo list ({type(exc).__name__})"
            ) from exc

        if result.returncode != 0:
            err_text = _SECRET_TOKEN_RE.sub("[redacted]", (result.stderr or "").strip())
            raise GitHubOnboardingError(
                f"gh repo list failed (code {result.returncode}): {err_text}"
            )

        try:
            raw_items = json.loads(result.stdout or "[]")
        except json.JSONDecodeError as exc:
            raise GitHubOnboardingError("Invalid JSON returned by gh repo list") from exc

        if not isinstance(raw_items, list):
            raise GitHubOnboardingError("Unexpected response shape from gh repo list")

        repos: list[RepoSummary] = []
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            full_name = str(item.get("nameWithOwner") or "").strip()
            if not full_name:
                continue
            branch_ref = item.get("defaultBranchRef")
            default_branch = ""
            if isinstance(branch_ref, dict) and isinstance(branch_ref.get("name"), str):
                default_branch = branch_ref["name"].strip()
            repos.append(
                RepoSummary(
                    full_name=full_name,
                    private=bool(item.get("isPrivate", False)),
                    default_branch=default_branch,
                    url=str(item.get("url") or "").strip(),
                    description=str(item.get("description") or "").strip(),
                )
            )
        return repos

    def attach_or_clone_repo(
        self,
        full_name: str,
        target_dir: Path | str,
    ) -> AttachedRepo:
        """Clone ``full_name`` into ``target_dir`` or safely validate an existing checkout.

        Never touches sibling directories or unrelated projects. Raises ``RepoAttachError``
        if ``target_dir`` exists and is not a git checkout of ``full_name``.
        """
        validated_name = validate_repo_full_name(full_name)
        dest = Path(target_dir)

        if dest.exists():
            if not dest.is_dir():
                raise RepoAttachError(f"Target path exists and is not a directory: {dest}")
            has_contents = any(dest.iterdir())
            if has_contents:
                return self._validate_existing_checkout(validated_name, dest)

        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            clone_res = self.command_runner(
                [self.gh_executable, "repo", "clone", validated_name, str(dest)],
                max(self.timeout_seconds, 120.0),
                None,
            )
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
            raise RepoAttachError(
                f"Failed to clone {validated_name} ({type(exc).__name__})"
            ) from exc

        if clone_res.returncode != 0:
            err_text = _SECRET_TOKEN_RE.sub("[redacted]", (clone_res.stderr or "").strip())
            raise RepoAttachError(
                f"gh repo clone {validated_name} failed (code {clone_res.returncode}): {err_text}"
            )

        remote_url, current_branch = self._inspect_git_metadata(dest)
        return AttachedRepo(
            full_name=validated_name,
            local_path=dest,
            action="cloned",
            remote_url=remote_url,
            current_branch=current_branch,
        )

    def _validate_existing_checkout(self, full_name: str, dest: Path) -> AttachedRepo:
        git_marker = dest / ".git"
        if not git_marker.exists():
            raise RepoAttachError(
                f"Refusing to overwrite non-git directory {dest}; choose an empty path "
                f"or an existing checkout of {full_name}."
            )

        remote_url, current_branch = self._inspect_git_metadata(dest)
        if not remote_url:
            raise RepoAttachError(
                f"Existing git repository at {dest} has no 'origin' remote configured."
            )

        detected_name = extract_github_full_name_from_remote(remote_url)
        if not detected_name or detected_name.lower() != full_name.lower():
            raise RepoAttachError(
                f"Existing git repository at {dest} points to '{detected_name or remote_url}', "
                f"not '{full_name}'. Refusing to touch another project."
            )

        return AttachedRepo(
            full_name=full_name,
            local_path=dest,
            action="attached",
            remote_url=remote_url,
            current_branch=current_branch,
        )

    def _inspect_git_metadata(self, repo_dir: Path) -> tuple[Optional[str], Optional[str]]:
        remote_url: Optional[str] = None
        current_branch: Optional[str] = None

        try:
            remote_res = self.command_runner(
                [self.git_executable, "-C", str(repo_dir), "remote", "get-url", "origin"],
                self.timeout_seconds,
                None,
            )
            if remote_res.returncode == 0 and remote_res.stdout.strip():
                remote_url = remote_res.stdout.strip()
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
            pass

        try:
            branch_res = self.command_runner(
                [self.git_executable, "-C", str(repo_dir), "rev-parse", "--abbrev-ref", "HEAD"],
                self.timeout_seconds,
                None,
            )
            if branch_res.returncode == 0 and branch_res.stdout.strip():
                current_branch = branch_res.stdout.strip()
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
            pass

        return remote_url, current_branch

    def origin_remote_repo(self, repo_dir: Path | str) -> Optional[str]:
        """Return ``owner/repo`` from the local checkout's ``origin`` remote, if it is GitHub."""
        try:
            remote_res = self.command_runner(
                [self.git_executable, "-C", str(Path(repo_dir)), "remote", "get-url", "origin"],
                self.timeout_seconds,
                None,
            )
        except FileNotFoundError as exc:
            raise GitHubOnboardingError("Git (`git`) is not installed or not on PATH.") from exc
        except (OSError, subprocess.TimeoutExpired):
            return None
        if remote_res.returncode != 0 or not remote_res.stdout.strip():
            return None
        return extract_github_full_name_from_remote(remote_res.stdout.strip())

    def _gh_api_get(self, endpoint: str) -> Any:
        # Strictly read-only: explicit GET, validated path only, no untrusted text in argv.
        try:
            result = self.command_runner(
                [self.gh_executable, "api", "-X", "GET", endpoint],
                self.timeout_seconds,
                None,
            )
        except FileNotFoundError as exc:
            raise GitHubOnboardingError("GitHub CLI (`gh`) is not installed or not on PATH.") from exc
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise GitHubOnboardingError(f"Failed to execute gh api ({type(exc).__name__})") from exc
        if result.returncode != 0:
            err_text = _SECRET_TOKEN_RE.sub(
                "[redacted]", _EMAIL_RE.sub("[redacted-email]", (result.stderr or "").strip())
            )
            raise GitHubOnboardingError(f"gh api failed (code {result.returncode}): {err_text}")
        try:
            return json.loads(result.stdout or "null")
        except json.JSONDecodeError as exc:
            raise GitHubOnboardingError("Invalid JSON returned by gh api") from exc

    def list_open_issues(self, full_name: str, *, limit: int = 50) -> list[dict[str, Any]]:
        """List open GitHub issues (excluding pull requests) via read-only ``gh api``."""
        validated = validate_repo_full_name(full_name)
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
        # GitHub mixes pull requests into this list, so one page can hold few or no issues.
        raw: list[Any] = []
        for page in range(1, 11):
            batch = self._gh_api_get(f"repos/{validated}/issues?state=open&per_page=100&page={page}")
            if not isinstance(batch, list):
                raise GitHubOnboardingError("Unexpected response shape from gh api issues")
            raw += [item for item in batch if isinstance(item, dict) and "pull_request" not in item]
            if len(batch) < 100 or len(raw) >= limit:
                break
        issues: list[dict[str, Any]] = []
        for item in raw[:limit]:
            number = item.get("number")
            if type(number) is not int or number < 1:
                continue
            user = item.get("user")
            author = str(user.get("login") or "unknown") if isinstance(user, dict) else "unknown"
            labels = [
                str(lbl.get("name")).strip()
                for lbl in (item.get("labels") or ())
                if isinstance(lbl, dict) and isinstance(lbl.get("name"), str) and lbl["name"].strip()
            ]
            issues.append(
                {
                    "number": number,
                    "title": str(item.get("title") or ""),
                    "author": author,
                    "author_association": str(item.get("author_association") or "NONE"),
                    "labels": labels,
                    "created_at": str(item.get("created_at") or ""),
                    "state": str(item.get("state") or "open"),
                }
            )
        return issues

    def get_issue(self, full_name: str, number: int, *, comment_limit: int = 31) -> dict[str, Any]:
        """Fetch one GitHub issue and its comments via read-only ``gh api``."""
        validated = validate_repo_full_name(full_name)
        if type(number) is not int or number < 1:
            raise ValueError("Issue number must be a positive integer")
        if comment_limit < 1 or comment_limit > 100:
            raise ValueError("comment_limit must be between 1 and 100")
        item = self._gh_api_get(f"repos/{validated}/issues/{number}")
        if not isinstance(item, dict) or "pull_request" in item or type(item.get("number")) is not int:
            raise GitHubOnboardingError(f"GitHub issue #{number} was not found in {validated}")
        raw_comments = self._gh_api_get(f"repos/{validated}/issues/{number}/comments?per_page={comment_limit}")
        if not isinstance(raw_comments, list):
            raise GitHubOnboardingError("Unexpected response shape from gh api issue comments")
        user = item.get("user")
        author = str(user.get("login") or "unknown") if isinstance(user, dict) else "unknown"
        labels = [
            str(lbl.get("name")).strip()
            for lbl in (item.get("labels") or ())
            if isinstance(lbl, dict) and isinstance(lbl.get("name"), str) and lbl["name"].strip()
        ]
        comments = []
        for c in raw_comments:
            if not isinstance(c, dict):
                continue
            c_user = c.get("user")
            comments.append(
                {
                    "author": str(c_user.get("login") or "unknown") if isinstance(c_user, dict) else "unknown",
                    "author_association": str(c.get("author_association") or "NONE"),
                    "created_at": str(c.get("created_at") or ""),
                    "body": str(c.get("body") or ""),
                }
            )
        return {
            "number": int(item["number"]),
            "title": str(item.get("title") or ""),
            "body": str(item.get("body") or ""),
            "author": author,
            "author_association": str(item.get("author_association") or "NONE"),
            "labels": labels,
            "created_at": str(item.get("created_at") or ""),
            "state": str(item.get("state") or "open"),
            "comments": comments,
        }

    @staticmethod
    def detect_repo_stack(repo_path: Path | str, *, max_depth: int = 3) -> DetectedStack:
        """Detect tech stack of a local repository checkout (read-only)."""
        return detect_repo_stack(repo_path, max_depth=max_depth)

    @staticmethod
    def build_team_proposal_prompt(
        repo_summary: RepoSummary,
        detected_stack: DetectedStack,
    ) -> str:
        """Build a clean, transparent team-proposal prompt for an onboarding agent."""
        return build_team_proposal_prompt(repo_summary, detected_stack)

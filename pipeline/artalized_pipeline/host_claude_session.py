# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Locate, evaluate and renew the host Claude Code OAuth session.

Shared by the runner (which renews a near-expiry host login before handing a node a copy of
it) and `artalized doctor` (which reports the same verdict ahead of time), so the two can
never disagree about the precedence or the renewal window.

Renewal is delegated to the host's own `claude` CLI, so the engine never reads or writes the
refresh token; see `renew_host_session`.
"""

import copy
import hashlib
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from .host_file_lock import exclusive_file_lock

CLAUDE_CONFIG_DIR_ENV_VAR = "CLAUDE_CONFIG_DIR"
CLAUDE_OAUTH_CREDENTIALS_FILENAME = ".credentials.json"
CLAUDE_HOME_CONFIG_DIRNAME = ".claude"

# A dedicated long-lived OAuth token (`claude setup-token`); preferred over copying
# the interactive session because it carries no refresh token.
CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR = "CLAUDE_CODE_OAUTH_TOKEN"

# Renewal window: a host session with less life than this left is renewed before a node runs
# on a copy of it. It is not a refusal threshold; only a login that cannot be renewed is refused.
OAUTH_MIN_REMAINING_SECONDS_ENV_VAR = "ARTALIZED_OAUTH_MIN_REMAINING_SECONDS"
OAUTH_MIN_REMAINING_SECONDS_DEFAULT = 1800

# How often a running node's login copy is compared with the host login.
SESSION_COPY_POLL_SECONDS = 2.0
# How often a running node asks for a renewal; a failing one is not retried on every poll.
SESSION_RENEWAL_CHECK_SECONDS = 60.0

# Bounds how long a stuck CLI can hold the renewal lock and the node.
RENEWAL_TIMEOUT_SECONDS = 60
# Fixed, environment-independent parent of the per-user lock directory: engine processes started
# with different XDG_RUNTIME_DIR or TMPDIR values must still contend on one lock.
RENEWAL_LOCK_PARENT = Path("/tmp")
RENEWAL_LOCK_DIRNAME_PREFIX = "artalized-host-session-"
RENEWAL_LOCK_SUFFIX = ".renew.lock"
# The CLI refreshes a login only this close to its expiry. Measured with CLI 2.1.358, fake tokens and
# a proxy standing in for the OAuth endpoint: a refresh at 290 s remaining or less, none at 330 s or
# more. At or below this buffer an unchanged expiry after a renewer that exited 0 means the refresh
# token is unusable; above it the login is still valid. Re-measure when the CLI changes, in a config
# directory that the CLI has started in before: a first start refreshes on commands that later do not.
CLI_REFRESH_BUFFER_SECONDS = 300
# Makes the CLI refresh a stored login inside CLI_REFRESH_BUFFER_SECONDS: it waits for the refresh,
# spends no tokens and changes nothing. `claude auth status` does not do: since a CLI between 2.1.355
# and 2.1.358 it answers from disk, and at best exits before the refresh is done.
RENEWAL_COMMAND = ("claude", "plugin", "list")
# Fallback for a CLI on which that command does not refresh: one minimal request, which the CLI cannot
# send without refreshing. It costs a few tokens, so it runs only when the login was not renewed. No
# tools, settings, MCP servers or stored session: nothing of the user's runs.
RENEWAL_REQUEST_COMMAND = (
    "claude",
    "-p",
    "Reply with: ok",
    "--model",
    "haiku",
    "--tools",
    "",
    "--setting-sources",
    "",
    "--strict-mcp-config",
    "--no-session-persistence",
)


HOST_LOGIN_REMEDY = (
    "Run `claude` on the host and log in again, or run `claude setup-token` and set "
    f"{CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR} for the server."
)


class HostSessionNotRenewableError(Exception):
    """The host login could not be renewed: the renewer failed or the expiry did not advance.

    `expiry_unchanged` is True only when the renewer ran cleanly and the expiry stayed put; it is
    False for a renewer that failed, so callers word the diagnosis by cause.
    """

    def __init__(self, message: str, *, expiry_unchanged: bool = False) -> None:
        super().__init__(message)
        self.expiry_unchanged = expiry_unchanged


class HostSessionLockUnavailableError(Exception):
    """The per-user renewal lock directory is unusable; a local environment problem, not the login."""


@dataclass(frozen=True)
class HostSessionExpiry:
    """Remaining life of the host session against the renewal window."""

    remaining_seconds: float
    minimum_seconds: int

    @property
    def is_expiring(self) -> bool:
        """True when the session is inside the renewal window."""
        return self.remaining_seconds < self.minimum_seconds


def host_claude_config_dir() -> Path:
    """Return the host directory the Claude Code CLI reads its config from.

    Mirrors the CLI's own resolution order: ``CLAUDE_CONFIG_DIR`` when set, else
    ``~/.claude``. Read from the engine's own process environment -- this is the
    host machine's authentication state, never anything a pack or pipeline controls.
    """
    override = os.environ.get(CLAUDE_CONFIG_DIR_ENV_VAR)
    if override:
        return Path(override)
    return Path.home() / CLAUDE_HOME_CONFIG_DIRNAME


def host_credentials_path() -> Path:
    return host_claude_config_dir() / CLAUDE_OAUTH_CREDENTIALS_FILENAME


def uses_dedicated_token() -> bool:
    return bool(os.environ.get(CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR))


def minimum_remaining_seconds() -> int:
    return int(
        os.environ.get(OAUTH_MIN_REMAINING_SECONDS_ENV_VAR, OAUTH_MIN_REMAINING_SECONDS_DEFAULT)
    )


def evaluate_host_session_expiry(credentials_path: Path) -> HostSessionExpiry | None:
    """Return the session's remaining life, or None when no expiry is readable."""
    try:
        oauth = json.loads(credentials_path.read_text(encoding="utf-8")).get("claudeAiOauth", {})
        expires_at_ms = float(oauth["expiresAt"])
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    return HostSessionExpiry(
        remaining_seconds=expires_at_ms / 1000 - time.time(),
        minimum_seconds=minimum_remaining_seconds(),
    )


@dataclass(frozen=True)
class HostSessionRenewal:
    """Outcome of `ensure_host_session_fresh`."""

    status: Literal["fresh", "renewed", "unrenewed", "unreadable"]
    expiry: HostSessionExpiry | None
    explanation: str = ""


@dataclass(frozen=True)
class HostSessionRenewer:
    """A renewer together with the refresh window it acts in.

    `refresh_buffer_seconds` is the remaining life at or below which the renewer can advance the
    expiry, or None for a renewer that acts at any remaining life. The verdict function reads this
    declared field, so wrapping a renewer never silently drops its window.
    """

    renew: Callable[[Path], None]
    refresh_buffer_seconds: float | None = None

    def __call__(self, credentials_path: Path) -> None:
        self.renew(credentials_path)


def _renew_with_claude_cli(credentials_path: Path) -> None:
    """Make the host's own `claude` CLI refresh the stored login at `credentials_path`.

    Runs RENEWAL_COMMAND, and RENEWAL_REQUEST_COMMAND when that did not renew the login. The CLI owns
    the refresh token; this function never reads or writes it. Raises HostSessionNotRenewableError when
    the last command fails (a missing CLI, a timeout, a non-zero exit) without having renewed the login.
    """
    before = evaluate_host_session_expiry(credentials_path)
    # An empty directory, so that nothing of a project reaches the commands.
    with tempfile.TemporaryDirectory(prefix="artalized-renew-") as directory:
        for command in (RENEWAL_COMMAND, RENEWAL_REQUEST_COMMAND):
            failure = _failure_of_claude(command, directory)
            after = evaluate_host_session_expiry(credentials_path)
            if before is not None and _renewal_advanced(before, after):
                return
    if failure is not None:
        raise failure


def _failure_of_claude(
    command: tuple[str, ...], directory: str
) -> HostSessionNotRenewableError | None:
    """Run one CLI command and return why it failed, or None when it exited 0.

    The operator's environment is passed on unchanged: the credentials path already follows
    CLAUDE_CONFIG_DIR exactly as the CLI resolves it. Bounded by RENEWAL_TIMEOUT_SECONDS.
    """
    try:
        completed = subprocess.run(
            list(command),
            env=os.environ.copy(),
            cwd=directory,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=RENEWAL_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        failure = HostSessionNotRenewableError(f"host session renewal failed: {error}")
        failure.__cause__ = error
        return failure
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip()
        return HostSessionNotRenewableError(
            f"host session renewal exited {completed.returncode}: {detail}"
        )
    return None


# The default renewer; the window is a property of this renewer, the verdict function holds no CLI policy.
renew_host_session = HostSessionRenewer(_renew_with_claude_cli, CLI_REFRESH_BUFFER_SECONDS)


def renewal_lock_path(credentials_path: Path, lock_dir: Path) -> Path:
    """Return the lock file for renewing `credentials_path` inside `lock_dir`.

    A pure function of its arguments: every engine process of the host contends on the same lock
    while different config directories do not.
    """
    digest = hashlib.sha256(str(credentials_path.resolve()).encode("utf-8")).hexdigest()[:16]
    return lock_dir / f"{digest}{RENEWAL_LOCK_SUFFIX}"


def ensure_private_lock_dir() -> Path:
    """Create, if needed, and return the per-user lock directory; verify it can be trusted.

    The directory is `RENEWAL_LOCK_DIRNAME_PREFIX<uid>` under the fixed RENEWAL_LOCK_PARENT so the
    location never depends on the calling process's environment. Raises OSError when the host is
    not POSIX, the directory cannot be created, is a symlink, is owned by another user or is
    accessible to group or others.
    """
    if not hasattr(os, "getuid"):
        raise OSError("the per-user renewal lock needs a POSIX host")
    user_id = os.getuid()
    lock_dir = RENEWAL_LOCK_PARENT / f"{RENEWAL_LOCK_DIRNAME_PREFIX}{user_id}"
    lock_dir.mkdir(mode=0o700, exist_ok=True)
    status = lock_dir.lstat()
    if stat.S_ISLNK(status.st_mode) or status.st_uid != user_id:
        raise PermissionError(f"{lock_dir} is a symlink or owned by another user")
    if status.st_mode & 0o077:
        raise PermissionError(
            f"{lock_dir} is accessible to group or others (mode {status.st_mode & 0o777:o})"
        )
    return lock_dir


def host_renewal_lock_path(credentials_path: Path) -> Path:
    """Return the lock file for `credentials_path` in the verified per-user lock directory."""
    return renewal_lock_path(credentials_path, ensure_private_lock_dir())


def describe_lock_unavailable(error: Exception) -> str:
    """Return the text both the runner and the doctor use for an unusable renewal lock."""
    return (
        f"the host login may need renewal but the per-user renewal lock is unusable ({error}). "
        "Fix or remove the per-user lock directory and try again."
    )


def describe_not_renewable(error: Exception) -> str:
    """Return the text both the runner and the doctor use for a login that could not be renewed."""
    return f"it could not be renewed on the host ({error}). {HOST_LOGIN_REMEDY}"


def _renewal_advanced(before: HostSessionExpiry, after: HostSessionExpiry | None) -> bool:
    return (
        after is not None
        and after.remaining_seconds > before.remaining_seconds
        and not after.is_expiring
    )


def _unrenewed_verdict(expiry: HostSessionExpiry, refresh_buffer: float) -> HostSessionRenewal:
    return HostSessionRenewal(
        status="unrenewed",
        expiry=expiry,
        explanation=(
            f"the Claude CLI refreshes only within {int(refresh_buffer // 60)} minutes of expiry, "
            "so a node runs on the current token without renewing"
        ),
    )


def ensure_host_session_fresh(
    credentials_path: Path,
    *,
    renewer: Callable[[Path], None] | HostSessionRenewer | None = None,
) -> HostSessionRenewal:
    """Return a verdict on the host login, renewing it first when inside the renewal window.

    Outside the window no lock is taken and nothing is renewed. Inside it, one process at a
    time renews under a per-user lock; waiters re-read after taking the lock and skip the
    renewer when another process already renewed. The verdict never fails a valid login:
    "renewed" when the expiry advanced out of the window, "unrenewed" when the renewer declares a
    refresh window (CLI_REFRESH_BUFFER_SECONDS for the CLI) and the login has more life left than
    that: the lock is not taken and the renewer is not run, since it cannot advance the expiry.
    Raises HostSessionNotRenewableError when the renewer fails or the expiry did not advance on a
    login inside the renewer's window, and HostSessionLockUnavailableError when the lock is
    unusable (including on a host without POSIX locking).
    """
    expiry = evaluate_host_session_expiry(credentials_path)
    if expiry is None:
        return HostSessionRenewal(status="unreadable", expiry=None)
    if not expiry.is_expiring:
        return HostSessionRenewal(status="fresh", expiry=expiry)

    chosen = renewer if renewer is not None else renew_host_session
    renew = chosen if isinstance(chosen, HostSessionRenewer) else HostSessionRenewer(chosen)
    refresh_buffer = renew.refresh_buffer_seconds
    if refresh_buffer is not None and expiry.remaining_seconds > refresh_buffer:
        return _unrenewed_verdict(expiry, refresh_buffer)
    with ExitStack() as stack:
        try:
            stack.enter_context(exclusive_file_lock(host_renewal_lock_path(credentials_path)))
        except (OSError, ImportError) as error:
            raise HostSessionLockUnavailableError(
                f"host session renewal lock unavailable: {error}"
            ) from error
        return _renew_under_lock(credentials_path, renew)


def _renew_under_lock(credentials_path: Path, renew: HostSessionRenewer) -> HostSessionRenewal:
    current = evaluate_host_session_expiry(credentials_path)
    if current is None:
        return HostSessionRenewal(status="unreadable", expiry=None)
    if not current.is_expiring:
        return HostSessionRenewal(status="fresh", expiry=current)
    try:
        renew(credentials_path)
    except HostSessionNotRenewableError:
        raise
    except Exception as error:
        raise HostSessionNotRenewableError(f"host session renewal failed: {error}") from error
    after = evaluate_host_session_expiry(credentials_path)
    if _renewal_advanced(current, after):
        return HostSessionRenewal(status="renewed", expiry=after)
    refresh_buffer = renew.refresh_buffer_seconds
    if refresh_buffer is not None:
        detail = (
            f"host session is expired or within {int(refresh_buffer // 60)} minutes of expiry "
            "and the CLI did not refresh it"
        )
    else:
        detail = "host session expiry did not advance after renewal"
    raise HostSessionNotRenewableError(detail, expiry_unchanged=True)


def _session_without_refresh_token(source: Path) -> dict[str, object]:
    """Return the host credentials without `claudeAiOauth.refreshToken`.

    Raises ValueError when `source` is not a JSON object.
    """
    parsed = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"{source} does not hold a JSON object")
    stripped = copy.deepcopy(parsed)
    oauth = stripped.get("claudeAiOauth")
    if isinstance(oauth, dict):
        oauth.pop("refreshToken", None)
    return stripped


def write_session_copy_without_refresh_token(source: Path, destination: Path) -> None:
    """Write a copy of the host credentials without `claudeAiOauth.refreshToken`.

    A node holding no refresh token cannot rotate the operator's login. The host file is only
    read. The copy is written atomically at mode 0o600. Raises ValueError when `source` is not
    a JSON object.
    """
    _write_session_copy(_session_without_refresh_token(source), destination)


def _holds_login(destination: Path, session: dict[str, object]) -> bool:
    """Whether the copy at `destination` still holds the Claude login of `session`.

    Only the login is compared: the CLI keeps other state in the same file, such as the tokens of
    MCP servers, and changes that itself.
    """
    try:
        present = json.loads(destination.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(present, dict) and present.get("claudeAiOauth") == session.get(
        "claudeAiOauth"
    )


def _write_session_copy(session: dict[str, object], destination: Path) -> None:
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", dir=destination.parent, delete=False
    ) as handle:
        temporary_path = Path(handle.name)
        try:
            os.fchmod(handle.fileno(), 0o600)
            json.dump(session, handle)
        except BaseException:
            temporary_path.unlink(missing_ok=True)
            raise
    try:
        os.replace(temporary_path, destination)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


@contextmanager
def keeping_session_copy_current(source: Path, destination: Path) -> Iterator[None]:
    """Keep a node's login copy equal to the host login while the body runs.

    The copy is rewritten when the host login changes and when the copy itself is missing or
    altered: the CLI ends an agent with "Not logged in" on the first request it makes without it,
    and anything the agent runs can reach the file. A rotation of the host login revokes the copied access token, which a node waiting hours on a
    human outlives. The CLI re-reads its credential file, so replacing the copy is enough. The copy
    holds no refresh token and nothing else may be using the host login, so a login nearing expiry
    is renewed on the host too. A failure is reported and retried; it never fails the node.
    """
    stopped = threading.Event()
    follower = threading.Thread(
        target=_follow_host_login, args=(source, destination, stopped), daemon=True
    )
    follower.start()
    try:
        yield
    finally:
        stopped.set()
        # A renewal in flight may take RENEWAL_TIMEOUT_SECONDS; the node does not wait for it.
        follower.join(timeout=SESSION_COPY_POLL_SECONDS)


def _follow_host_login(source: Path, destination: Path, stopped: threading.Event) -> None:
    followed: dict[str, object] | None = None
    next_renewal_check = 0.0
    reported: set[str] = set()
    while not stopped.wait(SESSION_COPY_POLL_SECONDS):
        try:
            if time.monotonic() >= next_renewal_check:
                next_renewal_check = time.monotonic() + SESSION_RENEWAL_CHECK_SECONDS
                ensure_host_session_fresh(source)
            session = _session_without_refresh_token(source)
            host_changed = followed is not None and session != followed
            login_lost = not _holds_login(destination, session)
            if (host_changed or login_lost) and not stopped.is_set():
                _write_session_copy(session, destination)
                if followed is not None and not host_changed:
                    print(
                        "warning: the node's Claude login copy was missing or altered; restored it",
                        file=sys.stderr,
                    )
            followed = session
        except (
            OSError,
            ValueError,
            HostSessionNotRenewableError,
            HostSessionLockUnavailableError,
        ) as error:
            warning = f"warning: could not keep the node's Claude login copy current: {error}"
            if warning not in reported:
                reported.add(warning)
                print(warning, file=sys.stderr)

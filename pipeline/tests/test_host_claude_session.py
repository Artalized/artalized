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

"""Host Claude session location and expiry evaluation."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from artalized_pipeline import host_claude_session as session


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory) -> None:
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path_factory.mktemp("runtime")))
    for name in (
        session.CLAUDE_CONFIG_DIR_ENV_VAR,
        session.CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR,
        session.OAUTH_MIN_REMAINING_SECONDS_ENV_VAR,
    ):
        monkeypatch.delenv(name, raising=False)


def _write_credentials(path: Path, expires_in_seconds: float) -> Path:
    path.write_text(
        json.dumps({"claudeAiOauth": {"expiresAt": (time.time() + expires_in_seconds) * 1000}})
    )
    return path


def test_config_dir_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    assert session.host_claude_config_dir() == tmp_path
    assert session.host_credentials_path() == tmp_path / ".credentials.json"


def test_config_dir_defaults_to_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    assert session.host_claude_config_dir() == tmp_path / ".claude"


def test_dedicated_token_detection(monkeypatch: pytest.MonkeyPatch) -> None:
    assert session.uses_dedicated_token() is False
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "")
    assert session.uses_dedicated_token() is False
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    assert session.uses_dedicated_token() is True


def test_minimum_default_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    assert session.minimum_remaining_seconds() == 1800
    monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "60")
    assert session.minimum_remaining_seconds() == 60


def test_expiry_none_when_file_missing(tmp_path: Path) -> None:
    assert session.evaluate_host_session_expiry(tmp_path / "absent.json") is None


def test_expiry_none_when_unreadable_expiry(tmp_path: Path) -> None:
    path = tmp_path / "c.json"
    path.write_text("{}")
    assert session.evaluate_host_session_expiry(path) is None
    path.write_text("not json")
    assert session.evaluate_host_session_expiry(path) is None


def test_expiring_session(tmp_path: Path) -> None:
    expiry = session.evaluate_host_session_expiry(_write_credentials(tmp_path / "c.json", 60))
    assert expiry is not None and expiry.is_expiring
    assert expiry.minimum_seconds == 1800


def test_healthy_session(tmp_path: Path) -> None:
    expiry = session.evaluate_host_session_expiry(_write_credentials(tmp_path / "c.json", 7200))
    assert expiry is not None and not expiry.is_expiring


def test_override_changes_verdict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "10")
    expiry = session.evaluate_host_session_expiry(_write_credentials(tmp_path / "c.json", 60))
    assert expiry is not None and not expiry.is_expiring


# --- renewal ---------------------------------------------------------------------------------


def _write_login(path: Path, expires_in_seconds: float, refresh_token: str = "refresh-1") -> Path:
    # Written atomically: a concurrent reader outside the renewal lock must never see a truncated file.
    staging = path.with_name(path.name + ".staging")
    staging.write_text(
        json.dumps(
            {
                "claudeAiOauth": {
                    "accessToken": "access",
                    "refreshToken": refresh_token,
                    "expiresAt": (time.time() + expires_in_seconds) * 1000,
                },
                "other": {"keep": True},
            }
        )
    )
    staging.replace(path)
    return path


class _CountingRenewer:
    def __init__(
        self, new_lifetime: float | None = 28800, refresh_buffer_seconds: float | None = None
    ) -> None:
        self.calls = 0
        self.new_lifetime = new_lifetime
        self.window = refresh_buffer_seconds

    def __call__(self, credentials_path: Path) -> None:
        self.calls += 1
        if self.new_lifetime is not None:
            _write_login(credentials_path, self.new_lifetime)

    def declared(self) -> session.HostSessionRenewer:
        """The renewer with its own refresh window declared, as the default CLI one does."""
        return session.HostSessionRenewer(self, self.window)


def test_fresh_skips_renewer_and_lock(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 7200)
    renewer = _CountingRenewer()
    result = session.ensure_host_session_fresh(path, renewer=renewer)
    assert result.status == "fresh" and renewer.calls == 0
    assert not session.host_renewal_lock_path(path).exists()


def test_unreadable_expiry_passes_through(tmp_path: Path) -> None:
    path = tmp_path / ".credentials.json"
    path.write_text("{}")
    renewer = _CountingRenewer()
    result = session.ensure_host_session_fresh(path, renewer=renewer)
    assert result.status == "unreadable" and result.expiry is None and renewer.calls == 0


def test_near_expiry_renews_exactly_once(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 300)
    renewer = _CountingRenewer()
    result = session.ensure_host_session_fresh(path, renewer=renewer)
    assert result.status == "renewed" and renewer.calls == 1
    assert result.expiry is not None and result.expiry.remaining_seconds > 7200


def test_expired_but_renewable_renews(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", -600)
    renewer = _CountingRenewer()
    assert session.ensure_host_session_fresh(path, renewer=renewer).status == "renewed"
    assert renewer.calls == 1


def test_default_renewer_resolved_at_call_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)
    renewer = _CountingRenewer()
    monkeypatch.setattr(session, "renew_host_session", renewer)
    assert session.ensure_host_session_fresh(path).status == "renewed"
    assert renewer.calls == 1


def test_reread_after_lock_skips_renewer(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)
    renewer = _CountingRenewer()
    # Another process renews while this caller waits for the lock.
    with session.exclusive_file_lock(session.host_renewal_lock_path(path)):
        import threading

        results: list[session.HostSessionRenewal] = []
        thread = threading.Thread(
            target=lambda: results.append(session.ensure_host_session_fresh(path, renewer=renewer))
        )
        thread.start()
        time.sleep(0.2)
        _write_login(path, 28800)
    thread.join(timeout=10)
    assert results[0].status == "fresh" and renewer.calls == 0


def test_concurrent_threads_renew_once(tmp_path: Path) -> None:
    from concurrent.futures import ThreadPoolExecutor

    path = _write_login(tmp_path / ".credentials.json", 60)
    renewer = _CountingRenewer()
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(lambda _: session.ensure_host_session_fresh(path, renewer=renewer), range(8))
        )
    assert renewer.calls == 1
    assert all(
        result.expiry is not None and result.expiry.remaining_seconds > 7200 for result in results
    )
    assert json.loads(path.read_text())["claudeAiOauth"]["refreshToken"] == "refresh-1"


def test_concurrent_processes_renew_once(tmp_path: Path) -> None:
    import subprocess
    import sys

    path = _write_login(tmp_path / ".credentials.json", 60)
    counter = tmp_path / "calls.txt"
    script = """
import json, sys, time
from pathlib import Path
from artalized_pipeline import host_claude_session as s
path, counter = Path(sys.argv[1]), Path(sys.argv[2])
def renewer(p):
    with counter.open("a") as f:
        f.write("x\\n")
    time.sleep(0.3)
    data = json.loads(p.read_text())
    data["claudeAiOauth"]["expiresAt"] = (time.time() + 28800) * 1000
    p.write_text(json.dumps(data))
result = s.ensure_host_session_fresh(path, renewer=renewer)
print(result.status, result.expiry.remaining_seconds > 7200)
"""
    processes = [
        # unread-pipe-ok: prints two words, which communicate() reads
        subprocess.Popen(
            [sys.executable, "-c", script, str(path), str(counter)],
            stdout=subprocess.PIPE,
            text=True,
        )
        for _ in range(4)
    ]
    outputs = [process.communicate(timeout=60)[0].split() for process in processes]
    assert all(process.returncode == 0 for process in processes)
    assert len(counter.read_text().splitlines()) == 1
    assert all(output[1] == "True" for output in outputs)
    assert sorted(output[0] for output in outputs) == ["fresh", "fresh", "fresh", "renewed"]
    assert json.loads(path.read_text())["claudeAiOauth"]["refreshToken"] == "refresh-1"


def test_not_renewable_when_renewer_raises_and_lock_released(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)

    def failing(_: Path) -> None:
        raise RuntimeError("boom")

    with pytest.raises(session.HostSessionNotRenewableError):
        session.ensure_host_session_fresh(path, renewer=failing)
    # The lock was released: a second caller proceeds and renews.
    renewer = _CountingRenewer()
    assert session.ensure_host_session_fresh(path, renewer=renewer).status == "renewed"


def test_not_renewable_when_expiry_unchanged(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)
    renewer = _CountingRenewer(new_lifetime=None)
    with pytest.raises(session.HostSessionNotRenewableError):
        session.ensure_host_session_fresh(path, renewer=renewer)
    assert renewer.calls == 1


@pytest.mark.parametrize("remaining", [-3600, 0, 60, 1799])
def test_window_never_refuses_a_renewable_login(tmp_path: Path, remaining: float) -> None:
    path = _write_login(tmp_path / ".credentials.json", remaining)
    assert session.ensure_host_session_fresh(path, renewer=_CountingRenewer()).status == "renewed"


def test_window_env_var_sets_window(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write_login(tmp_path / ".credentials.json", 600)
    renewer = _CountingRenewer(new_lifetime=100000)
    monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "300")
    assert session.ensure_host_session_fresh(path, renewer=renewer).status == "fresh"
    assert renewer.calls == 0
    monkeypatch.setenv("ARTALIZED_OAUTH_MIN_REMAINING_SECONDS", "900")
    assert session.ensure_host_session_fresh(path, renewer=renewer).status == "renewed"
    assert renewer.calls == 1


def test_default_renewer_failure_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess

    path = _write_login(tmp_path / ".credentials.json", 60)
    seen: dict[str, object] = {}

    def fake_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen.update(kwargs)
        return subprocess.CompletedProcess(command, 1, "", "login expired")

    monkeypatch.setattr(session.subprocess, "run", fake_run)
    with pytest.raises(session.HostSessionNotRenewableError, match="login expired"):
        session.renew_host_session(path)
    assert seen["timeout"] == session.RENEWAL_TIMEOUT_SECONDS


def _fake_cli(
    monkeypatch: pytest.MonkeyPatch, path: Path, *, renews: str, request_exit: int = 0
) -> list[str]:
    """Replace the CLI by one that renews the login on `renews` ("plugin", "-p" or never)."""
    import subprocess

    calls: list[str] = []

    def fake_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command[1])
        if command[1] == renews:
            _write_login(path, 28800)
        code = request_exit if command[1] == "-p" else 0
        return subprocess.CompletedProcess(command, code, "Not logged in" if code else "", "")

    monkeypatch.setattr(session.subprocess, "run", fake_run)
    return calls


def test_default_renewer_spends_no_request_when_the_first_command_renews(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_login(tmp_path / ".credentials.json", -3600)
    calls = _fake_cli(monkeypatch, path, renews="plugin")
    assert session.ensure_host_session_fresh(path).status == "renewed"
    assert calls == ["plugin"]


@pytest.mark.parametrize("request_exit", [0, 1])
def test_default_renewer_sends_one_request_when_the_first_command_does_not_renew(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request_exit: int
) -> None:
    path = _write_login(tmp_path / ".credentials.json", -3600)
    calls = _fake_cli(monkeypatch, path, renews="-p", request_exit=request_exit)
    assert session.ensure_host_session_fresh(path).status == "renewed"
    assert calls == ["plugin", "-p"]


def test_default_renewer_reports_a_login_that_no_command_renews(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_login(tmp_path / ".credentials.json", -3600)
    _fake_cli(monkeypatch, path, renews="never", request_exit=1)
    with pytest.raises(session.HostSessionNotRenewableError, match="Not logged in"):
        session.ensure_host_session_fresh(path)


def test_default_renewer_timeout_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess

    def fake_run(command: list[str], **kwargs: object) -> None:
        raise subprocess.TimeoutExpired(command, 60)

    monkeypatch.setattr(session.subprocess, "run", fake_run)
    with pytest.raises(session.HostSessionNotRenewableError):
        session.renew_host_session(_write_login(tmp_path / ".credentials.json", 60))


def test_copy_strips_refresh_token(tmp_path: Path) -> None:
    source = _write_login(tmp_path / "host.json", 7200)
    original = source.read_bytes()
    destination = tmp_path / "scoped.json"
    session.write_session_copy_without_refresh_token(source, destination)
    copied = json.loads(destination.read_text())
    assert "refreshToken" not in copied["claudeAiOauth"]
    assert copied["claudeAiOauth"]["accessToken"] == "access"
    assert copied["other"] == {"keep": True}
    assert destination.stat().st_mode & 0o777 == 0o600
    assert source.read_bytes() == original
    assert sorted(entry.name for entry in tmp_path.iterdir()) == ["host.json", "scoped.json"]


def test_copy_rejects_bad_json(tmp_path: Path) -> None:
    source = tmp_path / "host.json"
    source.write_text("not json")
    with pytest.raises(ValueError):
        session.write_session_copy_without_refresh_token(source, tmp_path / "out.json")
    source.write_text("[1]")
    with pytest.raises(ValueError):
        session.write_session_copy_without_refresh_token(source, tmp_path / "out.json")
    assert not (tmp_path / "out.json").exists()


# --- findings bug-001..bug-003 ----------------------------------------------------------------


def test_band_5_to_30_minutes_noop_renewer_is_unrenewed_not_refused(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 1080)
    renewer = _CountingRenewer(new_lifetime=None, refresh_buffer_seconds=300)
    result = session.ensure_host_session_fresh(path, renewer=renewer.declared())
    assert result.status == "unrenewed" and renewer.calls == 0
    assert not session.host_renewal_lock_path(path).exists()
    assert result.expiry is not None and result.expiry.remaining_seconds > 1000


def test_band_at_or_below_cli_buffer_noop_renewer_is_refused(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 200)
    with pytest.raises(session.HostSessionNotRenewableError, match="did not refresh"):
        session.ensure_host_session_fresh(
            path, renewer=_CountingRenewer(new_lifetime=None, refresh_buffer_seconds=300).declared()
        )


def test_band_at_or_below_cli_buffer_advancing_renewer_is_renewed(tmp_path: Path) -> None:
    path = _write_login(tmp_path / ".credentials.json", 200)
    result = session.ensure_host_session_fresh(path, renewer=_CountingRenewer())
    assert result.status == "renewed"
    assert json.loads(path.read_text())["claudeAiOauth"]["expiresAt"] / 1000 > time.time() + 7200


def test_lock_dir_failure_is_a_lock_error_not_an_invalid_login(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)

    def failing_lock_path(_: Path) -> Path:
        raise PermissionError("read-only")

    monkeypatch.setattr(session, "host_renewal_lock_path", failing_lock_path)
    renewer = _CountingRenewer()
    with pytest.raises(session.HostSessionLockUnavailableError, match="lock unavailable"):
        session.ensure_host_session_fresh(path, renewer=renewer)
    assert renewer.calls == 0


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_read_only_config_dir_still_renews(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    path = _write_login(config_dir / ".credentials.json", 60)
    seen: list[Path] = []

    def renewer(credentials_path: Path) -> None:
        seen.append(credentials_path)
        config_dir.chmod(0o700)
        _write_login(credentials_path, 28800)
        config_dir.chmod(0o500)

    config_dir.chmod(0o500)
    try:
        result = session.ensure_host_session_fresh(path, renewer=renewer)
    finally:
        config_dir.chmod(0o700)
    assert result.status == "renewed" and len(seen) == 1
    assert session.host_renewal_lock_path(path).exists()
    assert not list(config_dir.glob("*.lock"))


def test_lock_path_is_stable_per_credentials_path(tmp_path: Path) -> None:
    first = session.host_renewal_lock_path(tmp_path / "a" / ".credentials.json")
    assert first == session.host_renewal_lock_path(tmp_path / "a" / ".credentials.json")
    assert first != session.host_renewal_lock_path(tmp_path / "b" / ".credentials.json")
    assert first.parent.stat().st_mode & 0o777 == 0o700


def test_lock_path_does_not_vary_with_process_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credentials = tmp_path / "a" / ".credentials.json"
    baseline = session.host_renewal_lock_path(credentials)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "other-runtime"))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "other-tmp"))
    assert session.host_renewal_lock_path(credentials) == baseline


@pytest.mark.parametrize("configured", [None, "set"])
def test_default_renewer_passes_operator_environment_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, configured: str | None
) -> None:
    import subprocess

    config_dir = tmp_path / "cfg"
    if configured:
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    monkeypatch.setenv("ARTALIZED_MARKER", "kept")
    seen: dict[str, object] = {}

    def fake_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen.update(kwargs)
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(session.subprocess, "run", fake_run)
    session.renew_host_session(tmp_path / "other" / ".credentials.json")
    captured = seen["env"]
    assert captured == dict(os.environ)  # type: ignore[comparison-overlap]
    assert ("CLAUDE_CONFIG_DIR" in captured) is bool(configured)  # type: ignore[operator]


# --- findings bug-011..bug-015 ----------------------------------------------------------------


def test_renewer_without_own_window_never_reports_unrenewed(tmp_path: Path) -> None:
    # bug-011: the CLI buffer is a property of the CLI renewer, not of the verdict function.
    path = _write_login(tmp_path / ".credentials.json", 1080)
    with pytest.raises(session.HostSessionNotRenewableError):
        session.ensure_host_session_fresh(path, renewer=_CountingRenewer(new_lifetime=None))


def test_default_cli_renewer_declares_its_refresh_buffer() -> None:
    assert session.renew_host_session.refresh_buffer_seconds == session.CLI_REFRESH_BUFFER_SECONDS


def test_unrenewed_verdict_carries_its_own_explanation(tmp_path: Path) -> None:
    # bug-012: callers render the verdict's text instead of restating the CLI policy.
    path = _write_login(tmp_path / ".credentials.json", 1080)
    renewer = _CountingRenewer(new_lifetime=None, refresh_buffer_seconds=300)
    result = session.ensure_host_session_fresh(path, renewer=renewer.declared())
    assert "5 minutes" in result.explanation


def test_not_renewable_error_reports_its_cause(tmp_path: Path) -> None:
    # bug-014: only an unchanged expiry is described as "expired or within N minutes".
    path = _write_login(tmp_path / ".credentials.json", 1080)

    def failing(_: Path) -> None:
        raise session.HostSessionNotRenewableError("exited 1")

    with pytest.raises(session.HostSessionNotRenewableError) as failed:
        session.ensure_host_session_fresh(path, renewer=failing)
    assert "within" not in str(failed.value)
    assert failed.value.expiry_unchanged is False

    near = _write_login(tmp_path / "near.json", 200)
    with pytest.raises(session.HostSessionNotRenewableError) as unchanged:
        session.ensure_host_session_fresh(
            near, renewer=_CountingRenewer(new_lifetime=None, refresh_buffer_seconds=300).declared()
        )
    assert unchanged.value.expiry_unchanged is True


def test_host_session_module_imports_without_fcntl() -> None:
    # bug-015: importing the module (as the CLI doctor does) must not need POSIX-only fcntl.
    code = (
        "import sys; sys.modules['fcntl'] = None; "
        "import artalized_pipeline.host_claude_session as m; "
        "assert m.CLI_REFRESH_BUFFER_SECONDS == 300"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


# --- findings bug-016..bug-022 ----------------------------------------------------------------


def test_wrapping_a_renewer_keeps_its_declared_window(tmp_path: Path) -> None:
    # bug-016: the window is a typed field of the renewer, not an attribute a wrapper can lose.
    path = _write_login(tmp_path / ".credentials.json", 1080)
    inner = _CountingRenewer(new_lifetime=None)
    wrapped = session.HostSessionRenewer(lambda target: inner(target), 300)
    assert session.ensure_host_session_fresh(path, renewer=wrapped).status == "unrenewed"
    assert session.renew_host_session.refresh_buffer_seconds == session.CLI_REFRESH_BUFFER_SECONDS


def test_band_above_cli_buffer_takes_no_lock_and_runs_no_renewer(tmp_path: Path) -> None:
    # bug-020: a renewer that cannot advance the expiry is not run, and no lock is waited for.
    path = _write_login(tmp_path / ".credentials.json", 1080)
    renewer = _CountingRenewer(new_lifetime=None, refresh_buffer_seconds=300)
    with session.exclusive_file_lock(session.host_renewal_lock_path(path)):
        result = session.ensure_host_session_fresh(path, renewer=renewer.declared())
    assert result.status == "unrenewed" and renewer.calls == 0


def test_lock_path_is_pure_and_lock_dir_is_provisioned_separately(tmp_path: Path) -> None:
    # bug-017: computing the path touches nothing; the directory is created by ensure_private_lock_dir.
    lock_dir = tmp_path / "locks"
    first = session.renewal_lock_path(tmp_path / "a" / ".credentials.json", lock_dir)
    assert first.parent == lock_dir and not lock_dir.exists()
    assert first != session.renewal_lock_path(tmp_path / "b" / ".credentials.json", lock_dir)
    assert session.ensure_private_lock_dir().stat().st_mode & 0o777 == 0o700


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_lock_dir_wider_than_owner_only_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # bug-022: mkdir(exist_ok=True) never tightens an existing directory, so its mode is checked.
    monkeypatch.setattr(session, "RENEWAL_LOCK_PARENT", tmp_path)
    lock_dir = session.ensure_private_lock_dir()
    lock_dir.chmod(0o755)
    with pytest.raises(PermissionError, match="accessible to group or others"):
        session.ensure_private_lock_dir()


def test_missing_posix_support_is_a_lock_unavailable_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # bug-021: no os.getuid (Windows) must not escape as an AttributeError.
    path = _write_login(tmp_path / ".credentials.json", 60)
    monkeypatch.delattr(session.os, "getuid")
    renewer = _CountingRenewer()
    with pytest.raises(session.HostSessionLockUnavailableError):
        session.ensure_host_session_fresh(path, renewer=renewer)
    assert renewer.calls == 0


def test_missing_fcntl_is_a_lock_unavailable_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_login(tmp_path / ".credentials.json", 60)
    monkeypatch.setitem(sys.modules, "fcntl", None)
    with pytest.raises(session.HostSessionLockUnavailableError):
        session.ensure_host_session_fresh(path, renewer=_CountingRenewer())


def test_failed_replace_leaves_no_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # bug-022
    source = _write_login(tmp_path / "host.json", 7200)
    destination_dir = tmp_path / "scoped"
    destination_dir.mkdir()

    def failing_replace(*_: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(session.os, "replace", failing_replace)
    with pytest.raises(OSError):
        session.write_session_copy_without_refresh_token(source, destination_dir / "out.json")
    assert list(destination_dir.iterdir()) == []


def test_verdict_descriptions_are_shared_text() -> None:
    # bug-019
    error = session.HostSessionNotRenewableError("exited 1")
    assert "exited 1" in session.describe_not_renewable(error)
    assert session.HOST_LOGIN_REMEDY in session.describe_not_renewable(error)
    assert "renewal lock" in session.describe_lock_unavailable(OSError("read-only"))

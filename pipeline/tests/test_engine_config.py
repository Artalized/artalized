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

import json
from pathlib import Path

import pytest

from artalized_pipeline.engine_config import (
    AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR,
    ARITY_ENV_VAR,
    DEFAULT_CACHE_TTL_ENV_VAR,
    SANDBOX_CPU_SECONDS_ENV_VAR,
    SANDBOX_MEMORY_MB_ENV_VAR,
    SANDBOX_MODE_ENV_VAR,
    SANDBOX_OAUTH_SESSION_CONFIG_KEY,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
    SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR,
    SERVER_LOCAL_CONFIG_FILENAME,
    EngineConfig,
    ServerLocalConfigError,
    load_engine_config,
    load_sandbox_settings,
)
from artalized_pipeline.models import CacheTtl
from artalized_pipeline.sandbox import SandboxLimits


@pytest.fixture(autouse=True)
def _clean_retry_budget_env(monkeypatch):
    """Isolate the arity-only tests below from the new retry-budget env var."""
    monkeypatch.delenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, raising=False)


def test_default_arity(monkeypatch):
    monkeypatch.delenv(ARITY_ENV_VAR, raising=False)
    cfg = load_engine_config()
    assert cfg.max_fan_out_arity == 1000


def test_env_override(monkeypatch):
    monkeypatch.setenv(ARITY_ENV_VAR, "42")
    cfg = load_engine_config()
    assert cfg.max_fan_out_arity == 42


def test_non_integer_raises(monkeypatch):
    monkeypatch.setenv(ARITY_ENV_VAR, "not-a-number")
    with pytest.raises(ValueError, match=ARITY_ENV_VAR):
        load_engine_config()


def test_non_positive_raises(monkeypatch):
    monkeypatch.setenv(ARITY_ENV_VAR, "0")
    with pytest.raises(ValueError, match="must be >= 1"):
        load_engine_config()


def test_negative_raises(monkeypatch):
    monkeypatch.setenv(ARITY_ENV_VAR, "-5")
    with pytest.raises(ValueError, match="must be >= 1"):
        load_engine_config()


def test_engine_config_is_frozen():
    cfg = EngineConfig()
    with pytest.raises(Exception):
        cfg.max_fan_out_arity = 50  # type: ignore[misc]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-033 AC-008: agent output retry budget
# ---------------------------------------------------------------------------


def test_default_retry_budget(monkeypatch):
    monkeypatch.delenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, raising=False)
    cfg = load_engine_config()
    assert cfg.agent_output_retry_budget == 2


def test_retry_budget_env_override(monkeypatch):
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "5")
    cfg = load_engine_config()
    assert cfg.agent_output_retry_budget == 5


def test_retry_budget_zero_is_valid(monkeypatch):
    """0 disables retries -- an agent gets exactly one attempt, like any other node type."""
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "0")
    cfg = load_engine_config()
    assert cfg.agent_output_retry_budget == 0


def test_retry_budget_non_integer_raises(monkeypatch):
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "not-a-number")
    with pytest.raises(ValueError, match=AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR):
        load_engine_config()


def test_retry_budget_negative_raises(monkeypatch):
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "-1")
    with pytest.raises(ValueError, match="must be >= 0"):
        load_engine_config()


def test_retry_budget_at_upper_bound_is_valid(monkeypatch):
    """arch-005: 10 is the documented ceiling and must still be accepted."""
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "10")
    cfg = load_engine_config()
    assert cfg.agent_output_retry_budget == 10


def test_retry_budget_above_upper_bound_raises(monkeypatch):
    """arch-005: AC-008 frames the budget as bounded; enforce a real ceiling."""
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "11")
    with pytest.raises(ValueError, match="must be <= 10"):
        load_engine_config()


def test_retry_budget_far_above_upper_bound_raises(monkeypatch):
    monkeypatch.setenv(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR, "1000")
    with pytest.raises(ValueError, match=AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR):
        load_engine_config()


# ---------------------------------------------------------------------------
# Engine-wide default prompt-cache TTL (REQ-EXTENSION-049)
# ---------------------------------------------------------------------------


def test_default_cache_ttl_is_the_analysis_selected_five_minutes_by_default(monkeypatch):
    monkeypatch.delenv(DEFAULT_CACHE_TTL_ENV_VAR, raising=False)
    assert load_engine_config().default_cache_ttl == CacheTtl.FIVE_MINUTES


@pytest.mark.parametrize(
    "raw, expected", [("5m", CacheTtl.FIVE_MINUTES), ("1h", CacheTtl.ONE_HOUR)]
)
def test_default_cache_ttl_env_valid(monkeypatch, raw, expected):
    monkeypatch.setenv(DEFAULT_CACHE_TTL_ENV_VAR, raw)
    assert load_engine_config().default_cache_ttl == expected


@pytest.mark.parametrize("raw", ["none", "NONE", ""])
def test_default_cache_ttl_env_explicit_disable(monkeypatch, raw):
    monkeypatch.setenv(DEFAULT_CACHE_TTL_ENV_VAR, raw)
    assert load_engine_config().default_cache_ttl is None


@pytest.mark.parametrize("raw", ["10m", "300", "fresh"])
def test_default_cache_ttl_env_invalid_raises(monkeypatch, raw):
    monkeypatch.setenv(DEFAULT_CACHE_TTL_ENV_VAR, raw)
    with pytest.raises(ValueError, match=DEFAULT_CACHE_TTL_ENV_VAR):
        load_engine_config()


# ---------------------------------------------------------------------------
# Extension sandbox settings
# ---------------------------------------------------------------------------


_LIMIT_ENV_VARS = (
    SANDBOX_CPU_SECONDS_ENV_VAR,
    SANDBOX_MEMORY_MB_ENV_VAR,
    SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR,
)


@pytest.fixture(autouse=True)
def _clean_sandbox_env(monkeypatch):
    """Isolate every test from operator sandbox overrides in the ambient env."""
    for env_var in (
        SANDBOX_MODE_ENV_VAR,
        SANDBOX_CPU_SECONDS_ENV_VAR,
        SANDBOX_MEMORY_MB_ENV_VAR,
        SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR,
        SANDBOX_OAUTH_SESSION_ENV_VAR,
    ):
        monkeypatch.delenv(env_var, raising=False)


def test_sandbox_is_enforced_by_default():
    """Confinement is the default posture; opting out must be deliberate."""
    settings = load_sandbox_settings()
    assert settings.mode == "enforced"
    assert settings.enforced is True


def test_sandbox_can_be_disabled_by_an_operator(monkeypatch):
    monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "disabled")
    assert load_sandbox_settings().enforced is False


def test_sandbox_mode_is_case_insensitive(monkeypatch):
    monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "Disabled")
    assert load_sandbox_settings().mode == "disabled"


def test_unrecognised_sandbox_mode_raises(monkeypatch):
    """A typo must never be read as a silent request to stop confining."""
    monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "enabled")
    with pytest.raises(ValueError, match=SANDBOX_MODE_ENV_VAR):
        load_sandbox_settings()


def test_a_step_has_no_limit_by_default():
    assert load_sandbox_settings().limits == SandboxLimits(
        cpu_seconds=None, memory_bytes=None, wall_clock_seconds=None
    )


def test_zero_means_no_limit(monkeypatch):
    for env_var in _LIMIT_ENV_VARS:
        monkeypatch.setenv(env_var, "0")

    assert load_sandbox_settings().limits == SandboxLimits()


def test_sandbox_limit_overrides(monkeypatch):
    monkeypatch.setenv(SANDBOX_CPU_SECONDS_ENV_VAR, "30")
    monkeypatch.setenv(SANDBOX_MEMORY_MB_ENV_VAR, "256")
    monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "60")

    limits = load_sandbox_settings().limits

    assert limits.cpu_seconds == 30
    assert limits.memory_bytes == 256 * 1024 * 1024
    assert limits.wall_clock_seconds == 60


@pytest.mark.parametrize("env_var", _LIMIT_ENV_VARS)
@pytest.mark.parametrize("value", ["not-a-number", "", "1.5", "-1", "unlimited"])
def test_a_value_that_is_no_limit_is_refused(monkeypatch, env_var, value):
    """An empty value too: a failed shell expansion must not remove a limit silently."""
    monkeypatch.setenv(env_var, value)
    with pytest.raises(ValueError, match=f"{env_var} must be .* 0 means no limit"):
        load_sandbox_settings()


def test_engine_config_carries_sandbox_settings(monkeypatch):
    monkeypatch.delenv(ARITY_ENV_VAR, raising=False)
    monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "120")

    cfg = load_engine_config()

    assert cfg.sandbox.enforced is True
    assert cfg.sandbox.limits.wall_clock_seconds == 120


def test_empty_sandbox_mode_falls_back_to_the_enforced_default(monkeypatch):
    """An unset shell expansion must fail safe, not break the engine."""
    monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "")
    assert load_sandbox_settings().enforced is True


# ---------------------------------------------------------------------------
# OAuth-session credential grant setting (REQ-SECURITY-003)
# ---------------------------------------------------------------------------


def test_oauth_session_switch_is_on_by_default():
    """The setting is only an off switch: the opt-in is the pack's own capability
    grant, so one approval is enough for a pack to use the host login."""
    assert load_sandbox_settings().grant_oauth_session is True


def test_oauth_session_grant_can_be_enabled_by_an_operator(monkeypatch):
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
    assert load_sandbox_settings().grant_oauth_session is True


def test_oauth_session_grant_value_is_case_insensitive(monkeypatch):
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "Granted")
    assert load_sandbox_settings().grant_oauth_session is True


def test_oauth_session_grant_explicit_denied_is_denied(monkeypatch):
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")
    assert load_sandbox_settings().grant_oauth_session is False


def test_unrecognised_oauth_session_value_raises(monkeypatch):
    """A typo must never be silently read as either grant or deny."""
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "enabled")
    with pytest.raises(ValueError, match=SANDBOX_OAUTH_SESSION_ENV_VAR):
        load_sandbox_settings()


def test_empty_oauth_session_value_reads_as_unset(monkeypatch, tmp_path):
    """An unset shell expansion must not override a persisted ``denied``."""
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "")
    assert load_sandbox_settings().grant_oauth_session is True
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "denied"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is False


# ---------------------------------------------------------------------------
# Per-workspace file-based OAuth-session kill switch override (REQ-SECURITY-006)
# ---------------------------------------------------------------------------


def _write_server_local_config(workspace_root, value) -> None:
    """Write ``.artalized/server.local.json`` under ``workspace_root``.

    ``value`` is written verbatim as the JSON document body (not just the
    ``sandbox_oauth_session`` value), so a caller can also exercise malformed
    shapes (a non-object document, or a non-string key value) by passing
    something other than a plain dict.
    """
    config_dir = workspace_root / ".artalized"
    config_dir.mkdir(parents=True, exist_ok=True)
    config_path = config_dir / SERVER_LOCAL_CONFIG_FILENAME
    config_path.write_text(json.dumps(value), encoding="utf-8")


def test_file_grants_oauth_session_when_env_unset(tmp_path):
    """AC-001: a workspace can persist ``granted`` in a per-host file, and an
    engine invocation with the env var unset resolves it exactly as
    ``ARTALIZED_SANDBOX_OAUTH_SESSION=granted`` would."""
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "granted"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is True


def test_file_denied_value_is_denied(tmp_path):
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "denied"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is False


def test_file_value_is_case_insensitive(tmp_path):
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "Granted"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is True


def test_missing_file_falls_back_to_the_default(tmp_path):
    """No ``server.local.json`` at all is treated the same as an absent key."""
    assert load_sandbox_settings(tmp_path).grant_oauth_session is True


def test_absent_key_falls_back_to_the_default(tmp_path):
    _write_server_local_config(tmp_path, {"unrelated_key": "value"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is True


def test_no_workspace_root_skips_file_lookup_entirely():
    """``workspace_root=None`` (the default) must not attempt any file lookup,
    preserving this function's pre-REQ-SECURITY-006 env-var-only behavior for
    every caller that has no workspace context in scope."""
    assert load_sandbox_settings().grant_oauth_session is True
    assert load_sandbox_settings(None).grant_oauth_session is True


def test_env_denied_overrides_file_granted(monkeypatch, tmp_path):
    """AC-002: the environment variable takes precedence over the file, in
    either direction."""
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "granted"})
    assert load_sandbox_settings(tmp_path).grant_oauth_session is False


def test_env_granted_overrides_invalid_file(monkeypatch, tmp_path):
    """AC-002: when the env var is set, the file is not even opened for
    validity -- a malformed ``server.local.json`` must never block an
    operator who has explicitly set the environment variable for this
    process."""
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
    config_dir = tmp_path / ".artalized"
    config_dir.mkdir(parents=True)
    (config_dir / SERVER_LOCAL_CONFIG_FILENAME).write_text("{not valid json", encoding="utf-8")
    assert load_sandbox_settings(tmp_path).grant_oauth_session is True


def test_invalid_json_file_raises(tmp_path):
    """AC-004: an invalid file must fail fast with a clear error rather than
    silently falling back to denied or granted."""
    config_dir = tmp_path / ".artalized"
    config_dir.mkdir(parents=True)
    (config_dir / SERVER_LOCAL_CONFIG_FILENAME).write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ServerLocalConfigError, match="not valid JSON"):
        load_sandbox_settings(tmp_path)


def test_non_object_json_file_raises(tmp_path):
    """AC-004: a JSON document that is not an object (e.g. a bare array) is
    just as invalid as malformed JSON -- it must fail fast, not be silently
    treated as having no ``sandbox_oauth_session`` key."""
    _write_server_local_config(tmp_path, ["granted"])
    with pytest.raises(ServerLocalConfigError, match="JSON object"):
        load_sandbox_settings(tmp_path)


def test_non_string_config_value_raises(tmp_path):
    """AC-004: a non-string value (e.g. a JSON boolean) for the key is
    rejected rather than coerced."""
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: True})
    with pytest.raises(ServerLocalConfigError, match=SANDBOX_OAUTH_SESSION_CONFIG_KEY):
        load_sandbox_settings(tmp_path)


def test_unrecognised_file_value_raises(tmp_path):
    """AC-004: a value outside ``{"granted", "denied"}`` must surface a clear
    error rather than silently falling back to either extreme."""
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "sometimes"})
    with pytest.raises(ServerLocalConfigError, match=SANDBOX_OAUTH_SESSION_CONFIG_KEY):
        load_sandbox_settings(tmp_path)


def test_engine_config_reads_the_file_when_workspace_root_is_passed(tmp_path):
    """``load_engine_config`` forwards ``workspace_root`` through to
    :func:`load_sandbox_settings` so the file override applies at the
    ``EngineConfig`` level too, not only when calling the sandbox loader
    directly."""
    _write_server_local_config(tmp_path, {SANDBOX_OAUTH_SESSION_CONFIG_KEY: "granted"})
    cfg = load_engine_config(tmp_path)
    assert cfg.sandbox.grant_oauth_session is True


def test_gitignore_excludes_server_local_config():
    """AC-003: the file is excluded from version control by default. The
    ``.gitignore`` entry already existed prior to this requirement; this test
    guards against it being accidentally removed."""
    repo_root = Path(__file__).resolve().parents[2]
    gitignore_text = (repo_root / ".gitignore").read_text(encoding="utf-8")
    assert f".artalized/{SERVER_LOCAL_CONFIG_FILENAME}" in gitignore_text

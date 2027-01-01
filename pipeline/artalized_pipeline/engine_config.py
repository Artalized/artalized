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
import os
from dataclasses import dataclass, field
from pathlib import Path

from .models import CacheTtl
from .sandbox import SandboxLimits

_DEFAULT_MAX_FAN_OUT_ARITY = 1000
_DEFAULT_MAX_FAN_OUT_PARALLEL = 4
_DEFAULT_AGENT_OUTPUT_RETRY_BUDGET = 2

# arch-005: AC-008 frames the retry budget as "bounded"; without a ceiling a
# misconfigured large value chains that many LLM invocations, each appending
# to additional_context without trimming (unbounded context growth).
MAX_AGENT_OUTPUT_RETRY_BUDGET = 10

ARITY_ENV_VAR = "ARTALIZED_MAX_FAN_OUT_ARITY"
MAX_FAN_OUT_PARALLEL_ENV_VAR = "ARTALIZED_MAX_FAN_OUT_PARALLEL"
AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR = "ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET"
DEFAULT_CACHE_TTL_ENV_VAR = "ARTALIZED_DEFAULT_CACHE_TTL"

# REQ-EXTENSION-049: built-in engine-wide prompt-cache TTL fallback, the third
# tier beneath a node's and a pipeline's own ``cache_ttl:`` declaration.
# ``5m`` is the value selected by a measured concentration analysis
# (REQ-EXTENSION-049 AC-003): the observed cache-hit rate sits below the 1h break-even, so a blanket
# 1h costs more; long-gap nodes opt in to ``1h`` per node. The env var
# ``ARTALIZED_DEFAULT_CACHE_TTL=none`` restores "inject nothing".
_DEFAULT_CACHE_TTL: CacheTtl | None = CacheTtl.FIVE_MINUTES
_CACHE_TTL_DISABLED_VALUES = ("", "none")

SANDBOX_MODE_ENV_VAR = "ARTALIZED_SANDBOX"
SANDBOX_CPU_SECONDS_ENV_VAR = "ARTALIZED_SANDBOX_CPU_SECONDS"
SANDBOX_MEMORY_MB_ENV_VAR = "ARTALIZED_SANDBOX_MEMORY_MB"
SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR = "ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS"

SANDBOX_MODE_ENFORCED = "enforced"
SANDBOX_MODE_DISABLED = "disabled"
#: The legal ``ARTALIZED_SANDBOX`` values. Public because the server mirrors
#: this contract without importing the engine at runtime (it declares
#: artalized-pipeline as a dev dependency only), and its parity test reads
#: this name to assert the two stay in step.
SANDBOX_MODES = (SANDBOX_MODE_ENFORCED, SANDBOX_MODE_DISABLED)

#: Retained alias for in-package callers predating the public name.
_SANDBOX_MODES = SANDBOX_MODES

# REQ-SECURITY-003: server-wide off switch for the workspace-scoped Claude Code
# OAuth-session credential grant. It is on unless an operator turns it off, and
# on its own it grants nothing: the deliberate opt-in is the pack's own
# ``oauth_session`` capability grant (REQ-SECURITY-004), which is denied by default.
SANDBOX_OAUTH_SESSION_ENV_VAR = "ARTALIZED_SANDBOX_OAUTH_SESSION"
SANDBOX_OAUTH_SESSION_GRANTED = "granted"
SANDBOX_OAUTH_SESSION_DENIED = "denied"
_SANDBOX_OAUTH_SESSION_VALUES = (
    SANDBOX_OAUTH_SESSION_GRANTED,
    SANDBOX_OAUTH_SESSION_DENIED,
)

# An exercise run owns a scratch state database the operator cannot grant into, so the
# operator opts a local exercise into the generated_executables grant through this.
EXERCISE_GENERATED_EXECUTABLES_ENV_VAR = "ARTALIZED_EXERCISE_GENERATED_EXECUTABLES"
EXERCISE_GENERATED_EXECUTABLES_GRANTED = "granted"

# REQ-SECURITY-006: per-workspace, per-host persistence of the OAuth-session
# kill switch. Unlike llm_model_mapping.json (shared, committed project
# configuration), this file is host-local and gitignored by default -- it
# lets an operator persist a personal "denied" choice across every future
# engine launch against the same workspace without exporting the env var in a
# shell profile outside the project, and without committing the choice to the
# team-visible project configuration.
SERVER_LOCAL_CONFIG_FILENAME = "server.local.json"
SANDBOX_OAUTH_SESSION_CONFIG_KEY = "sandbox_oauth_session"

_BYTES_PER_MB = 1024 * 1024

# Ceilings on one third-party pack fetch (REQ-PLATFORM-025). A git origin is
# fetched through the sandbox and also gets the CPU, memory and wall-clock
# limits configured for it; an artifact origin is streamed by the engine process itself and
# therefore needs its own, which these are. They are operator-level settings
# alongside the sandbox ones rather than per-pack values: a pack must not be
# able to widen the ceiling it is fetched under.
PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR = "ARTALIZED_PACK_FETCH_MAX_ARTIFACT_MB"
PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR = "ARTALIZED_PACK_FETCH_MAX_EXTRACTED_MB"
PACK_FETCH_MAX_ENTRIES_ENV_VAR = "ARTALIZED_PACK_FETCH_MAX_ENTRIES"
PACK_FETCH_DEADLINE_SECONDS_ENV_VAR = "ARTALIZED_PACK_FETCH_DEADLINE_SECONDS"

_DEFAULT_PACK_FETCH_MAX_ARTIFACT_MB = 256
_DEFAULT_PACK_FETCH_MAX_EXTRACTED_MB = 512
_DEFAULT_PACK_FETCH_MAX_ENTRIES = 10_000
_DEFAULT_PACK_FETCH_DEADLINE_SECONDS = 300


class ServerLocalConfigError(ValueError):
    """Raised when ``.artalized/server.local.json`` cannot be resolved.

    Covers both a malformed file (invalid JSON, wrong value type) and a
    ``sandbox_oauth_session`` value outside ``{"granted", "denied"}``
    (REQ-SECURITY-006 AC-004). A subclass of :class:`ValueError` so it is
    caught by the same ``except ValueError`` handling every other
    misconfiguration in this module already raises.
    """


@dataclass(frozen=True)
class SandboxSettings:
    """Platform-wide confinement settings for host-executed extension code.

    These are operator-level settings, not per-pack ones: the engine applies
    them identically to every extension it dispatches, so no pack can select
    its own confinement. Capability grants (network, injected secrets) are
    decided per execution by the runner and are deliberately absent here.

    Attributes:
        mode: ``"enforced"`` (default) confines every extension and refuses to
            run any when the sandbox mechanism is unusable. ``"disabled"`` is
            an operator escape hatch for hosts that cannot provide unprivileged
            user namespaces; it runs extensions directly on the host with the
            engine's environment and is unsafe for any workspace running
            untrusted packs. It drops the filesystem, network, and environment
            isolation only -- the limits in ``limits`` need no namespace
            support and are applied in both modes.
        limits: The CPU, memory, and wall-clock limits applied to each
            execution; none unless the operator configured them.
        grant_oauth_session: Whether an `agent` node running the `claude` CLI
            may receive a scoped, per-execution copy of the host's Claude
            Code OAuth session (REQ-SECURITY-003). ``True`` by default, and
            never sufficient: the executing pack must also hold the
            ``oauth_session`` capability grant (REQ-SECURITY-004). ``False``
            withholds the session from every pack, whatever it was granted.
    """

    mode: str = SANDBOX_MODE_ENFORCED
    limits: SandboxLimits = field(default_factory=SandboxLimits)
    grant_oauth_session: bool = True

    @property
    def enforced(self) -> bool:
        """Whether extension code must be confined before it runs."""
        return self.mode == SANDBOX_MODE_ENFORCED


@dataclass(frozen=True)
class PackFetchLimits:
    """Ceilings applied to fetching one third-party pack from its origin.

    Attributes:
        max_artifact_bytes: Most bytes an artifact origin may deliver. Counted
            as the body streams, so an origin with no declared length still
            fails once it passes the cap rather than after it has filled the
            disk.
        max_extracted_bytes: Most bytes one fetch may materialize on disk. For
            an artifact origin that is the downloaded archive plus the total its
            members declare — the archive stays on disk while extraction reads
            it, so both are staged at once — checked before extraction so a
            compression bomb is refused rather than written out; for a git origin
            it is the size of the staged clone, sampled while the clone runs. One
            knob bounds both kinds, so an operator cannot tighten one transport
            and leave the other open.
        max_entries: Most members the archive may contain.
        deadline_seconds: Wall-clock budget for one pack fetch, whichever kind
            of origin it has: for an artifact, download and extraction
            together; for a git origin, the clone and the checkout together.
            Distinct from the per-read socket timeout: an origin that drips one
            chunk inside every socket window would otherwise keep the fetch
            alive indefinitely.
    """

    max_artifact_bytes: int = _DEFAULT_PACK_FETCH_MAX_ARTIFACT_MB * _BYTES_PER_MB
    max_extracted_bytes: int = _DEFAULT_PACK_FETCH_MAX_EXTRACTED_MB * _BYTES_PER_MB
    max_entries: int = _DEFAULT_PACK_FETCH_MAX_ENTRIES
    deadline_seconds: int = _DEFAULT_PACK_FETCH_DEADLINE_SECONDS


@dataclass(frozen=True)
class EngineConfig:
    """Platform-wide pipeline engine configuration (REQ-PIPELINE-012).

    Single source of truth for engine-internal limits applied uniformly across
    all pipelines. Currently exposes the maximum fan-out arity cap, the default
    cap on concurrently running parallel fan-out branches, the agent
    schema-invalid-output retry budget (REQ-PIPELINE-033 AC-008), and the
    extension sandbox settings; future settings follow the same
    env-var-overridable pattern.
    """

    max_fan_out_arity: int = _DEFAULT_MAX_FAN_OUT_ARITY
    max_fan_out_parallel: int = _DEFAULT_MAX_FAN_OUT_PARALLEL
    agent_output_retry_budget: int = _DEFAULT_AGENT_OUTPUT_RETRY_BUDGET
    sandbox: SandboxSettings = field(default_factory=SandboxSettings)
    pack_fetch: PackFetchLimits = field(default_factory=PackFetchLimits)
    default_cache_ttl: CacheTtl | None = None


def load_engine_config(workspace_root: Path | None = None) -> EngineConfig:
    """Resolve engine configuration from environment variables.

    Resolution order for ``max_fan_out_arity``:
    1. ``ARTALIZED_MAX_FAN_OUT_ARITY`` environment variable (positive integer)
    2. Built-in default (``1000``)

    Resolution order for ``max_fan_out_parallel``, the number of branches a
    parallel fan-out runs at once when the node declares no ``max_parallel``:
    1. ``ARTALIZED_MAX_FAN_OUT_PARALLEL`` environment variable (positive integer)
    2. Built-in default (``4``)

    Resolution order for ``agent_output_retry_budget`` (REQ-PIPELINE-033 AC-008):
    1. ``ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET`` environment variable (an integer
       in ``[0, 10]``; ``0`` disables retries -- an agent's first
       schema-invalid output fails the node immediately, matching every other
       node type's behavior)
    2. Built-in default (``2``)

    Resolution order for ``default_cache_ttl`` (REQ-EXTENSION-049), the
    engine-wide third tier of the prompt-cache TTL chain (node ``cache_ttl``
    > pipeline ``cache_ttl`` > this default):
    1. ``ARTALIZED_DEFAULT_CACHE_TTL`` environment variable (``5m`` or
       ``1h``; ``none`` or empty explicitly disables the engine default)
    2. Built-in default (``_DEFAULT_CACHE_TTL``)

    A non-integer or out-of-range override raises :class:`ValueError` so
    misconfiguration surfaces immediately instead of silently downgrading to
    the default. The upper bound on the retry budget keeps the "bounded"
    guarantee in AC-008 real: each retry appends to the agent's
    ``additional_context`` without trimming, so an unbounded budget would
    chain an unbounded number of LLM invocations with an ever-growing
    injected-context string.

    Args:
        workspace_root: Root of the target workspace, forwarded to
            :func:`load_sandbox_settings` so the ``grant_oauth_session``
            setting can also consult the workspace's ``server.local.json``
            (REQ-SECURITY-006). ``None`` when no workspace context is
            available yet -- the sandbox setting then resolves from the
            environment variable and built-in default only.
    """
    raw_arity = os.environ.get(ARITY_ENV_VAR)
    if raw_arity is None:
        arity = _DEFAULT_MAX_FAN_OUT_ARITY
    else:
        try:
            arity = int(raw_arity)
        except ValueError as exc:
            raise ValueError(
                f"{ARITY_ENV_VAR} must be a positive integer; got {raw_arity!r}"
            ) from exc
        if arity < 1:
            raise ValueError(f"{ARITY_ENV_VAR} must be >= 1; got {arity}")

    raw_parallel = os.environ.get(MAX_FAN_OUT_PARALLEL_ENV_VAR)
    if raw_parallel is None:
        parallel = _DEFAULT_MAX_FAN_OUT_PARALLEL
    else:
        try:
            parallel = int(raw_parallel)
        except ValueError as exc:
            raise ValueError(
                f"{MAX_FAN_OUT_PARALLEL_ENV_VAR} must be a positive integer; got {raw_parallel!r}"
            ) from exc
        if parallel < 1:
            raise ValueError(f"{MAX_FAN_OUT_PARALLEL_ENV_VAR} must be >= 1; got {parallel}")

    raw_retry_budget = os.environ.get(AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR)
    if raw_retry_budget is None:
        retry_budget = _DEFAULT_AGENT_OUTPUT_RETRY_BUDGET
    else:
        try:
            retry_budget = int(raw_retry_budget)
        except ValueError as exc:
            raise ValueError(
                f"{AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR} must be a non-negative "
                f"integer; got {raw_retry_budget!r}"
            ) from exc
        if retry_budget < 0:
            raise ValueError(
                f"{AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR} must be >= 0; got {retry_budget}"
            )
        if retry_budget > MAX_AGENT_OUTPUT_RETRY_BUDGET:
            raise ValueError(
                f"{AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR} must be <= "
                f"{MAX_AGENT_OUTPUT_RETRY_BUDGET}; got {retry_budget}"
            )

    return EngineConfig(
        max_fan_out_arity=arity,
        max_fan_out_parallel=parallel,
        agent_output_retry_budget=retry_budget,
        sandbox=load_sandbox_settings(workspace_root),
        pack_fetch=load_pack_fetch_limits(),
        default_cache_ttl=_load_default_cache_ttl(),
    )


def _load_default_cache_ttl() -> CacheTtl | None:
    """Resolve the engine-wide default prompt-cache TTL (Fail Fast on typos)."""
    raw = os.environ.get(DEFAULT_CACHE_TTL_ENV_VAR)
    if raw is None:
        return _DEFAULT_CACHE_TTL
    normalized = raw.strip().lower()
    if normalized in _CACHE_TTL_DISABLED_VALUES:
        return None
    try:
        return CacheTtl(normalized)
    except ValueError as exc:
        raise ValueError(
            f"{DEFAULT_CACHE_TTL_ENV_VAR} must be '5m', '1h' or 'none'; got {raw!r}"
        ) from exc


def _load_positive_int(env_var: str, default: int) -> int:
    """Read a positive integer override from ``env_var``.

    A non-integer or non-positive value raises :class:`ValueError` so a
    mistyped resource ceiling surfaces at startup rather than silently
    reverting to a default the operator did not choose.
    """
    raw = os.environ.get(env_var)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{env_var} must be a positive integer; got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{env_var} must be >= 1; got {value}")
    return value


def _load_sandbox_limit(env_var: str) -> int | None:
    """Read a limit of a step from ``env_var``; None, when it is unset or ``0``, is no limit.

    Anything else that is no positive integer raises, an empty value included: a mistyped limit or
    a failed shell expansion must not run steps without the limit the operator meant to set.
    """
    raw = os.environ.get(env_var)
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        value = -1
    if value < 0:
        raise ValueError(
            f"{env_var} must be a non-negative integer, where 0 means no limit; got {raw!r}"
        )
    return value or None


def load_sandbox_settings(workspace_root: Path | None = None) -> SandboxSettings:
    """Resolve extension-sandbox settings from environment variables.

    The mode defaults to ``enforced``: confinement is the platform's default
    posture, and an operator must opt out deliberately rather than inheriting
    an unconfined engine by omission. An unrecognised mode raises rather than
    falling back, so a typo such as ``ARTALIZED_SANDBOX=enabled`` can never be
    read as a silent request to stop confining extensions.

    ``grant_oauth_session`` (REQ-SECURITY-003) defaults to ``granted`` because
    it is only the server-wide off switch. A host OAuth session file existing
    on disk is still no permission to use it: that permission is the pack's own
    ``oauth_session`` capability grant, which every pack lacks until an operator
    records it.

    Resolution order for ``grant_oauth_session`` (REQ-SECURITY-006 extends
    REQ-SECURITY-003):
    1. ``ARTALIZED_SANDBOX_OAUTH_SESSION`` environment variable (``granted``
       or ``denied``) -- when set, this alone decides the outcome and
       ``server.local.json`` is not even consulted for validity.
    2. ``workspace_root/.artalized/server.local.json``'s
       ``sandbox_oauth_session`` key, when ``workspace_root`` is given and
       the environment variable is unset (or empty).
    3. Built-in default (``granted``).

    Args:
        workspace_root: Root of the target workspace. ``None`` (the default)
            skips the ``server.local.json`` lookup entirely, matching this
            function's pre-REQ-SECURITY-006 env-var-only behaviour -- the
            shape every existing caller without workspace context in scope
            still gets.
    """
    # An empty value is treated as unset rather than rejected: it most often
    # comes from an unset shell expansion, and resolving it to the enforced
    # default fails safe. Only a non-empty unrecognised value is an error.
    raw_mode = os.environ.get(SANDBOX_MODE_ENV_VAR, "").strip().lower()
    mode = raw_mode or SANDBOX_MODE_ENFORCED
    if mode not in _SANDBOX_MODES:
        raise ValueError(
            f"{SANDBOX_MODE_ENV_VAR} must be one of {', '.join(_SANDBOX_MODES)}; got {mode!r}"
        )

    memory_mb = _load_sandbox_limit(SANDBOX_MEMORY_MB_ENV_VAR)
    limits = SandboxLimits(
        cpu_seconds=_load_sandbox_limit(SANDBOX_CPU_SECONDS_ENV_VAR),
        memory_bytes=None if memory_mb is None else memory_mb * _BYTES_PER_MB,
        wall_clock_seconds=_load_sandbox_limit(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR),
    )

    # Same empty-is-unset, unrecognised-is-an-error handling as the sandbox
    # mode above, for the same reasons: an empty value most often comes from
    # an unset shell expansion and reads as unset, while a typo such as "deneid"
    # must surface immediately rather than silently leave the switch on.
    raw_oauth_session = os.environ.get(SANDBOX_OAUTH_SESSION_ENV_VAR, "").strip().lower()
    if raw_oauth_session:
        # The environment variable takes precedence over the file outright
        # (REQ-SECURITY-006 AC-002): the file is never even opened here, so an
        # invalid or malformed server.local.json cannot block an operator who
        # has explicitly set the env var for this process.
        oauth_session_value = raw_oauth_session
        if oauth_session_value not in _SANDBOX_OAUTH_SESSION_VALUES:
            raise ValueError(
                f"{SANDBOX_OAUTH_SESSION_ENV_VAR} must be one of "
                f"{', '.join(_SANDBOX_OAUTH_SESSION_VALUES)}; got {oauth_session_value!r}"
            )
    else:
        file_value = (
            _load_server_local_oauth_session(workspace_root) if workspace_root is not None else None
        )
        oauth_session_value = file_value or SANDBOX_OAUTH_SESSION_GRANTED
    grant_oauth_session = oauth_session_value == SANDBOX_OAUTH_SESSION_GRANTED

    return SandboxSettings(mode=mode, limits=limits, grant_oauth_session=grant_oauth_session)


def _load_server_local_oauth_session(workspace_root: Path) -> str | None:
    """Read ``sandbox_oauth_session`` from the workspace's ``server.local.json``.

    Mirrors :func:`model_mapping.load_model_mapping`'s own lightweight
    JSON-loading pattern (own loader, own error subclass, fail-fast on
    malformed content) rather than sharing code with ``server_config.py`` --
    the pipeline package cannot import that module (a one-way dependency
    documented in :mod:`runner`).

    Returns:
        The raw string value of ``sandbox_oauth_session``, or ``None`` when
        the file does not exist or the key is absent. The caller (not this
        function) validates the value against ``{"granted", "denied"}`` --
        the same validation applied to the environment variable -- so both
        sources share one error message shape.

    Raises:
        ServerLocalConfigError: If the file exists but is not valid JSON, is
            not a JSON object, or its ``sandbox_oauth_session`` key is not a
            string. An invalid file must surface as a clear, typed error
            rather than silently falling back to the default (REQ-SECURITY-006
            AC-004).
    """
    config_path = workspace_root / ".artalized" / SERVER_LOCAL_CONFIG_FILENAME
    if not config_path.exists():
        return None
    try:
        with config_path.open() as f:
            data = json.load(f)
    except json.JSONDecodeError as exc:
        raise ServerLocalConfigError(f"{config_path} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ServerLocalConfigError(
            f"{config_path} must contain a JSON object; got {type(data).__name__}"
        )
    value = data.get(SANDBOX_OAUTH_SESSION_CONFIG_KEY)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ServerLocalConfigError(
            f"{config_path} key '{SANDBOX_OAUTH_SESSION_CONFIG_KEY}' must be a "
            f"string; got {value!r}"
        )
    stripped = value.strip().lower()
    if stripped not in _SANDBOX_OAUTH_SESSION_VALUES:
        raise ServerLocalConfigError(
            f"{config_path} key '{SANDBOX_OAUTH_SESSION_CONFIG_KEY}' must be one "
            f"of {', '.join(_SANDBOX_OAUTH_SESSION_VALUES)}; got {value!r}"
        )
    return stripped


def load_pack_fetch_limits() -> PackFetchLimits:
    """Resolve the third-party pack fetch ceilings from environment variables.

    Unlike the limits of a step these are always on: a non-integer or
    non-positive override raises rather than silently reverting, so a mistyped
    ceiling surfaces at startup instead of leaving the fetch unbounded.
    """
    max_artifact_mb = _load_positive_int(
        PACK_FETCH_MAX_ARTIFACT_MB_ENV_VAR, _DEFAULT_PACK_FETCH_MAX_ARTIFACT_MB
    )
    max_extracted_mb = _load_positive_int(
        PACK_FETCH_MAX_EXTRACTED_MB_ENV_VAR, _DEFAULT_PACK_FETCH_MAX_EXTRACTED_MB
    )
    return PackFetchLimits(
        max_artifact_bytes=max_artifact_mb * _BYTES_PER_MB,
        max_extracted_bytes=max_extracted_mb * _BYTES_PER_MB,
        max_entries=_load_positive_int(
            PACK_FETCH_MAX_ENTRIES_ENV_VAR, _DEFAULT_PACK_FETCH_MAX_ENTRIES
        ),
        deadline_seconds=_load_positive_int(
            PACK_FETCH_DEADLINE_SECONDS_ENV_VAR, _DEFAULT_PACK_FETCH_DEADLINE_SECONDS
        ),
    )

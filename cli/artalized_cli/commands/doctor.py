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

"""One-shot handler for ``artalized doctor``.

Runs independent diagnostic checks against the current workspace and prints one
PASS/FAIL line per check, with remediation text inline on failure:

  1. Server reachability (AC-001) — reuses ``config.load_config()`` /
     ``describe_server_url_source()`` and connects the same way ``ServerClient.connect()``
     does elsewhere in the CLI.
  2. Resolved server URL vs. the running server's actual port (AC-002) — compares
     ``Config.server_url`` against the port recorded in ``.artalized/dev.json``.
  3. ``.artalized`` deployment state: missing / corrupt / outdated / valid (AC-003).
  4. Declared vs. installed packs (AC-004) — presence-only, not version-compatibility.
     Its pack source root stays the workspace root; the platform pack source is
     checked separately by check 5.
  5. Platform pack-source resolution — names the resolving layer (vendored copy,
     explicit ``--artalized-root``, checkout walk-up) and, on failure, every searched
     location with a remedy. Needs no server.
  6. Stale running server — compares the version the running server recorded in
     ``.artalized/dev.json`` with the server version installed on disk. Offline.
  7. Auth gates: engine OAuth session, per-pack grant, host credential.
  8. ``project-ignore-mode`` — every project registered ``local-exclude`` still has
     ``.artalized/`` ignored. ``--fix`` restores a missing exclude entry; it repairs
     this check only and never touches ``tracked`` projects. Offline.
  9. ``personal-pack-source`` and ``personal-pack-shadowing`` (REQ-PACK-022) — the
     operator's personal pack source, resolved in the server's own order
     (``ARTALIZED_PERSONAL_PACK_SOURCE``, then ``personal_pack_source`` in
     ``.artalized/server.json``, then ``~/.artalized/packs``): refuses a pack named
     like a first-party pack or a source inside this workspace, reports a pack with
     no readable manifest, and reports each personal pack this workspace's own
     install hides, naming both locations. Offline.
 10. ``pipeline-overlays`` (REQ-CLI-030), placed directly after the declared-packs
     check — every project overlay under ``.artalized/overlays/<pack>/<pipeline>.yaml``
     validated against its resolved pack pipeline by the engine's own overlay
     validation (every failing entry, not only the first), and an overlay whose pack
     or pipeline no longer resolves. Prints nothing for a workspace with no overlay.
     Offline.
 11. ``sandbox`` (REQ-PLATFORM-076), placed directly after the port-match check — the
     extension sandbox (bubblewrap + unprivileged user namespaces) is usable, probed by
     the engine's own probe; on failure it prints the install command for this
     distribution, the same text the installer prints. Needs no server.

The command exits ``EXIT_RUNTIME`` when any individual check fails, ``EXIT_OK`` when
every check passes (AC-005). There is no ``--json`` output; this command is
human-readable text only (see spec Notes "Output format").
"""

import asyncio
import json
import os
import shlex
import shutil
import sys
from argparse import Namespace
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import NamedTuple, Protocol, TextIO
from urllib.parse import urlparse

from artalized_cli.client import ConnectionStatus, NotConnectedError, ServerClient
from artalized_cli.commands import EXIT_OK, EXIT_RUNTIME
from artalized_cli.config import Config, describe_resolution, describe_server_url_source
from artalized_cli.dev_server_discovery import (
    discover_dev_server_url,
    local_state_db_path,
    read_dev_config_record,
)
from artalized_cli.installed_server import (
    installed_server_version,
    is_older,
    is_recorded_server_alive,
)
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.pack_declarations import DeclarationLocation, read_pack_declarations
from artalized_cli.project_scope import (
    ResolvedProject,
    resolve_registration,
    walk_up_workspace,
)
from artalized_cli.service import ServiceManager, ServiceManagerError, build_service_manager
from artalized_cli.service.environment import credential_names
from artalized_cli.skill_catalog import CatalogReadError, fetch_project_catalog
from artalized_pipeline import engine_config, host_claude_session
from artalized_pipeline.agent_skill import (
    catalog_fingerprint,
    fingerprint_in_skill,
    skill_path,
    supervision_fingerprint,
    supervision_skill_path,
)
from artalized_pipeline.claude_login_trust import pack_needs_no_login_grant
from artalized_pipeline.config_root import config_root, default_config_root, is_external
from artalized_pipeline.credential_sources import lookup_credential_source
from artalized_pipeline.engine import (
    PackBuildIdentityReport,
    PipelineStartupError,
    load_pipeline_config,
    pack_build_identity_report,
)
from artalized_pipeline.generated_packs import GenerationError
from artalized_pipeline.git_exclude import (
    GitExcludeError,
    IgnoreMode,
    ensure_artalized_excluded,
    exclude_file_path,
    is_artalized_ignored,
)
from artalized_pipeline.memory_limit_verdict import check_memory_limit
from artalized_pipeline.pack_capability_grants import (
    OAUTH_SESSION_CAPABILITY,
    list_capability_grants,
    pack_holds_capability,
)
from artalized_pipeline.pack_dependencies import (
    DeclaredPack,
    PackDependencyError,
    read_declared_packs,
    resolve_missing_packs,
)
from artalized_pipeline.pack_installs import PackInstallIndexError
from artalized_pipeline.pack_resolution import (
    PERSONAL_PACK_SOURCE_ENV_VAR,
    PackResolutionError,
    authored_pack_source,
    fetched_pack_source,
    list_pack_names,
    list_personal_pack_names,
    personal_pack_source,
    resolve_pack_file,
    resolve_pack_root,
    shadowed_personal_packs,
    validate_personal_packs,
    validate_referenced_packs,
)
from artalized_pipeline.pipeline_overlay import (
    OVERLAY_FILE_GLOB,
    overlay_problems,
    overlays_root,
    read_overlay_text,
)
from artalized_pipeline.platform_features import manifest_requires, requires_refusal
from artalized_pipeline.platform_root import (
    PackSourceUnusable,
    PlatformRootNotFound,
    locate_platform_root,
)
from artalized_pipeline.python_prerequisite import check_python_prerequisite
from artalized_pipeline.registered_projects import (
    find_registered_project,
    list_registered_projects,
)
from artalized_pipeline.sandbox_prerequisite import (
    DEFAULT_OS_RELEASE,
    check_sandbox_prerequisite,
)
from artalized_pipeline.server_discovery import is_git_workspace_root


class _ConnectableClient(Protocol):
    @property
    def status(self) -> ConnectionStatus: ...

    @property
    def error_message(self) -> str | None: ...

    async def connect(self, timeout: float = ...) -> None: ...

    async def disconnect(self) -> None: ...


ClientFactory = Callable[[Config], _ConnectableClient]


class CheckResult(NamedTuple):
    """One doctor check's outcome: a short machine-stable name plus a report line.

    ``detail`` is the full human-readable sentence printed after the PASS/FAIL
    tag — it carries the AC-mandated specifics (port, source, correct value,
    remediation command) inline, so nothing further is needed to render the
    report.
    """

    name: str
    passed: bool
    detail: str


class DeploymentState(str, Enum):
    """Classification of a workspace's ``.artalized/`` deployment (AC-003)."""

    MISSING = "missing"
    CORRUPT = "corrupt"
    OUTDATED = "outdated"
    VALID = "valid"


def _resolve_workspace_root(start: Path) -> Path:
    """Return the nearest ancestor of ``start`` (inclusive) containing ``.artalized/``.

    Falls back to ``start`` itself when no ancestor has one yet, so a target that has
    never been deployed still resolves to a location — classified as ``missing`` by
    :func:`_classify_deployment_state` — instead of raising. Mirrors
    ``artalized_cli.project_scope.default_workspace_root``, parameterized on ``start``
    rather than the live process cwd so every doctor check composes with the same
    ``cwd`` (real invocation directory or an injected test directory) instead of two
    of the four checks silently depending on the *actual* process cwd regardless of
    what was passed in.
    """
    resolved = _resolve_offline(start, local_state_db_path(start))
    return resolved.workspace_root if resolved is not None else start


def _url_port(url: str) -> int | None:
    """Return the port component of ``url``, or ``None`` if it has none/is malformed."""
    try:
        return urlparse(url).port
    except ValueError:
        return None


async def _check_server_reachability(client: _ConnectableClient, config: Config) -> CheckResult:
    """AC-001: report reachability, naming the port tried and its source on failure."""
    await client.connect()
    if client.status == ConnectionStatus.CONNECTED:
        return CheckResult(
            "server-reachable",
            True,
            f"Server reachable at {config.server_url}. {describe_resolution(config)}.",
        )
    port = _url_port(config.server_url)
    source = describe_server_url_source(config.server_url_source)
    reason = client.error_message or "connection failed"
    return CheckResult(
        "server-reachable",
        False,
        f"Server not reachable: tried port {port} (source: {source}); {reason}. "
        "Start the server (`artalized-server`, or the demo launcher) or check that "
        "the resolved port/source is correct.",
    )


def _check_server_url_matches_running_port(config: Config, cwd: Path) -> CheckResult:
    """AC-002: compare the resolved ``Config.server_url`` port against the port the
    running server actually recorded in ``.artalized/dev.json`` for this workspace.
    """
    discovered = discover_dev_server_url(cwd)
    if discovered is None:
        return CheckResult(
            "server-port-match",
            True,
            "No .artalized/dev.json found for this workspace; nothing to compare.",
        )
    actual_port = _url_port(discovered)
    resolved_port = _url_port(config.server_url)
    if resolved_port == actual_port:
        return CheckResult(
            "server-port-match",
            True,
            f"Resolved server URL matches the running server's port ({resolved_port}).",
        )
    return CheckResult(
        "server-port-match",
        False,
        f"Resolved server URL uses port {resolved_port}, but the running server "
        f"(.artalized/dev.json) is listening on port {actual_port}; the correct "
        f"value is {actual_port}.",
    )


def _classify_deployment_state(
    workspace_root: Path, running_version: str
) -> tuple[DeploymentState, str | None]:
    """Classify ``<workspace_root>/.artalized`` per the spec Notes AC-003 rules.

    ``corrupt`` covers every file needed to determine deployment state that is
    missing or fails to parse: ``VERSION`` (always required), ``dependencies.json``
    (only if present — it is optional per ``pack_dependencies.read_declared_packs``),
    and any pack's ``manifest.json`` under ``.artalized/packs/<name>/`` (authored)
    or ``.artalized/packs-fetched/<name>/`` (fetched) — deploy always writes one
    for a fetched pack, and an authored pack is expected to ship one too, so a
    pack directory without one is corrupt in either location.
    """
    artalized_dir = config_root(workspace_root)
    if not artalized_dir.is_dir():
        return DeploymentState.MISSING, None

    version_file = artalized_dir / "VERSION"
    if not version_file.is_file():
        return DeploymentState.CORRUPT, f"{version_file} is missing"
    try:
        version = version_file.read_text().strip()
    except (OSError, ValueError) as exc:
        return DeploymentState.CORRUPT, f"could not read {version_file}: {exc}"
    if not version:
        return DeploymentState.CORRUPT, f"{version_file} is empty"

    dependencies_file = artalized_dir / "dependencies.json"
    if dependencies_file.is_file():
        try:
            read_declared_packs(workspace_root)
        except PackDependencyError as exc:
            return DeploymentState.CORRUPT, str(exc)

    for packs_dir in (
        authored_pack_source(workspace_root),
        fetched_pack_source(workspace_root),
    ):
        if not packs_dir.is_dir():
            continue
        for pack_dir in sorted(p for p in packs_dir.iterdir() if p.is_dir()):
            manifest_path = pack_dir / "manifest.json"
            if not manifest_path.is_file():
                return (
                    DeploymentState.CORRUPT,
                    f"pack '{pack_dir.name}' is missing manifest.json",
                )
            try:
                json.loads(manifest_path.read_text())
            except (OSError, ValueError) as exc:
                return (
                    DeploymentState.CORRUPT,
                    f"pack '{pack_dir.name}' has an unreadable manifest.json: {exc}",
                )

    if version != running_version:
        return (
            DeploymentState.OUTDATED,
            f"VERSION is {version!r}; running Artalized is {running_version!r}",
        )

    return DeploymentState.VALID, None


def _is_owner_settings_folder(workspace_root: Path) -> bool:
    """Whether ``.artalized`` of *workspace_root* is where the owner's own settings go.

    That is so in the home directory, unless it was deployed as a project.
    """
    folder = config_root(workspace_root)
    # Unlike Path.home(), expanduser does not raise when there is no home directory.
    is_in_home = folder.resolve() == Path(os.path.expanduser("~/.artalized")).resolve()
    return is_in_home and not (folder / "VERSION").exists()


def _check_deployment_state(workspace_root: Path, running_version: str) -> CheckResult:
    """AC-003: report the deployment state, naming a remediation command when not valid."""
    if _is_owner_settings_folder(workspace_root):
        return CheckResult(
            "deployment-state",
            True,
            f"{workspace_root} is not a project; its .artalized folder holds your own settings. "
            "Run `artalized doctor` in a project to check that too.",
        )
    state, detail = _classify_deployment_state(workspace_root, running_version)
    artalized_dir = config_root(workspace_root)
    if state == DeploymentState.VALID:
        return CheckResult(
            "deployment-state",
            True,
            f"{artalized_dir} deployment is valid (version {running_version}).",
        )
    # Without the option the engine would deploy into the repository, not into the project's own root.
    root_option = (
        f"--config-root {shlex.quote(str(artalized_dir))} "
        if is_external(workspace_root, artalized_dir)
        else ""
    )
    command = f"artalized-engine {root_option}deploy {shlex.quote(str(workspace_root))}"
    remediation = f"Run `{command}` to (re)provision .artalized/."
    reason = f" ({detail})" if detail else ""
    return CheckResult(
        "deployment-state",
        False,
        f"{artalized_dir} deployment state: {state.value}{reason}. {remediation}",
    )


def _check_declared_vs_installed_packs(workspace_root: Path, artalized_root: Path) -> CheckResult:
    """AC-004: report which declared packs resolve and which still need installing.

    A bare-name declaration is a first-party pack: it resolves from the running
    platform and is never installed (REQ-PLATFORM-031), so it is only checked
    for existence in the pack source. Only an origin-bearing declaration can be
    missing, and only that is offered a remediation command.

    Presence-only per spec scope (not ``supported_artalized_version`` compatibility).
    """
    try:
        declared = read_declared_packs(workspace_root)
    except PackDependencyError as exc:
        return CheckResult(
            "declared-packs",
            False,
            f"Could not read declared packs: {exc}",
        )

    if not declared:
        return CheckResult(
            "declared-packs",
            True,
            "No packs declared in .artalized/dependencies.json.",
        )

    # A referenced pack (REQ-PLATFORM-070) is never installed, so it is never missing
    # in the sense below; startup refuses an absent checkout or a shared name, and so
    # does this check.
    try:
        validate_referenced_packs(workspace_root)
    except PackResolutionError as exc:
        return CheckResult("declared-packs", False, f"Referenced pack unusable: {exc}")

    try:
        missing: list[DeclaredPack] = resolve_missing_packs(
            declared, workspace_root, artalized_root
        )
    # The resolution consults the workspace's recorded pack revisions, so a
    # damaged index is a reason this check cannot answer -- reported as a
    # failed check rather than as a traceback out of the doctor.
    except (PackDependencyError, PackInstallIndexError) as exc:
        return CheckResult(
            "declared-packs",
            False,
            f"Could not resolve declared packs against {artalized_root}: {exc}",
        )

    if not missing:
        names = ", ".join(pack.name for pack in declared)
        return CheckResult(
            "declared-packs",
            True,
            f"All declared packs resolve ({names}).",
        )

    missing_names = ", ".join(pack.name for pack in missing)
    return CheckResult(
        "declared-packs",
        False,
        f"Missing packs: {missing_names}. Run `artalized-engine install-packs "
        f"{workspace_root} --packs {missing_names}` "
        "to install them.",
    )


def _overlay_display(workspace_root: Path, overlay_path: Path) -> str:
    try:
        return overlay_path.relative_to(workspace_root).as_posix()
    except ValueError:
        return overlay_path.as_posix()


def _unresolved_overlay_reason(workspace_root: Path, pack: str, pipeline: str) -> str:
    """Whether the overlay's pack or its pipeline is the one that no longer resolves."""
    if pack not in list_pack_names(workspace_root):
        return f"pack '{pack}' is not installed"
    return f"pack '{pack}' has no pipeline '{pipeline}'"


def _overlay_findings(workspace_root: Path, overlay_path: Path) -> tuple[str, ...]:
    """Every finding for one overlay file; empty when it matches its pipeline.

    The rules are the engine's own (``overlay_problems``); this function only
    locates the pipeline the way the engine does and loads it with the overlay step
    deferred, so the overlay is checked against the pipeline as the pack ships it.
    """
    pack = overlay_path.parent.name
    pipeline = overlay_path.stem
    display = _overlay_display(workspace_root, overlay_path)
    pipeline_path = resolve_pack_file(workspace_root, pack, "pipelines", f"{pipeline}.yaml")
    if pipeline_path is None:
        reason = _unresolved_overlay_reason(workspace_root, pack, pipeline)
        return (f"overlay '{display}' is orphaned: {reason}",)
    text = read_overlay_text(overlay_path)
    if text is None:
        return (f"overlay '{display}' could not be read",)
    try:
        config = load_pipeline_config(pipeline_path, workspace_root, defer_overlay=True)
    except PipelineStartupError as exc:
        return (
            f"overlay '{display}' could not be checked: pipeline '{pack}/{pipeline}' fails to load: {exc}",
        )
    return overlay_problems(config, workspace_root, overlay_path, text)


def _check_pipeline_overlays(workspace_root: Path) -> list[CheckResult]:
    """REQ-CLI-030: one FAIL per stale overlay file, else one PASS; nothing without overlays."""
    root = overlays_root(workspace_root)
    overlay_paths = sorted(root.glob(OVERLAY_FILE_GLOB)) if root.is_dir() else []
    results: list[CheckResult] = []
    for overlay_path in overlay_paths:
        findings = _overlay_findings(workspace_root, overlay_path)
        if findings:
            listed = "\n".join(f"  - {finding}" for finding in findings)
            results.append(
                CheckResult(
                    "pipeline-overlays",
                    False,
                    f"Project overlay {_overlay_display(workspace_root, overlay_path)} "
                    f"no longer matches its pipeline:\n{listed}\n"
                    "  Edit the overlay to match the pipeline, or delete it. An MCP server "
                    "is resolved from the workspace .mcp.json and the invoking user's "
                    "~/.claude.json.",
                )
            )
    if overlay_paths and not results:
        results.append(
            CheckResult(
                "pipeline-overlays",
                True,
                f"{len(overlay_paths)} project overlay file(s) checked against their pipelines.",
            )
        )
    return results


def _generated_commit(generated_build: str) -> str:
    """The commit hash a pipeline's recorded build identity ends in (``v0.28.2-0ab609d``)."""
    return generated_build.rsplit("-", 1)[-1]


def _pack_build_reports(
    workspace_root: Path, pack_root: Path
) -> dict[str, list[PackBuildIdentityReport]]:
    """Every pipeline report of one pack, grouped by the deployed manifest it names."""
    reports: dict[str, list[PackBuildIdentityReport]] = {}
    for pipeline_path in sorted((pack_root / "pipelines").glob("*.yaml")):
        try:
            config = load_pipeline_config(pipeline_path, workspace_root, defer_overlay=True)
        except PipelineStartupError:
            continue
        report = pack_build_identity_report(config, workspace_root, pipeline_path)
        if report is not None:
            reports.setdefault(report.manifest, []).append(report)
    return reports


def _build_identity_result(
    pack: str, manifest: str, reports: list[PackBuildIdentityReport]
) -> CheckResult:
    """One pack-build-identity line for a pack and one deployed manifest."""
    first = reports[0]
    findings = list(dict.fromkeys(str(issue) for report in reports for issue in report.issues))
    deployed_commit = first.deployed_source_commit
    if not findings and deployed_commit is not None:
        for generated_commit in dict.fromkeys(
            _generated_commit(report.generated_build) for report in reports
        ):
            if not deployed_commit.startswith(generated_commit):
                findings.append(
                    f"the pack's pipelines were generated at commit {generated_commit} but the "
                    f"deployed manifest ({manifest}) is at commit {deployed_commit}"
                )
    if findings or first.declared_range is None:
        return CheckResult("pack-build-identity", False, f"Pack '{pack}': " + "; ".join(findings))
    supported = first.declared_range.range
    return CheckResult(
        "pack-build-identity",
        True,
        f"Pack '{pack}' supports builds {supported}; deployed build "
        f"{first.deployed_build} ({manifest}).",
    )


def _resolved_pack_root(workspace_root: Path, pack: str) -> tuple[Path | None, str | None]:
    """The root of *pack* and, when it cannot be resolved or generated, the engine's reason."""
    try:
        return resolve_pack_root(workspace_root, pack), None
    except (GenerationError, PackResolutionError) as error:
        return None, str(error)


def _check_pack_build_identity(workspace_root: Path) -> list[CheckResult]:
    """REQ-CLI-033: one line per declaring pack and deployed manifest; nothing without one.

    The range rule is the engine's own (``pack_build_identity_report``). The commit
    comparison is the one rule doctor adds: the deployed manifest's ``source_commit``
    must start with the commit the pack's pipelines were generated at. A pack that cannot be
    resolved or generated is a FAIL with the engine's reason, and the other packs are still checked.
    """
    results: list[CheckResult] = []
    for pack in list_pack_names(workspace_root):
        pack_root, refusal = _resolved_pack_root(workspace_root, pack)
        if refusal is not None:
            results.append(CheckResult("pack-build-identity", False, f"Pack '{pack}': {refusal}"))
        elif pack_root is not None:
            for manifest, reports in _pack_build_reports(workspace_root, pack_root).items():
                results.append(_build_identity_result(pack, manifest, reports))
    return results


def _check_pack_requires(workspace_root: Path) -> list[CheckResult]:
    """One line per installed pack whose manifest or `generator` block declares `requires`.

    The FAIL text is the install and generation refusal, from the same function. Offline
    and read-only: it reads manifests and the engine's own feature list, nothing else. A pack
    that cannot be resolved is left to ``_check_pack_build_identity``, which reports it.
    """
    results: list[CheckResult] = []
    for pack in list_pack_names(workspace_root):
        pack_root, _refusal = _resolved_pack_root(workspace_root, pack)
        manifest = _read_manifest(pack_root) if pack_root is not None else {}
        declared = manifest_requires(manifest)
        if declared:
            owner = f"Pack '{pack}'"
            refusal = requires_refusal(manifest, owner)
            results.append(
                CheckResult(
                    "pack-requires",
                    refusal is None,
                    refusal
                    or f"{owner} requires {', '.join(declared)}; the platform supports all of them.",
                )
            )
    return results


def _read_manifest(pack_root: Path) -> dict:
    try:
        manifest = json.loads((pack_root / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        manifest = {}
    return manifest if isinstance(manifest, dict) else {}


def _check_pack_source(explicit_root: Path | None) -> CheckResult:
    """Report whether this installation can find the platform pack source, and where."""
    try:
        resolution = locate_platform_root(explicit_root=explicit_root)
    except PlatformRootNotFound as exc:
        searched = "; ".join(str(path) for path in exc.searched) or "<none>"
        note = f" Vendored layer: {exc.vendored_note}." if exc.vendored_note else ""
        return CheckResult(
            "pack-source",
            False,
            f"Platform pack source not found; searched: {searched}.{note} Reinstall "
            "the artalized distribution with `uv tool install --reinstall artalized` (see doc/installation.md), "
            "or re-run `artalized doctor --artalized-root <checkout>` / pass "
            "`--artalized-root` to `artalized-engine install-packs`.",
        )
    except PackSourceUnusable as exc:
        return CheckResult(
            "pack-source",
            False,
            f"Platform pack source unusable: {exc} (path: {explicit_root}). Point "
            "`--artalized-root` at a directory containing a readable `packs/`.",
        )
    return CheckResult(
        "pack-source",
        True,
        f"Platform pack source resolved from the {resolution.layer.label}: "
        f"{resolution.pack_source}.",
    )


_SERVER_CONFIG_FILENAME = "server.json"
_PERSONAL_PACK_SOURCE_CONFIG_KEY = "personal_pack_source"


def _configured_personal_pack_source(workspace_root: Path) -> Path | None:
    """Read ``personal_pack_source`` from the workspace's ``.artalized/server.json``, or None.

    Lenient on purpose: an absent, unreadable or malformed file simply configures
    nothing here. The server refuses a malformed ``server.json`` itself at start.
    """
    try:
        document = json.loads((config_root(workspace_root) / _SERVER_CONFIG_FILENAME).read_text())
    except (OSError, json.JSONDecodeError):
        return None
    configured = (
        document.get(_PERSONAL_PACK_SOURCE_CONFIG_KEY) if isinstance(document, dict) else None
    )
    if not isinstance(configured, str) or not configured.strip():
        return None
    try:
        return Path(configured.strip()).expanduser()
    except RuntimeError:
        return None


@contextmanager
def _personal_source_in_server_order(workspace_root: Path) -> Iterator[tuple[Path | None, str]]:
    """Apply the server's personal-pack-source precedence for the body, yielding source and origin.

    The server resolves the environment variable first, then ``server.json``, then
    the default, and exports the answer through the variable. The shared resolver
    reads only the variable, so a ``server.json`` value is applied to it for the
    duration of the checks and the previous value restored.
    """
    previous = os.environ.get(PERSONAL_PACK_SOURCE_ENV_VAR)
    if previous is not None and previous.strip():
        origin = f"the {PERSONAL_PACK_SOURCE_ENV_VAR} environment variable"
    else:
        configured = _configured_personal_pack_source(workspace_root)
        if configured is not None:
            os.environ[PERSONAL_PACK_SOURCE_ENV_VAR] = str(configured)
            origin = (
                f"'personal_pack_source' in {config_root(workspace_root) / _SERVER_CONFIG_FILENAME}"
            )
        else:
            os.environ.pop(PERSONAL_PACK_SOURCE_ENV_VAR, None)
            origin = "the default (~/.artalized/packs)"
    try:
        yield personal_pack_source(), origin
    finally:
        if previous is None:
            os.environ.pop(PERSONAL_PACK_SOURCE_ENV_VAR, None)
        else:
            os.environ[PERSONAL_PACK_SOURCE_ENV_VAR] = previous


def _unreadable_personal_packs(source: Path) -> list[str]:
    """Names of personal packs whose ``manifest.json`` is absent or not a JSON object."""
    unreadable: list[str] = []
    for pack_name in list_personal_pack_names():
        try:
            manifest = json.loads((source / pack_name / "manifest.json").read_text())
        except (OSError, json.JSONDecodeError):
            unreadable.append(pack_name)
            continue
        if not isinstance(manifest, dict):
            unreadable.append(pack_name)
    return unreadable


def _check_personal_pack_source(workspace_root: Path) -> CheckResult:
    """REQ-PACK-022: report where the personal pack source is and whether the server would start."""
    with _personal_source_in_server_order(workspace_root) as (source, origin):
        if source is None:
            return CheckResult(
                "personal-pack-source",
                False,
                "No personal pack source: the home directory could not be determined. Set "
                f"{PERSONAL_PACK_SOURCE_ENV_VAR} to an absolute directory outside every project.",
            )
        # The rule that keeps personal packs out of a project does not hold for the home directory.
        projects = () if _is_owner_settings_folder(workspace_root) else (workspace_root,)
        try:
            validate_personal_packs(projects)
        except PackResolutionError as exc:
            return CheckResult(
                "personal-pack-source",
                False,
                f"Personal pack source {source} (from {origin}) is refused and the server "
                f"would not start: {exc}",
            )
        unreadable = _unreadable_personal_packs(source)
        if unreadable:
            return CheckResult(
                "personal-pack-source",
                False,
                f"Personal pack source {source} (from {origin}): no readable manifest.json "
                f"in {', '.join(unreadable)}; the server skips these when registering "
                "pipelines. Add or repair the manifest.",
            )
        names = list_personal_pack_names()
        listing = ", ".join(names) if names else "no packs"
        return CheckResult(
            "personal-pack-source",
            True,
            f"Personal pack source {source} (from {origin}) holds {listing}.",
        )


def _check_personal_pack_shadowing(workspace_root: Path) -> CheckResult:
    """REQ-PACK-022: report each personal pack this workspace's own install hides.

    A project's authored, referenced or fetched pack of the same name wins for
    that project, whole-pack. That is legal, so the check passes; the line names
    both locations so the operator can tell it is what they intended.
    """
    with _personal_source_in_server_order(workspace_root):
        shadowed = shadowed_personal_packs(workspace_root)
    if not shadowed:
        return CheckResult(
            "personal-pack-shadowing",
            True,
            "No personal pack is shadowed by a pack of this workspace.",
        )
    findings = "; ".join(
        f"'{name}': this workspace's pack at {own} shadows the personal pack at {personal}"
        for name, own, personal in shadowed
    )
    return CheckResult(
        "personal-pack-shadowing",
        True,
        f"Shadowed personal pack(s) -- {findings}. The workspace's pack wins here; "
        "remove it to use the personal one.",
    )


_RESTART_REMEDY = (
    "Run `artalized server restart` to load the installed code (or stop and re-run "
    "`artalized-server` / the demo launcher)."
)


def _check_stale_server(cwd: Path) -> CheckResult:
    """Compare the running server's recorded version with the installed one (offline)."""
    name = "server-version"
    found = read_dev_config_record(cwd)
    if found is None:
        return CheckResult(
            name,
            True,
            "No .artalized/dev.json for this workspace; no running server to compare.",
        )
    _, record = found
    if not is_recorded_server_alive(record):
        pid = record.get("server_pid")
        return CheckResult(
            name,
            True,
            f"dev.json records a server (pid {pid}) that is no longer running; nothing to compare.",
        )
    recorded = record.get("server_version")
    if not isinstance(recorded, str) or not recorded:
        return CheckResult(
            name,
            False,
            "The running server predates version recording (it was started from code "
            f"older than this installation). {_RESTART_REMEDY}",
        )
    install_path = record.get("server_install_path")
    installed = installed_server_version(install_path)
    if installed is None:
        return CheckResult(
            name,
            True,
            f"Running server is version {recorded}; the installed version could not "
            f"be determined at {install_path}.",
        )
    if is_older(recorded, installed):
        return CheckResult(
            name,
            False,
            f"Running server (pid {record.get('server_pid')}, started "
            f"{record.get('server_started_at')}) is version {recorded}, but "
            f"{installed} is now installed at {install_path}. {_RESTART_REMEDY}",
        )
    return CheckResult(
        name, True, f"Running server version {recorded} is current (installed {installed})."
    )


ServiceManagerFactory = Callable[[], ServiceManager]


def _locations(places: set[DeclarationLocation]) -> str:
    ordered = [str(place) for place in sorted(places)]
    shown = ", ".join(ordered[:3])
    return shown if len(ordered) <= 3 else f"{shown} and {len(ordered) - 3} more"


def _check_service_environment(
    workspace_root: Path,
    service_manager_factory: ServiceManagerFactory = build_service_manager,
    state_db_path: Path | None = None,
) -> list[CheckResult]:
    """REQ-PLATFORM-078 AC-003: does the registered service resolve what the installed packs declare?

    One result per declared executable and credential, resolved against the PATH recorded in the
    service definition and the names held by its environment file: the environment the service
    manager gives the server, not this shell's. A credential the engine can resolve on the host is
    also satisfied by the pack grant that lets it, read from ``state_db_path``, when the service's
    PATH holds the command that resolves it.
    """
    name = "service-environment"
    try:
        manager = service_manager_factory()
        status = manager.status()
        recorded = manager.definition_environment() if status.installed else None
    except (ServiceManagerError, OSError):
        return [CheckResult(name, True, "No service manager on this platform; nothing to check.")]
    if not status.installed:
        return [CheckResult(name, True, "No registered service; nothing to check.")]
    if recorded is None:
        return [
            CheckResult(
                name,
                True,
                "The registered service runs with your own environment; nothing recorded to check.",
            )
        ]
    declarations = read_pack_declarations(workspace_root)
    if not declarations:
        return [
            CheckResult(name, True, "The installed packs declare no executables or credentials.")
        ]
    remedy = (
        "run `artalized server install` from a shell where it resolves"
        if recorded.path is not None
        else "the service records no PATH (installed before PATH recording): run "
        "`artalized server install` from a shell where it resolves"
    )
    search_path = recorded.path or os.defpath
    results: list[CheckResult] = []
    for executable, places in sorted(declarations.executables.items()):
        resolved = shutil.which(executable, path=search_path)
        results.append(
            CheckResult(
                f"service-executable-{executable}",
                resolved is not None,
                f"The registered service resolves executable '{executable}' ({resolved}; needed "
                f"by {_locations(places)})."
                if resolved is not None
                else f"The registered service cannot resolve executable '{executable}' (needed by "
                f"{_locations(places)}); {remedy}.",
            )
        )
    held = set(credential_names(recorded.env_file)) if recorded.env_file is not None else set()
    for credential, places in sorted(declarations.credentials.items()):
        if credential in held:
            results.append(
                CheckResult(
                    f"service-credential-{credential}",
                    True,
                    f"The registered service receives credential '{credential}' (from "
                    f"{recorded.env_file}; needed by {_locations(places)}).",
                )
            )
        else:
            results.append(
                _check_host_resolved_credential(
                    credential, places, state_db_path, search_path, remedy
                )
            )
    return results


def _check_host_resolved_credential(
    credential: str,
    places: set[DeclarationLocation],
    state_db_path: Path | None,
    search_path: str,
    path_remedy: str,
) -> CheckResult:
    """Check a credential the service's environment file lacks against the host-login pack grants.

    A held grant is not enough: the source's host command must resolve on ``search_path``, the
    PATH the service gives the engine.
    """
    name = f"service-credential-{credential}"
    export_remedy = f"export it and run `artalized server install --credential {credential}`"
    source = lookup_credential_source(credential)
    if source is None:
        return CheckResult(
            name,
            False,
            f"The registered service does not receive credential '{credential}' (needed by "
            f"{_locations(places)}); {export_remedy}.",
        )
    capability = source.pack_capability
    ungranted = {
        place
        for place in places
        if not pack_holds_capability(state_db_path, place.pack, capability)
    }
    if not ungranted and shutil.which(source.host_command, path=search_path) is None:
        return CheckResult(
            name,
            False,
            f"The {capability} grant is held, but the registered service cannot resolve "
            f"'{source.host_command}', which supplies credential '{credential}' (needed by "
            f"{_locations(places)}); {path_remedy}.",
        )
    if not ungranted:
        return CheckResult(
            name,
            True,
            f"Credential '{credential}' is resolved on the host when a step starts, through the "
            f"{capability} grant (needed by {_locations(places)}).",
        )
    grants = "; ".join(
        f"`artalized pack grant --capability {capability} --pack {pack}`"
        for pack in sorted({place.pack for place in ungranted})
    )
    return CheckResult(
        name,
        False,
        f"The registered service does not receive credential '{credential}' (needed by "
        f"{_locations(ungranted)}); run {grants} (needs the server "
        f"running), or {export_remedy}.",
    )


_SERVER_RESTART_NOTE = "restart the server (`artalized server restart`)"
_UNQUALIFIED_GRANT_REMEDY = "artalized pack grant --capability oauth_session"


def _check_engine_oauth_session(workspace_root: Path) -> CheckResult:
    """Gate 1: the engine-wide ``sandbox_oauth_session`` off switch, on by default."""
    name = "auth-engine-oauth-session"
    env_value = os.environ.get(engine_config.SANDBOX_OAUTH_SESSION_ENV_VAR, "").strip()
    local_file = workspace_root / ".artalized" / "server.local.json"
    remedy = (
        f"Unset {engine_config.SANDBOX_OAUTH_SESSION_ENV_VAR} in the server's environment "
        f'and remove "sandbox_oauth_session" from {local_file}, or set them to "granted", '
        f"and {_SERVER_RESTART_NOTE}."
    )
    try:
        settings = engine_config.load_sandbox_settings(workspace_root)
    except ValueError as exc:
        return CheckResult(
            name, False, f"Engine-wide sandbox OAuth session is misconfigured: {exc}. {remedy}"
        )
    if env_value:
        source = (
            f"{engine_config.SANDBOX_OAUTH_SESSION_ENV_VAR} env var in this shell "
            "(doctor sees its own environment; the server process needs the same value)"
        )
    elif local_file.is_file():
        source = str(local_file)
    else:
        source = "built-in default"
    if settings.grant_oauth_session:
        return CheckResult(
            name, True, f"Engine-wide sandbox OAuth session is granted (source: {source})."
        )
    return CheckResult(
        name,
        False,
        f"Engine-wide sandbox OAuth session is denied (source: {source}). {remedy}",
    )


def _resolve_offline(start: Path, state_db_path: Path) -> ResolvedProject | None:
    """Resolve the project of ``start`` without a server, as doctor's offline checks must.

    Every other command learns registrations from the connected server.
    """
    registration = find_registered_project(state_db_path, start)
    return resolve_registration(
        registration.workspace_path if registration else None,
        registration.config_root if registration else None,
        walk_up_workspace(start),
    )


def _check_config_root(cwd: Path) -> CheckResult:
    """The registration's config root is authoritative; an in-repo copy beside it is a mismatch."""
    name = "config-root"
    resolved = _resolve_offline(cwd, local_state_db_path(cwd))
    if resolved is None:
        return CheckResult(name, True, "No project configuration root found for this location.")
    if resolved.stray_in_repo:
        in_repo = default_config_root(resolved.workspace_root)
        return CheckResult(
            name,
            False,
            f"Project registered with config root {resolved.config_root} but an in-repo "
            f"{in_repo} also exists. The registration is authoritative; the in-repo copy "
            "is ignored -- remove it or re-register the project.",
        )
    return CheckResult(
        name,
        True,
        f"Config root {resolved.config_root} (from {resolved.source}).",
    )


def _check_pack_oauth_grant(workspace_root: Path, cwd: Path) -> CheckResult:
    """Gate 2: the per-pack ``oauth_session`` capability grant (read-only DB access)."""
    name = "auth-pack-oauth-grant"
    db_path = local_state_db_path(cwd)
    unqualified = f"Run `{_UNQUALIFIED_GRANT_REMEDY}` (needs the server running)."
    from_others = [
        pack
        for pack in list_pack_names(workspace_root)
        if not pack_needs_no_login_grant(workspace_root, pack)
    ]
    if not from_others:
        return CheckResult(
            name,
            True,
            "No installed pack needs the oauth_session grant: Artalized's own packs and the "
            "project's pipelines use the Claude login without one.",
        )
    granted = (
        list_capability_grants(db_path, OAUTH_SESSION_CAPABILITY) if db_path.is_file() else None
    )
    if granted is None:
        return CheckResult(
            name,
            False,
            f"No oauth_session grant recorded (state DB {db_path} not found or "
            f"unreadable). {unqualified}",
        )
    if "" in granted:
        return CheckResult(
            name,
            True,
            f"oauth_session granted to every pack (unqualified grant) in {db_path}.",
        )
    ungranted = [pack for pack in from_others if pack not in granted]
    if not ungranted:
        return CheckResult(
            name, True, f"Every pack from others has the oauth_session grant ({db_path})."
        )
    remedies = "; ".join(
        f"`artalized pack grant --capability oauth_session --pack {pack}`" for pack in ungranted
    )
    return CheckResult(
        name,
        False,
        f"oauth_session not granted to: {', '.join(ungranted)} (state DB {db_path}). "
        f"Run {remedies} (needs the server running).",
    )


def _repair_or_diagnose_project(
    project_name: str, workspace: Path, *, fix: bool
) -> tuple[bool, str]:
    """Return (ok, message) for one local-exclude project."""
    if not is_git_workspace_root(workspace):
        return False, (
            f"Project '{project_name}' ({workspace}) is registered local-exclude "
            "but its workspace is missing or not a git repository."
        )
    try:
        if is_artalized_ignored(workspace):
            return True, f"'{project_name}' ignores .artalized/"
        exclude_file = exclude_file_path(workspace)
        if not fix:
            return False, (
                f"Project '{project_name}' ({workspace}) is registered local-exclude "
                f"but .artalized/ is not ignored: missing '.artalized/' entry in "
                f"{exclude_file}. Run `artalized doctor --fix` to restore it."
            )
        ensure_artalized_excluded(workspace)
        if is_artalized_ignored(workspace):
            return True, (
                f"Restored .artalized/ exclude entry for '{project_name}' in {exclude_file}"
            )
        return False, (
            f"Project '{project_name}' ({workspace}): wrote the exclude entry in "
            f"{exclude_file} but .artalized/ is still not ignored (another ignore "
            "rule, such as a negated pattern, overrides it)."
        )
    except GitExcludeError as exc:
        return False, f"Project '{project_name}' ({workspace}): {exc}"


def _check_project_ignore_mode(cwd: Path, *, fix: bool = False) -> CheckResult:
    """``local-exclude`` projects must still have ``.artalized/`` ignored."""
    name = "project-ignore-mode"
    projects = list_registered_projects(local_state_db_path(cwd)) or []
    anonymous = [
        project for project in projects if project.ignore_mode == IgnoreMode.LOCAL_EXCLUDE.value
    ]
    if not anonymous:
        return CheckResult(name, True, "No anonymous (local-exclude) projects are registered.")
    outcomes = [
        _repair_or_diagnose_project(project.name, Path(project.workspace_path), fix=fix)
        for project in anonymous
    ]
    failures = [message for ok, message in outcomes if not ok]
    if failures:
        return CheckResult(name, False, "; ".join(failures))
    return CheckResult(name, True, "; ".join(message for _, message in outcomes))


def _check_host_credential() -> CheckResult:
    """Gate 3: host Claude credential presence and remaining life."""
    name = "auth-host-credential"
    if host_claude_session.uses_dedicated_token():
        return CheckResult(
            name,
            True,
            f"{host_claude_session.CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR} is set; the session "
            "file is not copied (the server's environment needs it too).",
        )
    path = host_claude_session.host_credentials_path()
    if not path.is_file():
        return CheckResult(
            name,
            False,
            f"Host Claude credentials not found at {path}. Run `claude` and log in on "
            "the host, or run `claude setup-token` and set "
            f"{host_claude_session.CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR} for the server.",
        )
    try:
        renewal = host_claude_session.ensure_host_session_fresh(path)
    except host_claude_session.HostSessionLockUnavailableError as error:
        return CheckResult(
            name,
            False,
            f"Host Claude session at {path}: {host_claude_session.describe_lock_unavailable(error)}",
        )
    except host_claude_session.HostSessionNotRenewableError as error:
        return CheckResult(
            name,
            False,
            f"Host Claude session at {path}: {host_claude_session.describe_not_renewable(error)}",
        )
    if renewal.expiry is None:
        return CheckResult(
            name,
            True,
            f"Host Claude credentials present at {path}; no readable expiry -- it "
            "is passed to nodes as-is.",
        )
    remaining_minutes = int(renewal.expiry.remaining_seconds // 60)
    if renewal.status == "renewed":
        return CheckResult(
            name,
            True,
            f"Host Claude session at {path} was close to expiry: renewed on the host, "
            f"{remaining_minutes} min left.",
        )
    if renewal.status == "unrenewed":
        return CheckResult(
            name,
            True,
            f"Host Claude session at {path} has {remaining_minutes} min left, inside the "
            f"renewal window; {renewal.explanation}.",
        )
    window_minutes = host_claude_session.minimum_remaining_seconds() // 60
    return CheckResult(
        name,
        True,
        f"Host Claude session at {path} has {remaining_minutes} min left, outside the "
        f"renewal window ({window_minutes} min); a node would not renew.",
    )


def _stale_supervision_skill(workspace: Path, entries: list) -> str | None:
    """REQ-CLI-035: why the supervision skill, when one exists, no longer matches the catalog.

    ``None`` when there is no supervision skill or its fingerprint equals the live one. The
    fingerprint is of the supervision pipeline's own catalog entry, so a catalog change
    elsewhere never makes it stale; a file left after its pipeline left the catalog does.
    """
    destination = supervision_skill_path(workspace)
    if not destination.is_file():
        return None
    recorded = fingerprint_in_skill(destination.read_text(encoding="utf-8"))
    live = supervision_fingerprint(entries)
    if recorded is not None and recorded == live:
        return None
    return (
        f"Supervision skill {destination} is stale: its fingerprint is "
        f"{recorded[:12] if recorded else 'none'} but the live one is "
        f"{live[:12] if live else 'none (the supervision pipeline is not in the catalog)'}. "
        "Run `artalized skill generate` to rewrite it."
    )


async def _check_agent_skill(client: _ConnectableClient, cwd: Path) -> CheckResult:
    """REQ-CLI-032 AC-003: the generated assistant skill still matches the live catalog.

    The skill is optional, so a project that never generated one passes. A skill that exists
    fails when the fingerprint it carries differs from the fingerprint of the catalog the
    server reports now, or when it carries none (it was edited or is not a generated file).
    """
    name = "agent-skill"
    if client.status != ConnectionStatus.CONNECTED or not hasattr(client, "request"):
        return CheckResult(name, True, "Assistant skill not compared: the server is not reachable.")
    try:
        catalog = await fetch_project_catalog(
            client,  # type: ignore[arg-type]  # a connected ServerClient also answers requests
            cwd,
            gather_invocation_context().get("repo_root"),
        )
    except (CatalogReadError, NotConnectedError, TimeoutError) as exc:
        return CheckResult(
            name, False, f"Assistant skill not compared: the catalog could not be read ({exc})."
        )
    if catalog.workspace is None:
        return CheckResult(
            name, True, "Assistant skill not compared: this is not a registered project."
        )
    destination = skill_path(Path(catalog.workspace))
    if not destination.is_file():
        return CheckResult(
            name,
            True,
            f"No assistant skill at {destination}; `artalized skill generate` writes one.",
        )
    recorded = fingerprint_in_skill(destination.read_text(encoding="utf-8"))
    live = catalog_fingerprint(catalog.entries)
    if recorded == live:
        supervision_problem = _stale_supervision_skill(Path(catalog.workspace), catalog.entries)
        if supervision_problem is not None:
            return CheckResult(name, False, supervision_problem)
        return CheckResult(
            name, True, f"Assistant skill {destination} matches the live pipeline catalog."
        )
    found = recorded[:12] if recorded else "none"
    return CheckResult(
        name,
        False,
        f"Assistant skill {destination} is stale: its catalog fingerprint is {found} but the live "
        f"catalog is {live[:12]}. Run `artalized skill generate` to rewrite it.",
    )


def _check_sandbox(os_release: Path = DEFAULT_OS_RELEASE, cwd: Path | None = None) -> CheckResult:
    """Report whether the extension sandbox is usable, with the same remedy the installer
    prints, and which memory limit steps get. Needs no server and no workspace."""
    prerequisite = check_sandbox_prerequisite(os_release=os_release, refresh=True)
    if prerequisite.usable:
        return CheckResult(
            "sandbox",
            True,
            "Extension sandbox is usable (bubblewrap + unprivileged user namespaces).\n"
            + check_memory_limit(cwd).describe(),
        )
    return CheckResult("sandbox", False, prerequisite.hint)


def _check_system_python(os_release: Path = DEFAULT_OS_RELEASE) -> CheckResult:
    """Report whether script files find a `python3` in the sandbox, with the remedy the
    installer prints. Needs no server and no workspace."""
    prerequisite = check_python_prerequisite(os_release=os_release)
    detail = (
        prerequisite.hint
        if prerequisite.path is None
        else f"Steps written in Python run on {prerequisite.path}."
    )
    return CheckResult("system-python", prerequisite.path is not None, detail)


async def run_checks(
    config: Config,
    client: _ConnectableClient,
    *,
    cwd: Path,
    artalized_root: Path | None = None,
    fix: bool = False,
    service_manager_factory: ServiceManagerFactory = build_service_manager,
) -> list[CheckResult]:
    """Run every doctor check and return the results in AC order (AC-001..AC-004)."""
    # The target workspace is the nearest ``.artalized/``-bearing ancestor of cwd
    # (falling back to cwd itself so a not-yet-deployed target still classifies as
    # `missing` rather than raising). The pack source root (`artalized_root`) is
    # resolved the same way: see task-01.md Rationale for why the two are the same
    # location for every topology `artalized doctor` needs to work against today.
    workspace_root = _resolve_workspace_root(cwd)
    running_version = _running_artalized_version()

    reachability = await _check_server_reachability(client, config)
    port_match = _check_server_url_matches_running_port(config, cwd)
    sandbox = _check_sandbox(cwd=cwd)
    system_python = _check_system_python()
    deployment = _check_deployment_state(workspace_root, running_version)
    packs = _check_declared_vs_installed_packs(workspace_root, workspace_root)
    pack_build_identity = _check_pack_build_identity(workspace_root)
    pack_requires = _check_pack_requires(workspace_root)
    overlays = _check_pipeline_overlays(workspace_root)

    pack_source = _check_pack_source(artalized_root)
    personal_source = _check_personal_pack_source(workspace_root)
    personal_shadowing = _check_personal_pack_shadowing(workspace_root)

    stale_server = _check_stale_server(cwd)
    service_environment = _check_service_environment(
        workspace_root, service_manager_factory, local_state_db_path(cwd)
    )

    auth_checks = [
        _check_engine_oauth_session(workspace_root),
        _check_pack_oauth_grant(workspace_root, cwd),
        _check_host_credential(),
        _check_project_ignore_mode(cwd, fix=fix),
        _check_config_root(cwd),
    ]

    agent_skill = await _check_agent_skill(client, cwd)

    return [
        reachability,
        port_match,
        sandbox,
        system_python,
        deployment,
        packs,
        *pack_build_identity,
        *pack_requires,
        *overlays,
        pack_source,
        personal_source,
        personal_shadowing,
        stale_server,
        *service_environment,
        *auth_checks,
        agent_skill,
    ]


def _running_artalized_version() -> str:
    """Return the version string backing ``artalized --version``.

    Imports ``artalized_cli.app`` lazily: ``doctor`` is itself only imported from
    within ``app.main()``, so ``app`` is already fully loaded by the time this
    runs — this is a dict lookup, not a fresh import — and it keeps this module
    free of an import-time dependency on the ``app`` module for
    anyone importing ``doctor`` directly (e.g. unit tests).
    """
    from artalized_cli.app import _VERSION

    return _VERSION


def _format_report(results: list[CheckResult]) -> str:
    lines = []
    for result in results:
        status = "PASS" if result.passed else "FAIL"
        first_line, *continuation_lines = result.detail.split("\n")
        lines.append(f"{status}: {first_line}")
        lines.extend(f"      {line}" if line else "" for line in continuation_lines)
    return "\n".join(lines)


async def _orchestrate(
    config: Config,
    client: _ConnectableClient,
    *,
    stdout: TextIO,
    stderr: TextIO,
    cwd: Path,
    artalized_root: Path | None = None,
    fix: bool = False,
    service_manager_factory: ServiceManagerFactory = build_service_manager,
) -> int:
    try:
        results = await run_checks(
            config,
            client,
            cwd=cwd,
            artalized_root=artalized_root,
            fix=fix,
            service_manager_factory=service_manager_factory,
        )
    finally:
        await client.disconnect()

    print(_format_report(results), file=stdout)

    if all(result.passed for result in results):
        return EXIT_OK
    return EXIT_RUNTIME


def _default_client_factory(config: Config) -> _ConnectableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    cwd: Path | None = None,
    service_manager_factory: ServiceManagerFactory = build_service_manager,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    factory = client_factory or _default_client_factory
    client = factory(config)
    resolved_cwd = cwd if cwd is not None else Path.cwd()
    return asyncio.run(
        _orchestrate(
            config,
            client,
            stdout=stdout,
            stderr=stderr,
            cwd=resolved_cwd,
            artalized_root=getattr(args, "artalized_root", None),
            fix=getattr(args, "fix", False),
            service_manager_factory=service_manager_factory,
        )
    )

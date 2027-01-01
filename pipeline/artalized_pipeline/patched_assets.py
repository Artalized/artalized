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

"""Run-scoped patched copy of a failed node's own assets (REQ-PIPELINE-097).

ADR 0008 (pack self-repair) lets a repair write a patched copy of a failing
node's script or prompt file, ``context.md``, ``contract.json`` or one of its
helper scripts (REQ-PIPELINE-099) and have the engine re-run the node from it. The copy lives under
``<config_root>/runs/<run_id>/patched/<node_id>/`` -- never in the installed
pack and never in the work tree -- and shadows the installed asset for every
use of that node within the run.

A helper script is a file directly under the ``scripts/`` directory of the pack
the node's ``script:`` address names, or directly under its ``scripts/shared/``
directory (REQ-PIPELINE-100), which the node's script runs through the pack root
variable (``"$ARTALIZED_PACK_ROOT"/scripts/<file>`` or
``"$ARTALIZED_PACK_ROOT"/scripts/shared/<file>``). A generated wrapper node keeps
its real logic in such a helper. A helper is identified by its pack-relative
path; the patched copy stays flat and carries it under its bare file name.

This module owns four things and nothing else:

- where the copy lives and what it may contain (an allowlist, so a copy that
  carries any other path is refused before anything runs);
- how a node's helper scripts are found, deterministically, from the installed
  script's text;
- the run-scoped overlay that makes the resolvers prefer the copy while a node
  executes or has its outputs validated, including the shadow pack root that
  puts a patched helper where the installed one would have been found;
- the reference recorded on the node run so the substitution is never
  invisible.

The overlay is deliberately ambient (a context variable) rather than an
argument: ``node_artifact`` and ``contract_file_path`` are called from many
places that have no run to name, so threading a copy through every caller would
touch each of them. The contract is that only the engine's own execute,
validate and re-run steps enter the overlay (``runner.execute_node`` and the
engine's output validation), and a resolver consults it only through the
``overlay_*`` accessors below.

It is a leaf module: the resolvers in ``runner``, ``contract`` and ``binding``
import it, so it imports none of them.
"""

import contextlib
import contextvars
import json
import re
import shutil
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from pathlib import Path

from .config_root import config_root
from .import_scan import ImportScan, scan_imported_modules
from .models import PipelineNode
from .pack_resolution import (
    current_generated_pack_keys,
    resolve_pack_address,
    resolve_pack_root,
    resolve_prompt_file,
    split_pack_address,
)

PATCHED_DIRECTORY_NAME = "patched"
PATCHED_ROOT_DIRECTORY_NAME = "patched-root"
PATCHED_KEYS_DIRECTORY_NAME = "patched-keys"
PACK_SCRIPTS_DIRECTORY_NAME = "scripts"
PACK_SHARED_SCRIPTS_DIRECTORY_NAME = "shared"
REPAIR_DIRECTORY_NAME = "repair"
REPAIR_EVIDENCE_DIRECTORY_NAME = "repair-evidence"
REPAIR_FINDINGS_DIRECTORY_NAME = "repair-findings"
PATCHABLE_CONTEXT_FILENAME = "context.md"
PATCHABLE_CONTRACT_FILENAME = "contract.json"


class ShadowPackRootUnavailable(Exception):
    """The shadow pack root a patched helper is found through could not be built."""

    def __init__(self, node_id: str, cause: OSError) -> None:
        self.node_id = node_id
        super().__init__(
            f"patched re-run of node '{node_id}' cannot start: the shadow pack root for its "
            f"patched helper could not be built: {cause}"
        )


class PatchedCopyRefused(Exception):
    """A patched copy carries a path the failed node is not allowed to replace."""

    def __init__(self, node_id: str, refused_path: str) -> None:
        self.node_id = node_id
        self.refused_path = refused_path
        super().__init__(
            f"patched copy for node '{node_id}' refused: '{refused_path}' is not the "
            "node's own script or prompt file, context.md, contract.json or a helper script it runs"
        )


@dataclass(frozen=True)
class PatchedCopy:
    """A validated patched copy of one node's assets.

    ``directory`` is the run-scoped location; ``replaced_files`` are the file
    names it carries (all allowlisted). The three optional paths name the file
    that replaces each asset kind, or ``None`` when the copy leaves it alone;
    ``own_file`` replaces the file the node names itself (:func:`installed_own_file`).
    ``helpers`` are the carried files that are helper scripts of the node, by
    file name; ``helper_pack_paths`` pairs each with the pack-relative path it
    is found at (``scripts/<file>`` or ``scripts/shared/<file>``).
    ``shadow_pack_root`` is the pack root the node's script is given instead of
    the installed one while the node runs; it is ``None`` until the overlay
    builds it and stays ``None`` for a copy that carries no helper.
    ``module_pack_paths`` are the pack-relative paths of the pack-local Python
    modules the node's script imports (REQ-PIPELINE-148), patched or not, and
    ``own_pack_path`` is the script's own pack-relative path, set only when such
    modules exist: the node then runs from that path inside the shadow pack root,
    so its imports resolve to the shadow tree.
    ``skill`` and ``contract`` are the node's own bundle and contract
    references, the keys the resolvers match the overlay against.
    """

    directory: Path
    replaced_files: tuple[str, ...]
    own_file: Path | None
    context: Path | None
    contract_file: Path | None
    skill: str | None
    contract: str | None
    helpers: tuple[str, ...] = ()
    helper_pack_paths: tuple[tuple[str, str], ...] = ()
    shadow_pack_root: Path | None = None
    own_pack_path: str | None = None
    module_pack_paths: tuple[str, ...] = ()

    def reference(self) -> dict[str, object]:
        """Return the JSON-serialisable reference recorded on the node run."""
        return {
            "path": str(self.directory),
            "replaced_files": list(self.replaced_files),
        }


def patched_copy_run_id(run_id: str | None, pipeline_id: str) -> str:
    """Return the run identifier the run-scoped directories are keyed under.

    A run driven without a run id keys its run-scoped files under the pipeline
    id, the same fallback the Agent Watchdog's confidence files use.
    """
    return run_id if run_id is not None else pipeline_id


SUB_RUN_DIRECTORY_NAME = "sub-runs"


def _sub_run_segments(run_id: str, variable_scope: str | None) -> tuple[str, ...]:
    """Return the path segments that scope a nested sub-run's copies under the run.

    A nested pipeline invocation shares its parent's run id and namespaces only
    its variable scope (``<parent scope>/<invocation key>``). A node of the
    child with the same id as a patched node of the parent must not pick the
    parent's copy up, so a sub-run's copies live under ``sub-runs/<scope path>``.
    A top-level run (no scope, or the run id itself) keeps the flat location. A
    node id never contains a hyphen, so ``sub-runs`` cannot collide with one.
    """
    if variable_scope is None or variable_scope == run_id:
        return ()
    relative = variable_scope.removeprefix(run_id)
    segments = [
        "_" if segment in (".", "..") else segment for segment in relative.split("/") if segment
    ]
    return (SUB_RUN_DIRECTORY_NAME, *segments)


def patched_copy_directory(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return the run-scoped directory holding a node's patched copy.

    ``<config_root>/runs/<run_id>/patched/<node_id>/`` for a top-level run; a
    nested sub-run's copies sit under ``patched/sub-runs/<scope path>/<node_id>/``.
    """
    base = config_root(workspace_root) / "runs" / run_id / PATCHED_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), node_id)


def patched_copy_keys_path(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return the file recording the generated-pack keys a node's patched copy was made under.

    ``<config_root>/runs/<run_id>/patched-keys/<node_id>.json``, segmented like
    :func:`patched_copy_directory`. It sits beside the copy, not inside it, because the copy
    directory is validated as holding only the node's own assets.
    """
    base = config_root(workspace_root) / "runs" / run_id / PATCHED_KEYS_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), f"{node_id}.json")


def record_patched_copy_keys(
    workspace_root: Path,
    run_id: str,
    node_id: str,
    variable_scope: str | None,
    keys: Mapping[str, str],
) -> None:
    """Record the generated-pack *keys* a node's patched copy was made under.

    A copy patches the files of the key directory the run resolved, so it applies only
    while the run resolves the same keys. The first record wins.
    """
    path = patched_copy_keys_path(workspace_root, run_id, node_id, variable_scope)
    if keys and not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(dict(keys), sort_keys=True))


def _patched_copy_applies_to_current_keys(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None
) -> bool:
    """Whether the copy was made under the generated-pack keys now in force.

    A copy with no recorded keys is stamped with the keys in force, so the first
    application of a copy made by a repair pipeline fixes the keys it belongs to.
    """
    current = current_generated_pack_keys()
    path = patched_copy_keys_path(workspace_root, run_id, node_id, variable_scope)
    try:
        recorded = json.loads(path.read_text())
    except (OSError, ValueError):
        recorded = None
    if not isinstance(recorded, dict):
        record_patched_copy_keys(workspace_root, run_id, node_id, variable_scope, current)
        return True
    return all(current.get(pack, key) == key for pack, key in recorded.items())


def repair_directory(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return the run-scoped repair worktree of a failed node (REQ-EXTENSION-084).

    ``<config_root>/runs/<run_id>/repair/<node_id>/`` for a top-level run, with
    the same sub-run segmenting as :func:`patched_copy_directory`. The node-repair
    pipeline initialises it as its own git repository; nothing here creates it.
    """
    base = config_root(workspace_root) / "runs" / run_id / REPAIR_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), node_id)


def patched_pack_root_directory(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return the run-scoped shadow pack root of a node whose copy carries a helper.

    ``<config_root>/runs/<run_id>/patched-root/<node_id>/``, segmented like
    :func:`patched_copy_directory`. It is separate from the patched copy because
    that directory is validated as flat and link-free.
    """
    base = config_root(workspace_root) / "runs" / run_id / PATCHED_ROOT_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), node_id)


def repair_evidence_path(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return the file holding a failed node's full failure evidence.

    ``<config_root>/runs/<run_id>/repair-evidence/<node_id>.json``, segmented like
    :func:`patched_copy_directory`. The engine writes it before it starts a repair
    pipeline, so a repair script reads values that exceed the per-variable
    environment ceiling from a file rather than from its inputs.
    """
    base = config_root(workspace_root) / "runs" / run_id / REPAIR_EVIDENCE_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), f"{node_id}.json")


def repair_finding_path(
    workspace_root: Path, run_id: str, node_id: str, variable_scope: str | None = None
) -> Path:
    """Return where the repair finding of a failed node is written.

    ``<config_root>/runs/<run_id>/repair-findings/<node_id>.json``, segmented like
    :func:`patched_copy_directory` for a nested sub-run.
    """
    base = config_root(workspace_root) / "runs" / run_id / REPAIR_FINDINGS_DIRECTORY_NAME
    return base.joinpath(*_sub_run_segments(run_id, variable_scope), f"{node_id}.json")


def prompt_file_names_bundle_asset(node: PipelineNode, file_name: str) -> bool:
    """Whether *node*'s prompt file, called *file_name*, shares its name with a bundle asset.

    A patched copy is flat, so on a node with a bundle or a contract the names
    ``context.md`` and ``contract.json`` stand for the bundle's own assets and a
    prompt file of that name cannot be patched.
    """
    return (
        node.prompt_file is not None
        and (node.skill is not None or node.contract is not None)
        and file_name in (PATCHABLE_CONTEXT_FILENAME, PATCHABLE_CONTRACT_FILENAME)
    )


def installed_own_file(workspace_root: Path, node: PipelineNode) -> Path | None:
    """Return the installed file the node names itself, through ``script:`` or ``prompt_file:``.

    ``None`` for a node with neither address, an inline body, or a ``command:``
    node: none of those has a file a copy may replace. Also ``None`` for a prompt
    file whose name stands for a bundle asset (:func:`prompt_file_names_bundle_asset`).
    """
    resolved: Path | None = None
    try:
        if node.script is not None:
            resolved = resolve_pack_address(workspace_root, node.script)
        elif node.prompt_file is not None:
            resolved = resolve_prompt_file(workspace_root, node.prompt_file)
    except OSError:
        return None
    if resolved is None or not resolved.is_file():
        return None
    return None if prompt_file_names_bundle_asset(node, resolved.name) else resolved


# The spellings the generated wrappers and hand-written scripts use for the
# pack root variable, each followed by ``/scripts/`` and one path segment, or by
# ``/scripts/shared/`` and one path segment.
_HELPER_REFERENCE = re.compile(
    r"""(?:"\$ARTALIZED_PACK_ROOT"|\$ARTALIZED_PACK_ROOT|"\$\{ARTALIZED_PACK_ROOT\}"|"\$\{ARTALIZED_PACK_ROOT\}|\$\{ARTALIZED_PACK_ROOT\})"""
    r"""/scripts/(?P<shared>shared/)?(?P<name>[A-Za-z0-9_][A-Za-z0-9_.+-]*)(?![A-Za-z0-9_.+/-])"""
)


def installed_helper_files(
    workspace_root: Path, node: PipelineNode, scan: ImportScan | None = None
) -> dict[str, Path]:
    """Return the helper files a node's script runs or imports, by pack-relative path.

    A helper is either a regular file directly under the ``scripts/`` directory, or
    directly under ``scripts/shared/``, of the pack the node's ``script:``
    address names, referenced in the *installed* script's text through the pack
    root variable, or a pack-local Python module the script imports, transitively
    and bounded to the pack root (:mod:`import_scan`, REQ-PIPELINE-148), wherever
    in the pack it lies. The key is its pack-relative path, so two helpers sharing
    a file name stay apart. The scan never reads a patched copy, so a patched
    wrapper cannot widen what a copy may carry. A reference to a file that does
    not exist and a link are not helpers. A node with no ``script:`` file (an
    inline body, a ``command:`` node, a workspace-relative script) has none.

    A caller that already holds the node's :func:`installed_import_scan` passes it
    as *scan* so the scan is computed once.
    """
    helpers = dict(_literal_helper_files(workspace_root, node))
    helpers.update(
        (scan if scan is not None else installed_import_scan(workspace_root, node)).modules
    )
    return dict(sorted(helpers.items()))


def installed_script_pack_path(workspace_root: Path, node: PipelineNode) -> str | None:
    """Return the node script's pack-relative path, or ``None`` when it lies outside the pack."""
    pack_root = _installed_pack_root(workspace_root, node)
    script = _installed_script(workspace_root, node)
    if pack_root is None or script is None:
        return None
    try:
        return script.resolve().relative_to(pack_root.resolve()).as_posix()
    except ValueError:
        return None


def installed_import_scan(workspace_root: Path, node: PipelineNode) -> ImportScan:
    """Return the pack-local Python modules the node's installed script imports.

    The roots are the script and every Python helper it names through the pack
    root variable. The script itself is never one of its own modules.
    """
    pack_root = _installed_pack_root(workspace_root, node)
    script = _installed_script(workspace_root, node)
    if pack_root is None or script is None:
        return ImportScan()
    roots = [script, *_literal_helper_files(workspace_root, node).values()]
    scan = scan_imported_modules(roots, pack_root, exempt=[script])
    own = script.resolve()
    modules = {path: found for path, found in scan.modules.items() if found.resolve() != own}
    return ImportScan(modules=modules, not_followed=scan.not_followed)


def _installed_script(workspace_root: Path, node: PipelineNode) -> Path | None:
    """Return the installed script file a ``script:`` node names, or ``None``."""
    if node.script is None:
        return None
    try:
        script = resolve_pack_address(workspace_root, node.script)
    except OSError:
        return None
    return script if script is not None and script.is_file() else None


def _literal_helper_files(workspace_root: Path, node: PipelineNode) -> dict[str, Path]:
    """Return the helpers the installed script names through the pack root variable."""
    pack_root = _installed_pack_root(workspace_root, node)
    script = _installed_script(workspace_root, node)
    if script is None or pack_root is None:
        return {}
    try:
        text = script.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}
    helpers: dict[str, Path] = {}
    for match in _HELPER_REFERENCE.finditer(text):
        relative = _helper_pack_path(match.group("name"), shared=match.group("shared") is not None)
        candidate = pack_root / relative
        # A helper that merely shares the script's file name stays listed so the repair can
        # report the collision; only the script file itself is never its own helper.
        if (
            candidate.is_file()
            and not candidate.is_symlink()
            and candidate.resolve() != script.resolve()
        ):
            helpers[relative] = candidate
    return helpers


def _helper_pack_path(name: str, *, shared: bool) -> str:
    """Return the pack-relative path of a helper file name directly under ``scripts/[shared/]``."""
    directory = (
        f"{PACK_SCRIPTS_DIRECTORY_NAME}/{PACK_SHARED_SCRIPTS_DIRECTORY_NAME}"
        if shared
        else PACK_SCRIPTS_DIRECTORY_NAME
    )
    return f"{directory}/{name}"


def _copy_file_names(directory: Path, node_id: str) -> list[str]:
    """Return every file name in the copy, refusing nested paths and links.

    A copy is flat: the allowed assets all sit directly in its directory, so a
    file below a sub-directory, or a link that could point anywhere, is a path
    the node may not replace.
    """
    names: list[str] = []
    for entry in sorted(directory.rglob("*")):
        relative = entry.relative_to(directory)
        if entry.is_symlink() or (not entry.is_dir() and len(relative.parts) > 1):
            raise PatchedCopyRefused(node_id, relative.as_posix())
        if not entry.is_dir():
            names.append(relative.as_posix())
    return names


def patchable_file_names(workspace_root: Path, node: PipelineNode) -> frozenset[str]:
    """Return the file names a patched copy of *node* may carry.

    The node's own script or prompt file, ``context.md``, ``contract.json`` and the
    helper scripts the installed script runs: the same allowlist :func:`find_patched_copy`
    enforces, available before any copy exists (a replay checks its patch up front).
    """
    allowed = {PATCHABLE_CONTEXT_FILENAME, PATCHABLE_CONTRACT_FILENAME}
    own_file = installed_own_file(workspace_root, node)
    if own_file is not None:
        allowed.add(own_file.name)
    allowed |= set(
        _repairable_helper_pack_paths(installed_helper_files(workspace_root, node), allowed)
    )
    return frozenset(allowed)


def find_patched_copy(
    workspace_root: Path,
    run_id: str,
    node: PipelineNode,
    variable_scope: str | None = None,
) -> PatchedCopy | None:
    """Return the node's validated patched copy, or ``None`` when it has none.

    A copy made under other generated-pack keys than the ones now in force counts as none.

    Args:
        workspace_root: Root of the target workspace.
        run_id: The run identifier the run-scoped directory is keyed under.
        node: The failed (or later-executing) pipeline node.
        variable_scope: The executing pipeline's variable scope; it keeps a
            nested sub-run's copies apart from its parent's.

    Raises:
        PatchedCopyRefused: when the copy carries any path other than the
            node's own script or prompt file, ``context.md``, ``contract.json`` or
            one of the helper scripts that script runs.
    """
    directory = patched_copy_directory(workspace_root, run_id, node.id, variable_scope)
    if not directory.is_dir():
        return None
    file_names = _copy_file_names(directory, node.id)
    if not file_names:
        return None
    if not _patched_copy_applies_to_current_keys(workspace_root, run_id, node.id, variable_scope):
        return None
    own_file = installed_own_file(workspace_root, node)
    allowed = {PATCHABLE_CONTEXT_FILENAME, PATCHABLE_CONTRACT_FILENAME}
    if own_file is not None:
        allowed.add(own_file.name)
    import_scan = installed_import_scan(workspace_root, node)
    helper_pack_paths = _repairable_helper_pack_paths(
        installed_helper_files(workspace_root, node, import_scan), allowed
    )
    helper_names = set(helper_pack_paths)
    allowed |= helper_names
    module_pack_paths = tuple(import_scan.modules)
    for name in file_names:
        if name not in allowed:
            raise PatchedCopyRefused(node.id, name)

    def _path_for(name: str | None) -> Path | None:
        return directory / name if name is not None and name in file_names else None

    return PatchedCopy(
        directory=directory,
        replaced_files=tuple(file_names),
        own_file=_path_for(own_file.name if own_file is not None else None),
        context=_path_for(PATCHABLE_CONTEXT_FILENAME),
        contract_file=_path_for(PATCHABLE_CONTRACT_FILENAME),
        skill=node.skill,
        contract=node.contract,
        helpers=tuple(name for name in file_names if name in helper_names),
        helper_pack_paths=tuple(
            (name, helper_pack_paths[name]) for name in file_names if name in helper_names
        ),
        own_pack_path=installed_script_pack_path(workspace_root, node)
        if module_pack_paths
        else None,
        module_pack_paths=module_pack_paths,
    )


def _repairable_helper_pack_paths(
    helpers: dict[str, Path], reserved_names: set[str]
) -> dict[str, str]:
    """Map each helper's file name to its pack-relative path, leaving out unrepairable ones.

    The patched copy is flat, so a helper whose file name is also another helper's,
    or the node's script, brief or contract name, cannot be told apart by name and is
    not repairable by a flat copy: it is left out, and a copy carrying that name is
    refused (or, for the script, brief and contract, taken as that asset).
    """
    by_name: dict[str, list[str]] = {}
    for pack_path in helpers:
        by_name.setdefault(pack_path.rsplit("/", 1)[-1], []).append(pack_path)
    return {
        name: pack_paths[0]
        for name, pack_paths in by_name.items()
        if len(pack_paths) == 1 and name not in reserved_names
    }


_active_patched_copy: contextvars.ContextVar[PatchedCopy | None] = contextvars.ContextVar(
    "artalized_active_patched_copy", default=None
)


@contextlib.contextmanager
def patched_copy_overlay(copy: PatchedCopy | None) -> Iterator[None]:
    """Make the resolvers prefer *copy* for the duration of the block."""
    token = _active_patched_copy.set(copy)
    try:
        yield
    finally:
        _active_patched_copy.reset(token)


@contextlib.contextmanager
def node_patched_copy_overlay(
    workspace_root: Path,
    run_id: str,
    node: PipelineNode,
    variable_scope: str | None = None,
    *,
    with_shadow_pack_root: bool = True,
) -> Iterator[None]:
    """Overlay the node's patched copy, if it has one, for the duration of the block.

    A copy that carries a helper script also gets its shadow pack root built
    here, once per execution, so the script finds the patched helper where it
    would have found the installed one. Output validation reads only contract and
    bundle assets, so it passes ``with_shadow_pack_root=False`` and never touches
    the root.
    """
    copy = find_patched_copy(workspace_root, run_id, node, variable_scope)
    if copy is not None and _needs_shadow_pack_root(copy) and with_shadow_pack_root:
        try:
            shadow_root = build_shadow_pack_root(
                patched_pack_root_directory(workspace_root, run_id, node.id, variable_scope),
                copy,
                _installed_pack_root(workspace_root, node),
            )
        except OSError as error:
            raise ShadowPackRootUnavailable(node.id, error) from error
        copy = replace(copy, shadow_pack_root=shadow_root)
    with patched_copy_overlay(copy):
        yield


def _needs_shadow_pack_root(copy: PatchedCopy) -> bool:
    """Whether the copy's node runs from a shadow pack tree.

    A patched helper needs one, and so does a patched script of a node that imports
    pack-local modules, whose imports must resolve to the shadow tree (REQ-PIPELINE-148).
    """
    return bool(copy.helpers) or (copy.own_file is not None and copy.own_pack_path is not None)


def _installed_pack_root(workspace_root: Path, node: PipelineNode) -> Path | None:
    """Return the pack root the node's script is given, named by its script address."""
    pack_split = split_pack_address(node.script) if node.script is not None else None
    return resolve_pack_root(workspace_root, pack_split[0]) if pack_split is not None else None


def build_shadow_pack_root(
    shadow_root: Path, copy: PatchedCopy, pack_root: Path | None
) -> Path | None:
    """Build the pack root a patched node runs through, or ``None`` without a pack.

    The tree mirrors the installed pack. Every file the run executes or imports
    is a regular-file copy at its pack-relative path (keeping its mode): each
    patched helper (its patched content), the node's script and every pack-local
    module it imports (REQ-PIPELINE-148), so a ``sys.path`` entry a module derives
    from ``Path(__file__).resolve()`` lands in the shadow tree and not in the
    installed pack. A directory that holds such a file is a real directory; every
    other entry of the pack is linked, so the unpatched files a helper's own imports
    reach keep resolving. The installed pack is only read, never written. A root
    whose files are byte-identical to what it would be built from is reused, because
    every execution of the node in the run (a fan-out instance, a loop iteration,
    the output validation) enters here and a running sibling must never have its
    root deleted; a root that is stale is rebuilt, so a later patch is never served
    from an old one.
    """
    if pack_root is None:
        return None
    sources = _shadow_file_sources(copy, pack_root)
    if _shadow_root_is_current(shadow_root, sources):
        return shadow_root
    shutil.rmtree(shadow_root, ignore_errors=True)
    shadow_root.mkdir(parents=True)
    _mirror_directory(shadow_root, pack_root, "", sources)
    return shadow_root


def _shadow_file_sources(copy: PatchedCopy, pack_root: Path) -> dict[str, Path]:
    """Map each pack-relative file the shadow tree holds as a copy to the file it is copied from."""
    sources: dict[str, Path] = {}
    if copy.own_pack_path is not None:
        patched_script = copy.own_file
        sources[copy.own_pack_path] = (
            patched_script if patched_script is not None else pack_root / copy.own_pack_path
        )
        for module_path in copy.module_pack_paths:
            sources[module_path] = pack_root / module_path
    for name, pack_path in copy.helper_pack_paths:
        sources[pack_path] = copy.directory / name
    return sources


def _mirror_directory(
    shadow_directory: Path,
    installed_directory: Path,
    pack_relative: str,
    sources: dict[str, Path],
) -> None:
    """Fill *shadow_directory* with copies of the sourced files and links to everything else."""
    for entry in sorted(installed_directory.iterdir()):
        relative = f"{pack_relative}{entry.name}"
        if relative in sources:
            shutil.copy2(sources[relative], shadow_directory / entry.name)
        elif any(path.startswith(f"{relative}/") for path in sources):
            (shadow_directory / entry.name).mkdir()
            _mirror_directory(shadow_directory / entry.name, entry, f"{relative}/", sources)
        else:
            (shadow_directory / entry.name).symlink_to(entry.resolve())


def overlay_script_path() -> Path | None:
    """Return the node script's path inside the shadow pack root, or ``None``.

    Set only for a node that imports pack-local modules (REQ-PIPELINE-148): its
    script then runs from its own pack-relative location in the shadow tree.
    """
    active = _active_patched_copy.get()
    if active is None or active.shadow_pack_root is None or active.own_pack_path is None:
        return None
    return active.shadow_pack_root / active.own_pack_path


def overlay_own_file_path() -> Path | None:
    """Return the patched script or prompt file in force, or ``None``."""
    active = _active_patched_copy.get()
    return active.own_file if active is not None else None


def _shadow_root_is_current(shadow_root: Path, sources: dict[str, Path]) -> bool:
    """Whether *shadow_root* already holds exactly the files it would be built with."""
    for pack_path, source in sources.items():
        built = shadow_root / pack_path
        if not built.is_file() or built.is_symlink():
            return False
        if built.read_bytes() != source.read_bytes():
            return False
    return bool(sources)


def overlay_pack_root() -> Path | None:
    """Return the shadow pack root in force, or ``None`` when no helper is patched."""
    active = _active_patched_copy.get()
    return active.shadow_pack_root if active is not None else None


def overlay_read_grants() -> tuple[Path, ...]:
    """Return the sandbox read grant the patched script or helper needs, or none.

    The run-scoped directories sit under the config root; when the config root
    is outside the workspace the sandbox cannot read them without a grant. A
    patched helper needs the shadow pack root as well.
    """
    active = _active_patched_copy.get()
    if active is None:
        return ()
    grants: list[Path] = []
    if active.own_file is not None:
        grants.append(active.directory)
    if active.shadow_pack_root is not None:
        grants.extend((active.directory, active.shadow_pack_root))
    return tuple(dict.fromkeys(grants))


def overlay_bundle_file(reference: str, filename: str) -> Path | None:
    """Return the patched file for a bundle asset of the node in force, or ``None``."""
    active = _active_patched_copy.get()
    if active is None or active.skill is None or reference != active.skill:
        return None
    if filename == PATCHABLE_CONTEXT_FILENAME:
        return active.context
    if filename == PATCHABLE_CONTRACT_FILENAME:
        return active.contract_file
    return None


def overlay_contract_file(contract_name: str) -> Path | None:
    """Return the patched ``contract.json`` for the node's contract name, or ``None``."""
    active = _active_patched_copy.get()
    if active is None or active.contract is None or contract_name != active.contract:
        return None
    return active.contract_file


def describe_attempted_patch(
    workspace_root: Path,
    run_id: str,
    node: PipelineNode,
    variable_scope: str | None = None,
) -> str | None:
    """Describe the patch a repair attempted for *node*, or ``None`` when it left none.

    REQ-EXTENSION-084 AC-005: the failed node's incident names the patched-copy
    path, the files the copy replaced and the repair finding path, so an
    operator can inspect the attempt. A copy the engine would refuse is still
    described by its path and the refused file, since that is what was attempted.
    """
    directory = patched_copy_directory(workspace_root, run_id, node.id, variable_scope)
    if not directory.is_dir():
        return None
    try:
        copy = find_patched_copy(workspace_root, run_id, node, variable_scope)
    except PatchedCopyRefused as refused:
        files = f"refused file '{refused.refused_path}'"
    else:
        files = ", ".join(copy.replaced_files) if copy is not None else "none"
    finding = repair_finding_path(workspace_root, run_id, node.id, variable_scope)
    finding_state = "written" if finding.is_file() else "not written"
    return (
        f"attempted patch: patched copy at {directory} (replaced files: {files}); "
        f"repair finding {finding_state} at {finding}"
    )

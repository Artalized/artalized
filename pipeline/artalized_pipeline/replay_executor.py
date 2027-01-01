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

"""The replay worker: re-run one recorded node execution, original or patched (REQ-PIPELINE-108).

The server creates the replay run and its comparison row, then spawns this
worker as it spawns `--run-id` workers; the engine never runs a pipeline
without the server. The worker executes only the selected node (never a
downstream node) from the replay snapshot, N times per side for a `sampled`
node and once per side for a `single` one, and records every sample as a
`node_runs` row under the replay run so the normal usage ledger attributes each
sample's tokens and cost to it.

Isolation (D-5): every sample runs in its own scratch environment chosen by the
node's `side_effects`; a patched definition is written only into the scratch
copy's run-scoped patched directory, so the installed pack is never written. The
worker writes rows only under the replay run id and never touches the source
run's rows. HITL questions the node asks are answered from the replies recorded
in the source execution, in order; a sample that asks for more ends as
`hitl_diverged`.
"""

import difflib
import json
import os
import signal
import sqlite3
import stat
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from artalized_pipeline import runner
from artalized_pipeline.config_root import config_root
from artalized_pipeline.engine import (
    NodeHistoryStamper,
    _has_structured_params,
    branch_keys_for_agent_router_node,
    resolve_expression,
    validate_pipeline_startup,
)
from artalized_pipeline.engine_config import load_engine_config
from artalized_pipeline.generated_pack_runs import recorded_generated_pack_scope
from artalized_pipeline.history_blobs import blob_root_for, load
from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.identity import IdentityStore, NodeRunStatus
from artalized_pipeline.model_mapping import load_model_mapping
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode, SideEffects
from artalized_pipeline.pack_resolution import (
    BUILDS_DIRECTORY,
    GENERATED_PACK_NAMESPACE_SEGMENTS,
    authored_pack_source,
    fetched_pack_source,
    list_pack_source_names,
    list_referenced_pack_names,
    pack_of_pipeline_path,
    personal_pack_source,
    platform_pack_source,
    referenced_pack_root,
    resolve_prompt_file,
    split_pack_address,
)
from artalized_pipeline.patched_assets import (
    PatchedCopyRefused,
    find_patched_copy,
    patchable_file_names,
    patched_copy_directory,
    patched_copy_run_id,
    prompt_file_names_bundle_asset,
)
from artalized_pipeline.replay_environment import (
    ReplayEnvironment,
    external_environment,
    none_environment,
    serving_for_route,
    workspace_environment,
)
from artalized_pipeline.replay_fidelity import (
    NOT_REPRODUCED,
    PART_SESSION_TRANSCRIPT,
    PART_WORKSPACE,
    ROUTE_MOCK,
    FidelityReport,
)
from artalized_pipeline.replay_preflight import ReplayPlan, ReplayRefused, preflight
from artalized_pipeline.replay_snapshot import PART_PRESENT
from artalized_pipeline.replay_store import (
    complete_comparison,
    find_comparison_id,
    mark_running,
    record_sample,
)
from artalized_pipeline.sample_statistics import spread_block
from artalized_pipeline.state import SQLiteStateStore

__all__ = [
    "ReplayPatch",
    "ReplayResult",
    "ReplayWorkerError",
    "compute_replay_definition_hashes",
    "parse_patch",
    "replay_upstream_input",
    "run_replay",
    "write_patch_files",
]

SIDE_A = "a"
SIDE_B = "b"
OUTCOME_COMPLETED = "completed"
OUTCOME_FAILED = "failed"
OUTCOME_HITL_DIVERGED = "hitl_diverged"

_PATCH_KEYS = frozenset({"prompt", "assets"})
_HITL_POLL_SECONDS = 0.05
_PATCH_OVERRIDE_PREFIX = "patched:"
_EXECUTABLE_BITS = stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
_TOKEN_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
)


class ReplayWorkerError(Exception):
    """The replay cannot run for a reason that is not a refusal (a missing row, a hash mismatch)."""


# ---------------------------------------------------------------------------
# Patched definition (D-4)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplayPatch:
    """A patched definition: a replacement prompt and/or replacement pack assets."""

    prompt: str | None = None
    assets: dict[str, str] = field(default_factory=dict)


def parse_patch(text: str) -> ReplayPatch:
    """Parse the patch blob text `{"prompt": ..., "assets": {path: text}}`.

    Raises:
        ReplayRefused: `patch_not_applicable` for anything but that shape.
    """
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as error:
        raise ReplayRefused(
            "patch_not_applicable", f"the patch is not valid JSON: {error}"
        ) from error
    if not isinstance(payload, dict) or not payload or not set(payload) <= _PATCH_KEYS:
        raise ReplayRefused(
            "patch_not_applicable",
            "the patch must be a JSON object with a 'prompt' and/or an 'assets' key",
        )
    prompt = payload.get("prompt")
    assets = payload.get("assets", {})
    if prompt is not None and not isinstance(prompt, str):
        raise ReplayRefused("patch_not_applicable", "the patch 'prompt' must be text")
    if not isinstance(assets, dict) or not all(
        isinstance(path, str) and isinstance(content, str) for path, content in assets.items()
    ):
        raise ReplayRefused(
            "patch_not_applicable", "the patch 'assets' must map a pack-relative path to text"
        )
    return ReplayPatch(prompt=prompt, assets=dict(assets))


def _unpatchable_prompt_file(workspace_root: Path, node: PipelineNode) -> Path | None:
    """The node's prompt file when its name stands for a bundle asset in a flat patch."""
    if node.prompt_file is None:
        return None
    prompt_path = resolve_prompt_file(workspace_root, node.prompt_file)
    if prompt_path is None or not prompt_file_names_bundle_asset(node, prompt_path.name):
        return None
    return prompt_path


def _pack_directories(workspace_root: Path) -> list[tuple[str, Path]]:
    """Every pack directory on disk with its pack name, found without generating a pack.

    A generated pack contributes each key directory its store holds, and a pack with
    builds contributes each build overlay beside its own directory.
    """
    pack_sources = [
        authored_pack_source(workspace_root),
        fetched_pack_source(workspace_root),
        personal_pack_source(),
        platform_pack_source(),
    ]
    directories = [
        (pack_name, source / pack_name)
        for source in pack_sources
        if source is not None
        for pack_name in list_pack_source_names(source)
    ]
    for pack_name in list_referenced_pack_names(workspace_root):
        checkout = referenced_pack_root(workspace_root, pack_name)
        if checkout is not None:
            directories.append((pack_name, checkout))
    generated_store = config_root(workspace_root).joinpath(*GENERATED_PACK_NAMESPACE_SEGMENTS)
    for pack_name in list_pack_source_names(generated_store):
        key_directories = generated_store / pack_name
        directories.extend(
            (pack_name, key_directories / key) for key in list_pack_source_names(key_directories)
        )
    overlays = [
        (pack_name, directory / BUILDS_DIRECTORY / build)
        for pack_name, directory in directories
        for build in list_pack_source_names(directory / BUILDS_DIRECTORY)
    ]
    return directories + overlays


def _names_file(workspace_root: Path, asset_path: str, file_path: Path) -> bool:
    """Whether a patch's *asset_path* names *file_path*, in any spelling.

    An asset is named by its pack address, its workspace-relative path, or its path
    inside the pack that holds *file_path*. That pack is found from *file_path* as
    given, so a link that leads out of its pack still belongs to it.
    """
    target = file_path.resolve()
    pack_address = split_pack_address(asset_path)
    if pack_address is not None:
        relative = Path(*pack_address[1])
        roots = [
            directory
            for pack_name, directory in _pack_directories(workspace_root)
            if pack_name == pack_address[0]
        ]
    else:
        relative = Path(asset_path)
        ancestors = {parent.resolve() for parent in (*file_path.parents, *target.parents)}
        roots = [
            workspace_root,
            *(
                directory
                for _, directory in _pack_directories(workspace_root)
                if directory.resolve() in ancestors
            ),
        ]
    return any((root / relative).resolve() == target for root in roots)


def _validate_patch(workspace_root: Path, node: PipelineNode, patch: ReplayPatch) -> None:
    """Refuse a patch naming something the node may not replace."""
    unpatchable_prompt_file = _unpatchable_prompt_file(workspace_root, node)
    if unpatchable_prompt_file is not None and (
        patch.prompt is not None
        or any(
            _names_file(workspace_root, asset_path, unpatchable_prompt_file)
            for asset_path in patch.assets
        )
    ):
        raise ReplayRefused(
            "patch_not_applicable",
            f"the prompt_file '{node.prompt_file}' of node '{node.id}' cannot be patched: its file "
            "name stands for the contract bundle's own asset; rename the prompt file to patch it",
        )
    if patch.prompt is not None and node.prompt is None:
        asset = "prompt_file" if node.prompt_file else "context.md"
        raise ReplayRefused(
            "patch_not_applicable",
            f"node '{node.id}' has no inline prompt to patch; patch its {asset} asset instead",
        )
    allowed = patchable_file_names(workspace_root, node)
    seen: dict[str, str] = {}
    for asset_path in patch.assets:
        name = asset_path.rsplit("/", 1)[-1]
        if name not in allowed:
            raise ReplayRefused(
                "patch_not_applicable",
                f"'{asset_path}' is not the script, prompt_file, context.md, contract.json or a helper script "
                f"of node '{node.id}'",
            )
        if name in seen:
            raise ReplayRefused(
                "patch_not_applicable",
                f"'{asset_path}' and '{seen[name]}' have the same file name; a patch is flat",
            )
        seen[name] = asset_path


def write_patch_files(patch: ReplayPatch, directory: Path) -> dict[str, Path]:
    """Write the patch's assets flat into *directory*; return each asset path's written file."""
    directory.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}
    for asset_path, content in patch.assets.items():
        target = directory / asset_path.rsplit("/", 1)[-1]
        target.write_text(content, encoding="utf-8")
        if content.startswith("#!"):
            # The engine runs a node's script file directly, so a patched script that names
            # its interpreter must stay executable like the installed one it replaces.
            target.chmod(target.stat().st_mode | _EXECUTABLE_BITS)
        written[asset_path] = target
    return written


def _node_with_patch(node: PipelineNode, patch: ReplayPatch | None) -> PipelineNode:
    return replace(node, prompt=patch.prompt) if patch is not None and patch.prompt else node


def _hash_overrides(written: dict[str, Path]) -> dict[str, Path]:
    return {f"{_PATCH_OVERRIDE_PREFIX}{asset_path}": path for asset_path, path in written.items()}


def compute_replay_definition_hashes(
    workspace_root: Path,
    pipeline_path: Path,
    config: PipelineConfig,
    node: PipelineNode,
    patch: ReplayPatch | None,
    scratch_directory: Path,
    replay_run_id: str = "replay",
) -> tuple[str, str]:
    """Return `(definition_hash_a, definition_hash_b)` of a replay.

    Side A is the installed definition. Side B is the same hash with the patch's
    prompt in the node and the patch's assets folded in by their bytes
    (`compute_definition_hash` over the overlay assets), or the same as A without
    a patch. The server computes both before launch; the worker recomputes B and
    asserts they agree. The patch assets are written into *scratch_directory*.

    Raises:
        ReplayRefused: `patch_not_applicable` when the patch names something *node* may not replace.
    """
    stamper = NodeHistoryStamper(
        config,
        workspace_root,
        pack_of_pipeline_path(workspace_root, pipeline_path),
        config.id,
        replay_run_id,
        replay_run_id,
    )
    hash_a = stamper.definition_hash(node)
    hash_b = hash_a
    if patch is not None:
        _validate_patch(workspace_root, node, patch)
        written = write_patch_files(patch, scratch_directory)
        hash_b = stamper.definition_hash(_node_with_patch(node, patch), _hash_overrides(written))
    return hash_a, hash_b


# ---------------------------------------------------------------------------
# Source execution
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _SourceExecution:
    run_id: str
    node_id: str
    variable_scope: str
    trigger_inputs: dict[str, str]


def _load_source_execution(conn: sqlite3.Connection, source_node_run_id: str) -> _SourceExecution:
    row = conn.execute(
        "SELECT n.run_id, COALESCE(n.short_id, n.node_id), n.variable_scope, r.trigger_metadata "
        "FROM node_runs n JOIN runs r ON r.id = n.run_id WHERE n.id = ?",
        (source_node_run_id,),
    ).fetchone()
    if row is None:
        raise ReplayWorkerError(f"source node run '{source_node_run_id}' does not exist")
    trigger_inputs: dict[str, str] = {}
    try:
        parsed = json.loads(row[3]) if row[3] else {}
    except json.JSONDecodeError:
        parsed = {}
    if isinstance(parsed, dict):
        trigger_inputs = {str(key): str(value) for key, value in parsed.items()}
    return _SourceExecution(row[0], row[1], row[2] or row[0], trigger_inputs)


@contextmanager
def _source_run_generated_packs(
    conn: sqlite3.Connection, source_node_run_id: str
) -> Iterator[None]:
    """Resolve generated packs through the keys the source execution's run recorded.

    Never through the workspace's current key, so a replay works after the generator's
    inputs changed or were removed. A missing source resolves nothing here; the replay
    itself reports it.
    """
    row = conn.execute(
        "SELECT run_id FROM node_runs WHERE id = ?", (source_node_run_id,)
    ).fetchone()
    if row is None:
        yield
        return
    with recorded_generated_pack_scope(conn, row[0]):
        yield


def _recorded_hitl_replies(conn: sqlite3.Connection, source_node_run_id: str) -> list[str]:
    """The reply texts the human gave the source execution, in the order they were asked."""
    try:
        rows = conn.execute(
            "SELECT response FROM hitl_items WHERE node_run_id = ? AND status = 'resolved' "
            "ORDER BY turn_index, created_at, rowid",
            (source_node_run_id,),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []  # a database without the HITL table recorded no replies
    return [row[0] or "" for row in rows]


def _runtime_variables(config: PipelineConfig, trigger_inputs: dict[str, str]) -> dict[str, str]:
    """The `${pipeline.*}` values the source run resolved, rebuilt as the engine builds them."""
    variables: dict[str, str] = dict(config.variables)
    for input_id, input_config in config.inputs.items():
        if input_config.default is not None:
            variables[input_id] = input_config.default
    for key, value in trigger_inputs.items():
        if key in config.variables or key in config.inputs:
            variables[key] = value
    return variables


def _source_output_resolver(
    conn: sqlite3.Connection, blob_root: Path, source: _SourceExecution
) -> Callable[[str, str], str | None]:
    """Resolve `${nodes.<id>.<key>}` from the source run's variable store, read only."""

    def resolve(node_id: str, key: str) -> str | None:
        row = conn.execute(
            "SELECT value FROM run_variables WHERE run_id = ? AND scope = ? AND key = ?",
            (source.variable_scope, f"nodes.{node_id}.output", key),
        ).fetchone()
        return load(blob_root, row[0]) if row is not None else None

    return resolve


def _resolved_node(
    node: PipelineNode,
    variables: dict[str, str],
    resolver: Callable[[str, str], str | None],
) -> PipelineNode:
    """Resolve the `${...}` expressions of the node's prompt and additional context."""
    prompt = resolve_expression(node.prompt, variables, resolver) if node.prompt else node.prompt
    additional_context = (
        resolve_expression(node.additional_context, variables, resolver)
        if node.additional_context
        else node.additional_context
    )
    unchanged = prompt == node.prompt and additional_context == node.additional_context
    return (
        node if unchanged else replace(node, prompt=prompt, additional_context=additional_context)
    )


# ---------------------------------------------------------------------------
# HITL serving (Q-5)
# ---------------------------------------------------------------------------


def _terminate_node_process(db_path: Path, node_run_id: str) -> None:
    """Stop the node's own subprocess (its pid is recorded on the node run)."""
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute("SELECT pid FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
    finally:
        conn.close()
    pid = row[0] if row is not None else None
    if pid:
        try:
            # Never signal the worker's own process group.
            if os.getpgid(pid) != os.getpgrp():
                os.killpg(os.getpgid(pid), signal.SIGTERM)
            else:
                os.kill(pid, signal.SIGTERM)
        except OSError:
            pass


class _RecordedHitlServer:
    """Answers the sample's HITL questions from the recorded replies while the node runs."""

    def __init__(self, db_path: Path, node_run_id: str, replies: list[str]) -> None:
        self._db_path = db_path
        self._node_run_id = node_run_id
        self._replies = replies
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self.asked = 0
        self.diverged = False

    def __enter__(self) -> "_RecordedHitlServer":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._stop.set()
        self._thread.join()
        self._answer_pending()

    def _serve(self) -> None:
        while not self._stop.is_set():
            self._answer_pending()
            self._stop.wait(_HITL_POLL_SECONDS)

    def _answer_pending(self) -> None:
        conn = sqlite3.connect(str(self._db_path), timeout=30.0)
        try:
            try:
                pending = conn.execute(
                    "SELECT id FROM hitl_items WHERE node_run_id = ? AND status = 'pending' "
                    "ORDER BY turn_index, created_at, rowid",
                    (self._node_run_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                pending = []  # a database without the HITL table has no question to answer
            for (item_id,) in pending:
                recorded = self._replies[self.asked] if self.asked < len(self._replies) else None
                self.asked += 1
                conn.execute(
                    "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? "
                    "WHERE id = ?",
                    (recorded or "", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), item_id),
                )
                if recorded is None:
                    self.diverged = True
            conn.commit()
        finally:
            conn.close()
        if self.diverged:
            _terminate_node_process(self._db_path, self._node_run_id)


# ---------------------------------------------------------------------------
# One sample
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _SampleOutcome:
    side: str
    index: int
    node_run_id: str
    outcome: str
    total_tokens: int | None
    reported_cost: float | None
    duration_seconds: float
    output: str | None
    hitl_asked: int
    workspace_fidelity_status: str
    workspace_fidelity_detail: str


@dataclass(frozen=True)
class _ReplayContext:
    db_path: Path
    workspace_root: Path
    pipeline_path: Path
    replay_run_id: str
    comparison_id: str
    config: PipelineConfig
    plan: ReplayPlan
    base_node: PipelineNode
    patch: ReplayPatch | None
    definition_hashes: dict[str, str]
    recorded_replies: list[str]
    runtime_variables: dict[str, str]
    source_resolver: Callable[[str, str], str | None]
    scratch_root: Path | None
    pipeline_pack: str | None


@contextmanager
def _process_environment(environment: dict[str, str]) -> Iterator[None]:
    """Run the body with the scratch environment as the process environment."""
    saved = dict(os.environ)
    os.environ.update(environment)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


@contextmanager
def _replay_environment(context: _ReplayContext) -> Iterator[ReplayEnvironment]:
    snapshot = context.plan.snapshot
    commit = snapshot.parts["execution_root_commit"].value
    diff = snapshot.parts["workspace_diff"].value
    mode = context.plan.side_effects
    if mode == SideEffects.WORKSPACE:
        manager = workspace_environment(context.workspace_root, commit, diff, context.scratch_root)
    elif mode == SideEffects.EXTERNAL:
        serving = serving_for_route(
            context.plan.external_route or "", context.plan.recorded_tool_results
        )
        manager = external_environment(
            context.workspace_root, commit, diff, serving, context.scratch_root
        )
    else:
        manager = none_environment(context.workspace_root, commit, diff, context.scratch_root)
    with manager as environment:
        yield environment


def _leave_hitl_wait(store: IdentityStore, node_run_id: str) -> None:
    """Return a node run stopped while it waited on a human to `running`, the only way out of the wait."""
    node_run = store.get_node_run(node_run_id)
    if node_run is not None and node_run["status"] == NodeRunStatus.HITL_NEEDED.value:
        store.transition_node_run(node_run_id, NodeRunStatus.RUNNING)


def _sample_tokens_and_cost(
    store: IdentityStore, node_run_id: str
) -> tuple[int | None, float | None]:
    usage = store.aggregate_node_usage(node_run_id)
    reported = [usage[column] for column in _TOKEN_COLUMNS if usage[column] is not None]
    return (sum(reported) if reported else None), usage["reported_cost"]


def _clear_sample_variables(db_path: Path, replay_run_id: str, node_id: str) -> None:
    """Drop the previous sample's input and output variables so no sample reads another's."""
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    try:
        conn.execute(
            "DELETE FROM run_variables WHERE run_id = ? AND scope LIKE ?",
            (replay_run_id, f"nodes.{node_id}.%"),
        )
        conn.commit()
    finally:
        conn.close()


def _write_sample_inputs(
    context: _ReplayContext, node: PipelineNode, inputs: dict[str, str]
) -> None:
    state = SQLiteStateStore(context.db_path)
    state.set_variables(
        context.replay_run_id,
        f"nodes.{node.id}.input",
        [(name, value, "string") for name, value in inputs.items()],
    )


def replay_upstream_input(node: PipelineNode, inputs: dict[str, str]) -> str | None:
    """The stdin an upstream would have piped: the structured inputs, or the single input value."""
    upstream: str | None = None
    if inputs:
        structured = node.type == NodeType.SCRIPT and _has_structured_params(node.input_map)
        upstream = json.dumps(inputs) if structured else next(iter(inputs.values()))
    return upstream


def _install_patch(context: _ReplayContext, environment: ReplayEnvironment) -> None:
    """Write the patch's assets into the scratch copy's run-scoped patched directory."""
    if context.patch is not None and context.patch.assets:
        directory = patched_copy_directory(
            environment.workdir,
            patched_copy_run_id(context.replay_run_id, context.config.id),
            context.base_node.id,
            context.replay_run_id,
        )
        write_patch_files(context.patch, directory)
        try:
            find_patched_copy(
                environment.workdir,
                patched_copy_run_id(context.replay_run_id, context.config.id),
                context.base_node,
                context.replay_run_id,
            )
        except PatchedCopyRefused as refused:
            raise ReplayRefused("patch_not_applicable", str(refused)) from refused


def _run_sample(context: _ReplayContext, side: str, index: int) -> _SampleOutcome:
    store = IdentityStore(context.db_path)
    patched = side == SIDE_B and context.patch is not None
    node = _node_with_patch(context.base_node, context.patch if patched else None)
    node = _resolved_node(node, context.runtime_variables, context.source_resolver)
    inputs = dict(context.plan.snapshot.parts["resolved_inputs"].value or {})
    config = context.config
    mock = context.plan.external_route == ROUTE_MOCK
    if mock:
        config = validate_pipeline_startup(
            context.workspace_root, context.pipeline_path, binding_profile="mock"
        )
    _clear_sample_variables(context.db_path, context.replay_run_id, node.id)
    with _replay_environment(context) as environment:
        if patched:
            _install_patch(context, environment)
        stamper = NodeHistoryStamper(
            config,
            context.workspace_root,
            context.pipeline_pack,
            config.id,
            context.replay_run_id,
            context.replay_run_id,
        )
        fields = stamper.attempt_fields(node, environment.workdir, executes=False)
        fields["definition_hash"] = context.definition_hashes[side]
        node_run = store.create_node_run(
            context.replay_run_id,
            node.id,
            short_id=node.id,
            variable_scope=context.replay_run_id,
            **fields,
        )
        node_run_id = node_run["id"]
        _write_sample_inputs(context, node, inputs)
        engine_config = load_engine_config(context.workspace_root)
        output: str | None = None
        failure: str | None = None
        started = time.monotonic()
        with (
            _process_environment(environment.environment),
            _RecordedHitlServer(
                context.db_path, node_run_id, context.recorded_replies
            ) as hitl_server,
        ):
            try:
                result_text, _session = runner.execute_node(
                    node,
                    config,
                    environment.workdir,
                    load_model_mapping(context.workspace_root),
                    config.id,
                    branch_keys=(
                        branch_keys_for_agent_router_node(config, node.id)
                        if node.type == NodeType.AGENT_ROUTER
                        else None
                    ),
                    run_id=context.replay_run_id,
                    node_run_id=node_run_id,
                    upstream_input=replay_upstream_input(node, inputs),
                    db_path=context.db_path,
                    output_sink={},
                    exec_root=environment.workdir,
                    variable_scope=context.replay_run_id,
                    interpolated_inputs=inputs if node.interpolates_inputs else None,
                    pipeline_pack=context.pipeline_pack,
                    resolved_inputs=inputs,
                    engine_default_cache_ttl=engine_config.default_cache_ttl,
                )
                output = result_text
            except Exception as error:  # a failing sample is data, not a worker failure
                failure = str(error) or type(error).__name__
        duration = time.monotonic() - started
        diverged = hitl_server.diverged
        outcome = (
            OUTCOME_HITL_DIVERGED
            if diverged
            else OUTCOME_FAILED
            if failure is not None
            else OUTCOME_COMPLETED
        )
        if failure is None and not diverged:
            store.transition_node_run(node_run_id, NodeRunStatus.COMPLETED, output=output)
        else:
            _leave_hitl_wait(store, node_run_id)
            store.transition_node_run(
                node_run_id,
                NodeRunStatus.FAILED,
                failure_reason=(
                    "hitl_diverged: the node asked for more replies than the source recorded"
                    if diverged
                    else failure
                ),
            )
        tokens, cost = _sample_tokens_and_cost(store, node_run_id)
        return _SampleOutcome(
            side=side,
            index=index,
            node_run_id=node_run_id,
            outcome=outcome,
            total_tokens=tokens,
            reported_cost=cost,
            duration_seconds=round(duration, 6),
            output=output if outcome == OUTCOME_COMPLETED else None,
            hitl_asked=hitl_server.asked,
            workspace_fidelity_status=environment.workspace_fidelity.status,
            workspace_fidelity_detail=environment.workspace_fidelity.detail,
        )


# ---------------------------------------------------------------------------
# Result
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplayResult:
    """What a finished replay stored on its comparison."""

    comparison_id: str
    status: str
    dispatch: str
    fidelity: dict[str, Any]
    distribution: dict[str, Any] | None
    output_diff: str | None
    samples: tuple[_SampleOutcome, ...]


def _side_distribution(samples: list[_SampleOutcome]) -> dict[str, Any]:
    outcomes: dict[str, int] = {}
    for sample in samples:
        outcomes[sample.outcome] = outcomes.get(sample.outcome, 0) + 1
    return {
        "sample_count": len(samples),
        "total_tokens": spread_block(
            [sample.total_tokens for sample in samples if sample.total_tokens is not None]
        ),
        "duration_seconds": spread_block([sample.duration_seconds for sample in samples]),
        "outcomes": outcomes,
    }


def _output_diff(samples: list[_SampleOutcome]) -> str:
    outputs = {sample.side: sample.output or "" for sample in samples if sample.index == 0}
    return "".join(
        difflib.unified_diff(
            outputs.get(SIDE_A, "").splitlines(keepends=True),
            outputs.get(SIDE_B, "").splitlines(keepends=True),
            fromfile="side_a",
            tofile="side_b",
        )
    )


def _final_fidelity(
    plan: ReplayPlan, samples: list[_SampleOutcome], recorded_reply_count: int
) -> FidelityReport:
    fidelity = plan.fidelity
    degraded = next(
        (sample for sample in samples if sample.workspace_fidelity_status != "exact"), None
    )
    if degraded is not None:
        fidelity = fidelity.with_entry(
            PART_WORKSPACE, degraded.workspace_fidelity_status, degraded.workspace_fidelity_detail
        )
    diverged = [sample for sample in samples if sample.outcome == OUTCOME_HITL_DIVERGED]
    if diverged:
        fidelity = fidelity.with_hitl_diverged(
            max(sample.hitl_asked for sample in diverged), recorded_reply_count
        )
    if plan.snapshot.parts["session_transcript"].state == PART_PRESENT:
        fidelity = fidelity.with_entry(
            PART_SESSION_TRANSCRIPT,
            NOT_REPRODUCED,
            "the source resumed a session; each sample started a fresh session",
        )
    return fidelity


def _finish(
    conn: sqlite3.Connection,
    db_path: Path,
    comparison_id: str,
    *,
    status: str,
    fidelity: dict[str, Any] | None,
    distribution: dict[str, Any] | None,
    output_diff: str | None,
    refusal_reason: str | None = None,
) -> None:
    complete_comparison(
        conn,
        comparison_id,
        status=status,
        fidelity=fidelity,
        distribution=distribution,
        output_diff=output_diff,
        refusal_reason=refusal_reason,
        blob_root=blob_root_for(db_path),
        blob_threshold_bytes=load_history_settings_or_defaults().blob_threshold_bytes,
    )
    conn.commit()


def run_replay(
    db_path: Path,
    replay_run_id: str,
    source_node_run_id: str,
    samples_per_side: int,
    patch_blob_ref: str | None,
    *,
    workspace_root: Path,
    pipeline_path: Path,
    expected_definition_hash_b: str | None = None,
    scratch_root: Path | None = None,
    pack: str | None = None,
) -> ReplayResult:
    """Replay *source_node_run_id* and complete the comparison the server created for the run.

    *samples_per_side* applies to a `sampled` node; a `single` node runs once per
    side. *patch_blob_ref* is the history-blob reference (or inline text) of the
    patch JSON; without it side B re-runs the original definition.
    *expected_definition_hash_b* is the hash the server computed before launch;
    the worker asserts its own recomputation equals it.

    Raises:
        ReplayRefused: the preflight or the patch refuses; the comparison is stamped `refused`.
        ReplayWorkerError: the comparison row or the source is missing, or the hashes disagree.
    """
    db_path = Path(db_path)
    workspace_root = Path(workspace_root)
    blob_root = blob_root_for(db_path)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    try:
        comparison_id = find_comparison_id(conn, replay_run_id)
        if comparison_id is None:
            raise ReplayWorkerError(f"no replay comparison exists for run '{replay_run_id}'")
        mark_running(conn, comparison_id)
        conn.commit()
        try:
            with _source_run_generated_packs(conn, source_node_run_id):
                result = _replay(
                    conn,
                    db_path,
                    blob_root,
                    comparison_id,
                    replay_run_id,
                    source_node_run_id,
                    samples_per_side,
                    patch_blob_ref,
                    workspace_root,
                    Path(pipeline_path),
                    expected_definition_hash_b,
                    scratch_root,
                    pack,
                )
        except ReplayRefused as refusal:
            _finish(
                conn,
                db_path,
                comparison_id,
                status="refused",
                fidelity=None,
                distribution=None,
                output_diff=None,
                refusal_reason=str(refusal),
            )
            raise
        except Exception as error:
            _finish(
                conn,
                db_path,
                comparison_id,
                status="failed",
                fidelity=None,
                distribution=None,
                output_diff=None,
                refusal_reason=f"{type(error).__name__}: {error}",
            )
            raise
    finally:
        conn.close()
    return result


def _replay(
    conn: sqlite3.Connection,
    db_path: Path,
    blob_root: Path,
    comparison_id: str,
    replay_run_id: str,
    source_node_run_id: str,
    samples_per_side: int,
    patch_blob_ref: str | None,
    workspace_root: Path,
    pipeline_path: Path,
    expected_definition_hash_b: str | None,
    scratch_root: Path | None,
    pack: str | None,
) -> ReplayResult:
    source = _load_source_execution(conn, source_node_run_id)
    config = validate_pipeline_startup(workspace_root, pipeline_path)
    node = next((candidate for candidate in config.nodes if candidate.id == source.node_id), None)
    if node is None:
        raise ReplayWorkerError(
            f"node '{source.node_id}' is not in pipeline '{config.id}' as it is installed now"
        )
    plan = preflight(
        conn,
        blob_root,
        source_node_run_id,
        config,
        node,
        workspace_root=workspace_root,
        pipeline_path=pipeline_path,
    )
    patch = parse_patch(load(blob_root, patch_blob_ref)) if patch_blob_ref else None
    hashes = _definition_hashes(
        workspace_root, pipeline_path, config, node, patch, expected_definition_hash_b, scratch_root
    )
    context = _ReplayContext(
        db_path=db_path,
        workspace_root=workspace_root,
        pipeline_path=pipeline_path,
        replay_run_id=replay_run_id,
        comparison_id=comparison_id,
        config=config,
        plan=plan,
        base_node=node,
        patch=patch,
        definition_hashes={SIDE_A: hashes[0], SIDE_B: hashes[1]},
        recorded_replies=_recorded_hitl_replies(conn, source_node_run_id),
        runtime_variables=_runtime_variables(config, source.trigger_inputs),
        source_resolver=_source_output_resolver(conn, blob_root, source),
        scratch_root=scratch_root,
        pipeline_pack=pack_of_pipeline_path(workspace_root, pipeline_path),
    )
    sample_count = samples_per_side if plan.dispatch == "sampled" else 1
    samples: list[_SampleOutcome] = []
    for side in (SIDE_A, SIDE_B):
        for index in range(sample_count):
            sample = _run_sample(context, side, index)
            samples.append(sample)
            record_sample(
                conn,
                comparison_id=comparison_id,
                side=side,
                sample_index=index,
                node_run_id=sample.node_run_id,
                outcome=sample.outcome,
                total_tokens=sample.total_tokens,
                reported_cost=sample.reported_cost,
                duration_seconds=sample.duration_seconds,
                output=sample.output,
                blob_root=blob_root,
                blob_threshold_bytes=load_history_settings_or_defaults().blob_threshold_bytes,
            )
            conn.commit()
    fidelity = _final_fidelity(plan, samples, len(context.recorded_replies)).to_dict()
    distribution = (
        {
            SIDE_A: _side_distribution([s for s in samples if s.side == SIDE_A]),
            SIDE_B: _side_distribution([s for s in samples if s.side == SIDE_B]),
        }
        if plan.dispatch == "sampled"
        else None
    )
    output_diff = _output_diff(samples) if plan.dispatch == "single" else None
    _finish(
        conn,
        db_path,
        comparison_id,
        status="completed",
        fidelity=fidelity,
        distribution=distribution,
        output_diff=output_diff,
    )
    return ReplayResult(
        comparison_id=comparison_id,
        status="completed",
        dispatch=plan.dispatch,
        fidelity=fidelity,
        distribution=distribution,
        output_diff=output_diff,
        samples=tuple(samples),
    )


def _definition_hashes(
    workspace_root: Path,
    pipeline_path: Path,
    config: PipelineConfig,
    node: PipelineNode,
    patch: ReplayPatch | None,
    expected_hash_b: str | None,
    scratch_root: Path | None,
) -> tuple[str, str]:
    parent = scratch_root if scratch_root is not None else workspace_root / ".temp" / "replay"
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="replay-hash-", dir=parent) as scratch:
        hash_a, hash_b = compute_replay_definition_hashes(
            workspace_root, pipeline_path, config, node, patch, Path(scratch)
        )
    if expected_hash_b is not None and expected_hash_b != hash_b:
        raise ReplayWorkerError(
            f"definition hash mismatch: the server computed {expected_hash_b} for the patched "
            f"definition but the worker computed {hash_b}"
        )
    return hash_a, hash_b

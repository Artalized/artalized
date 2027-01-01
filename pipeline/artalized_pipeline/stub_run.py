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

"""Drives a REQ-PIPELINE-071 stubbed run: one real dispatch per enumerated path.

`stub_paths.py` derives WHAT to exercise, statically. This module actually
exercises it: for every :class:`~artalized_pipeline.stub_paths.PathSpec`, it
drives a real `run_pipeline` call with stub dispatch active
(`runner.enable_stub_run`), asserts the path reached its statically-predicted
terminal node, and rolls the per-path outcomes up into one
:class:`StubRunReport` — the CLI (`artalized-engine stub-run`) and the server
API's ``stub_run_pipeline`` handler both render this same report.

Each path runs against its own throwaway, single-use SQLite state file
(deleted immediately after) rather than the workspace's real state store, so
a stubbed run — including one triggered implicitly on every pipeline open —
persists no run or node_run rows and leaves no state behind (AC-013).
"""

import os
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

from .engine import (
    PipelineStartupError,
    _when_gate_skip_sets,
    load_project_config,
    run_pipeline,
    validate_pipeline_startup,
)
from .identity import IdentityStore, RunStatus
from .models import PipelineConfig, PipelineInputType
from .runner import (
    NodeExecutionError,
    StubRunConfig,
    cleanup_run_home_dirs,
    disable_stub_run,
    enable_stub_run,
)
from .state import SQLiteStateStore
from .stub_paths import PathSpec, enumerate_paths, terminal_from_completed
from .stub_paths import mock_bound_skills as _mock_bound_skills

# RAM-backed on Linux. Every state write of a stubbed run waits for the disk otherwise, so on a
# machine with a busy disk the run took several times as long, for a file that is never kept.
_MEMORY_BACKED_ROOT = Path("/dev/shm")


@dataclass(frozen=True)
class PathResult:
    """Outcome of actually driving one enumerated path through the engine."""

    path: PathSpec
    status: str  # "pass" | "fail"
    actual_terminals: tuple[str, ...] = ()
    forced_node_activated: bool = True
    error: str | None = None
    duration_seconds: float = 0.0

    def to_dict(self) -> dict:
        return {
            "path_id": self.path.path_id,
            "forced_node_id": self.path.forced_node_id,
            "forced_value": self.path.forced_value,
            "expected_terminals": list(self.path.expected_terminals),
            "actual_terminals": list(self.actual_terminals),
            "forced_node_activated": self.forced_node_activated,
            "status": self.status,
            "error": self.error,
            "duration_seconds": round(self.duration_seconds, 4),
        }


@dataclass(frozen=True)
class UnreachableBranch:
    """A declared branch/channel no enumerated path's simulation ever fires.

    Reported (AC-006), not treated as a hard failure on its own: the
    pipeline may be perfectly correct and simply have a branch nothing in
    the current graph shape can reach -- surfacing it lets an author decide
    whether that is intentional dead code or a wiring mistake, without the
    rig refusing to run (AC-010).
    """

    node_id: str
    channel: str

    def to_dict(self) -> dict:
        return {"node_id": self.node_id, "channel": self.channel}


@dataclass
class StubRunReport:
    """Full result of a REQ-PIPELINE-071 stubbed run of one pipeline."""

    pipeline_id: str
    pipeline_path: str
    path_results: tuple[PathResult, ...] = field(default_factory=tuple)
    unreachable_branches: tuple[UnreachableBranch, ...] = field(default_factory=tuple)
    non_derivable_fanouts: tuple[str, ...] = field(default_factory=tuple)
    total_duration_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        """True when every enumerated path reached its expected terminal.

        Unreachable branches and non-derivable fan-outs are warnings, not
        gates (AC-010/AC-006): they never flip this to False on their own.
        """
        return all(r.status == "pass" for r in self.path_results)

    @property
    def covered_path_count(self) -> int:
        return sum(1 for r in self.path_results if r.status == "pass")

    def to_dict(self) -> dict:
        return {
            "pipeline_id": self.pipeline_id,
            "pipeline_path": self.pipeline_path,
            "ok": self.ok,
            "path_count": len(self.path_results),
            "covered_path_count": self.covered_path_count,
            "paths": [r.to_dict() for r in self.path_results],
            "unreachable_branches": [b.to_dict() for b in self.unreachable_branches],
            "non_derivable_fanouts": list(self.non_derivable_fanouts),
            "total_duration_seconds": round(self.total_duration_seconds, 4),
        }


def _synthesize_pipeline_inputs(config: PipelineConfig) -> dict[str, str]:
    """Placeholder values for every declared pipeline input with no default.

    A pipeline may declare `inputs:` a real trigger (or a HITL node's
    real dialog answer) supplies at runtime; a stub run's dispatch bypasses
    both (no trigger payload, and an interactive node's real dialog pause is
    itself stubbed out -- see `runner.py::_stub_dispatch_node`), so any
    input with no `default:` would otherwise leave every
    `${pipeline.<input_id>}` reference downstream unresolved regardless of
    the input's declared `source`. Passed as `initial_inputs`, which
    `run_pipeline` documents as overriding the trigger-metadata lookup
    entirely for the run's duration.
    """
    values: dict[str, str] = {}
    for input_id, input_cfg in config.inputs.items():
        if input_cfg.default is not None:
            continue
        if input_cfg.type == PipelineInputType.CHOICE and input_cfg.choices:
            values[input_id] = input_cfg.choices[0]
        elif input_cfg.type == PipelineInputType.NUMBER:
            values[input_id] = "0"
        elif input_cfg.type == PipelineInputType.BOOLEAN:
            values[input_id] = "false"
        else:
            # TEXT, BRANCH, and CHOICE-with-no-declared-choices all fall
            # back to a stable, distinguishable placeholder string.
            values[input_id] = f"stub-{input_id}"
    return values


def _throwaway_state_root() -> str | None:
    """Directory for the single-use state file; None selects the platform's temp directory."""
    usable = _MEMORY_BACKED_ROOT.is_dir() and os.access(_MEMORY_BACKED_ROOT, os.W_OK | os.X_OK)
    return str(_MEMORY_BACKED_ROOT) if usable else None


def _run_one_path(
    config,
    workspace_root: Path,
    pipeline_path: Path,
    path: PathSpec,
    overrides: dict[str, str],
    mock_bound_skills: dict[str, tuple[str, "str | None"]],
    initial_inputs: dict[str, str] | None = None,
    continue_skipped: set[str] | None = None,
) -> PathResult:
    """Drive exactly one enumerated path through a real, ephemeral run_pipeline call."""
    started = time.monotonic()
    with tempfile.TemporaryDirectory(
        prefix="artalized-stub-run-", dir=_throwaway_state_root()
    ) as tmp_dir:
        db_path = Path(tmp_dir) / "stub-state.db"
        store = SQLiteStateStore(db_path)
        store.register_pipeline(config.id, str(workspace_root.resolve()))
        # An activatable `watch` node (one with an incoming edge) hard-requires
        # a real identity_store + run_id regardless of stub mode -- the engine
        # persists its branch-activation record so the node is recognised as
        # active after a restart, which is a real-run concern this stub run
        # does not need, but the requirement is unconditional in run_pipeline.
        # Supplying both here, backed by the SAME throwaway file `store`
        # already points at, satisfies it without touching the real project
        # state: the whole directory is deleted the moment this path's run
        # returns (AC-013 -- no run/node_run rows in the state the UI/server
        # presents, not "no rows are ever written to any file, anywhere").
        identity_store = IdentityStore(db_path)
        branch = identity_store.get_or_create_branch(config.id, "main")
        run = identity_store.create_run(
            pipeline_id=config.id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="stub-run",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        enable_stub_run(
            StubRunConfig(
                branch_overrides=overrides,
                mock_bound_skills=mock_bound_skills,
                mock_bound_pipeline_id=config.id,
            )
        )
        try:
            # `hitl_db_path` -- otherwise None -- is the same file `store`
            # itself points at. Two things need it to be non-None and to
            # match `store`: an interactive node's real MCP config (built
            # from this value regardless of stub mode -- the mock-execution
            # path for a NON-interactive mocked agent still spawns a real
            # MCP server), and the stub dispatcher's own typed-output
            # seeding (`_seed_scripted_agent_output`, mirroring the
            # `scripted` ai_tool's fixture-seeding path), which silently
            # no-ops without a db_path to write into -- an agent node's
            # captured outputs are read back from there
            # (`_collect_mcp_written_outputs`), never from the dispatcher's
            # own return value.
            run_pipeline(
                config.id,
                pipeline_path,
                workspace_root,
                store,
                run_id=run["id"],
                identity_store=identity_store,
                hitl_db_path=db_path,
                initial_inputs=initial_inputs,
            )
        except (NodeExecutionError, PipelineStartupError, RuntimeError) as exc:
            return PathResult(
                path=path,
                status="fail",
                error=str(exc),
                duration_seconds=time.monotonic() - started,
            )
        finally:
            disable_stub_run()
            cleanup_run_home_dirs(run["id"])

        completed_storage_keys = store.get_completed_node_ids(config.id, run_id=run["id"])

    # `get_completed_node_ids` reports storage keys (REQ-PIPELINE-029: a
    # node's persisted key is its declared `uuid:` when present, else its
    # short YAML id) -- stub_paths.py's terminal derivation works entirely
    # in short-id space (`PipelineNode.id`, the space `expected_terminals`
    # is expressed in), so every completed id is translated back before
    # comparison. A no-op for a pipeline whose nodes declare no `uuid:`
    # (short id already IS the storage key), which is why this only ever
    # surfaced against a real uuid-bearing pipeline, not the bare-id
    # fixtures the dispatch/path unit tests use.
    #
    # A fan-out interior node's storage key is additionally branch-qualified
    # (`engine._qualified_storage_key`: `<fanout>.branches.<i>.nodes.<inner>`,
    # nested once per enclosing fan-out) -- the innermost segment after the
    # LAST `.nodes.` is what a bare storage key lookup needs.
    storage_to_short = {(node.uuid if node.uuid else node.id): node.id for node in config.nodes}

    def _to_short_id(storage_key_value: str) -> str:
        if storage_key_value in storage_to_short:
            return storage_to_short[storage_key_value]
        innermost = storage_key_value.rsplit(".nodes.", 1)[-1]
        return storage_to_short.get(innermost, storage_key_value)

    completed = {_to_short_id(key) for key in completed_storage_keys}

    forced_activated = path.forced_node_id in completed if path.forced_node_id else True
    # A `when_false: continue` node is SKIPPED, not COMPLETED, in the real
    # run's node_run ledger, so it never appears in `completed` above even
    # though its consumers ran (with the reference resolving empty) exactly
    # like a completed producer's would. Without seeding it in here, this
    # function's own edge-taken walk (below) never sees the continue node at
    # all, so it can't recognise the edge from ITS producer as taken --
    # wrongly leaving that producer eligible as a terminal. Seeding it into
    # `completed` (mirroring `simulate_terminals`'s own seeding) while
    # excluding it from candidacy via `terminal_ineligible` gives this real
    # run the same "vacuously satisfies any reference, never itself a
    # terminal" treatment the static simulator already applies.
    continue_ids = continue_skipped or set()
    actual_terminals = terminal_from_completed(
        config, completed | continue_ids, terminal_ineligible=continue_ids
    )
    if actual_terminals == path.expected_terminals:
        status, error = "pass", None
    else:
        status = "fail"
        error = (
            f"expected terminal(s) {list(path.expected_terminals)}, actual {list(actual_terminals)}"
        )
    return PathResult(
        path=path,
        status=status,
        actual_terminals=actual_terminals,
        forced_node_activated=forced_activated,
        error=error,
        duration_seconds=time.monotonic() - started,
    )


def _unreachable_branches(path_results: tuple[PathResult, ...]) -> tuple[UnreachableBranch, ...]:
    """A declared branch is unreachable when its own forcing path never activated it.

    Precise, not a heuristic: `_run_one_path` records whether the path's
    forced decision node actually appeared in the real run's completed set,
    so this reports exactly the branches whose OWN node structurally never
    fires in the current graph shape -- e.g. an upstream `when` gate always
    skips it, or nothing ever satisfies its input. A full cross-decision
    reachability analysis (branch A only unreachable in combination with
    some OTHER decision's outcome) is out of scope for the decision-coverage
    path set this module drives (see `stub_paths.py`'s module docstring).
    """
    return tuple(
        UnreachableBranch(node_id=r.path.forced_node_id, channel=r.path.forced_value)
        for r in path_results
        if r.path.forced_node_id and not r.forced_node_activated
    )


def run_stubbed(
    workspace_root: Path,
    pipeline_path: Path,
    *,
    binding_profile: str | None = None,
    nested_branch_overrides: dict[str, str] | None = None,
) -> StubRunReport:
    """Execute a full REQ-PIPELINE-071 stubbed run of one pipeline.

    Enumerates the path set (`stub_paths.enumerate_paths`), drives each path
    through a real, ephemeral `run_pipeline` call with stub dispatch active,
    and rolls the results into one report. Raises `PipelineStartupError`
    when the pipeline itself fails static validation -- that is a
    configuration error the caller should surface exactly like any other
    startup failure, not a per-path stub-run finding.

    `nested_branch_overrides` pins decision nodes that path enumeration cannot
    reach. Enumeration walks only this pipeline's OWN decision nodes, so a
    gate inside a pipeline reached through a `type: pipeline` node is never
    forced and takes stub dispatch's `keys[0]` default -- which for a bounded
    retry region is its `retry` branch, exhausting the region on every path
    regardless of the caller's wiring. Passing the nested gate ids here
    applies them to every path alongside the enumerated force, so an
    orchestration pipeline's own paths can be asserted end to end. It is an
    explicit, per-caller declaration, never a default: an unrecognised node id
    simply never matches anything.
    """
    started = time.monotonic()
    enumeration = enumerate_paths(workspace_root, pipeline_path, binding_profile=binding_profile)
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    mock_bound_skills = _mock_bound_skills(workspace_root, pipeline_path, config.id, config.pack)
    initial_inputs = _synthesize_pipeline_inputs(config)
    project_config = load_project_config(workspace_root)
    _, continue_skipped = _when_gate_skip_sets(config, project_config)

    path_results: list[PathResult] = []
    for path in enumeration.paths:
        overrides = dict(enumeration.fanout_overrides)
        overrides.update(nested_branch_overrides or {})
        if path.forced_node_id:
            overrides[path.forced_node_id] = path.forced_value
        path_results.append(
            _run_one_path(
                config,
                workspace_root,
                pipeline_path,
                path,
                overrides,
                mock_bound_skills,
                initial_inputs,
                continue_skipped,
            )
        )

    return StubRunReport(
        pipeline_id=config.id,
        pipeline_path=str(pipeline_path),
        path_results=tuple(path_results),
        unreachable_branches=_unreachable_branches(tuple(path_results)),
        non_derivable_fanouts=enumeration.non_derivable_fanouts,
        total_duration_seconds=time.monotonic() - started,
    )

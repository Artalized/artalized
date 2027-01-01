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

"""Headless engine-runtime e2e test harness for the pipeline engine.

This module is the reusable driver behind the ``e2e_harness`` pytest fixture
(see ``tests/conftest.py``). It builds a throwaway workspace, registers a
pipeline, and runs it start-to-completion through the real ``run_pipeline``
engine entry point with **no server attached** and **no monkeypatching**:

- Agent/logic outputs come from the first-class ``scripted`` ai_tool
  (``artalized_pipeline.runner.ScriptedFixture``) via the real runner/binding path.
- Interactive (HITL) script nodes are answered in declared order by an
  in-process resolver thread (:class:`ScriptedHitlResolver`) that drains the
  ``hitl_items`` table the same way a human supervisor would — replacing the
  per-test raw-SQLite background-thread boilerplate.

The harness drives any pipeline (inline fixture or shipped pack YAML). It
exposes run-status and per-node output/status assertion helpers backed by the
real :class:`~artalized_pipeline.state.SQLiteStateStore`.
"""

import threading
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.run_launcher import (
    ensure_server_pipelines_table,
    register_server_pipeline,
)
from artalized_pipeline.runner import (
    ScriptedFixture,
    clear_scripted_fixture,
    register_scripted_fixture,
)
from artalized_pipeline.state import SQLiteStateStore

# Poll fast so HITL turns resolve promptly under test; the engine's own dialog
# monitor polls every 2s, so the resolver only needs to keep a pending item
# from sitting idle longer than necessary.
_HITL_POLL_INTERVAL: float = 0.05
_DEFAULT_MODEL_MAPPING: dict[str, str] = {
    "haiku": "claude-haiku-5-5",
    "sonnet": "claude-sonnet-5-5",
    "opus": "claude-opus-5-5",
}


class ScriptedHitlResolver:
    """Resolves ``hitl_items`` rows in declared order from an answer queue.

    Runs as a daemon thread alongside ``run_pipeline``. It polls the state DB
    for ``pending`` HITL items, ordered by creation time and ``turn_index``,
    and resolves each with the next queued answer — exactly as a human would
    answer prompts one at a time. When the answer queue is exhausted, further
    pending items are left untouched (and the pipeline will time out), so a
    test that under-supplies answers fails loudly rather than hanging forever
    on a silently dropped prompt.

    Tests pass an ordered list of answer strings; no per-test threading or raw
    SQLite writes are required.
    """

    def __init__(self, db_path: Path, answers: list[str]) -> None:
        self._db_path = db_path
        self._answers = list(answers)
        self._next = 0
        self._resolved_ids: set[str] = set()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def start(self) -> None:
        """Launch the resolver daemon thread."""
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Signal the resolver to stop and join the thread."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)

    @property
    def answered_count(self) -> int:
        """Number of HITL prompts answered so far."""
        with self._lock:
            return self._next

    def _run(self) -> None:
        import sqlite3

        while not self._stop.is_set():
            with self._lock:
                if self._next >= len(self._answers):
                    # No answers left to give; nothing to do until stopped.
                    self._stop.wait(_HITL_POLL_INTERVAL)
                    continue
            conn = sqlite3.connect(str(self._db_path))
            try:
                row = conn.execute(
                    "SELECT id FROM hitl_items WHERE status = 'pending' "
                    "ORDER BY created_at, turn_index LIMIT 1"
                ).fetchone()
                if row is not None and row[0] not in self._resolved_ids:
                    with self._lock:
                        answer = self._answers[self._next]
                        self._next += 1
                    conn.execute(
                        "UPDATE hitl_items SET status = 'resolved', response = ? WHERE id = ?",
                        (answer, row[0]),
                    )
                    conn.commit()
                    self._resolved_ids.add(row[0])
                    continue
            except sqlite3.OperationalError:
                # The hitl_items table may not exist yet very early in a run;
                # ignore and retry on the next poll.
                pass
            finally:
                conn.close()
            self._stop.wait(_HITL_POLL_INTERVAL)


@dataclass
class RunResult:
    """Outcome of a harness run plus helpers to assert on per-node state."""

    pipeline_id: str
    store: SQLiteStateStore
    final_output: str | None
    workspace_root: Path
    run_id: str
    identity_store: IdentityStore

    def node_runs(self) -> list[dict]:
        """Return per-node lifecycle rows for this run (ordered by start)."""
        return self.identity_store.list_node_runs(self.run_id)

    def node_run_statuses(self) -> dict[str, str]:
        """Return a short-id -> terminal node-run status map for this run."""
        statuses: dict[str, str] = {}
        for nr in self.node_runs():
            key = nr.get("short_id") or nr["node_id"]
            statuses[key] = nr["status"]
        return statuses

    def _storage_key(self, node_id: str) -> str:
        """Resolve a node's persisted storage key from its short (YAML) id.

        Nodes that declare a ``uuid:`` are persisted under that UUID in the
        state store while the pipeline YAML and assertions refer to them by
        their short alias. This maps the short id to the UUID storage key via
        the recorded ``node_runs`` so per-node assertions work for shipped
        packs (which carry uuids) and inline fixtures (which do not) alike.
        Falls back to ``node_id`` when no matching run row exists.
        """
        for nr in self.node_runs():
            if nr.get("short_id") == node_id:
                return nr["node_id"]
        return node_id

    def status(self) -> str:
        """Return the terminal pipeline status (e.g. ``complete``/``failed``)."""
        record = self.store.get_pipeline(self.pipeline_id)
        assert record is not None, f"pipeline '{self.pipeline_id}' not registered"
        return record["status"]

    def completed_node_ids(self) -> set[str]:
        """Return the set of node ids with at least one completed instance."""
        return self.store.get_completed_node_ids(self.pipeline_id, run_id=self.run_id)

    def node_output(self, node_id: str) -> str | None:
        """Return the recorded output (or chosen branch key) for a node."""
        return self.store.get_node_output(
            self.pipeline_id, self._storage_key(node_id), run_id=self.run_id
        )

    def instance_rows(self, node_id: str) -> list[dict]:
        """Return all execution rows for a node, ordered by instance index."""
        return self.store.get_instance_rows(
            self.pipeline_id, self._storage_key(node_id), run_id=self.run_id
        )

    def assert_complete(self) -> None:
        """Assert the run reached the terminal ``complete`` status."""
        assert self.status() == "complete", (
            f"expected run '{self.pipeline_id}' to be complete, got '{self.status()}'"
        )

    def assert_node_completed(self, node_id: str) -> None:
        """Assert a node recorded at least one completed instance."""
        rows = self.instance_rows(node_id)
        assert rows, f"node '{node_id}' has no execution rows"
        assert any(r["status"] == "complete" for r in rows), (
            f"node '{node_id}' has no completed instance; rows={rows}"
        )

    def assert_node_output(self, node_id: str, expected: str) -> None:
        """Assert a node's recorded output equals ``expected``."""
        actual = self.node_output(node_id)
        assert actual == expected, f"node '{node_id}' output '{actual}' != expected '{expected}'"


@dataclass
class E2EHarness:
    """Builds a workspace, runs a pipeline headlessly, and asserts on it.

    Construct one per test from the ``e2e_harness`` fixture (which supplies a
    ``tmp_path``-rooted workspace). Use :meth:`write_pipeline` for an inline
    pipeline dict or :meth:`install_pipeline_file` for a shipped pack YAML,
    then :meth:`run`.
    """

    workspace_root: Path
    _db_path: Path = field(init=False)

    def __post_init__(self) -> None:
        (self.workspace_root / ".artalized").mkdir(parents=True, exist_ok=True)
        self._db_path = self.workspace_root / "state.db"
        self.write_model_mapping()
        self._ensure_hitl_tables()

    def _ensure_hitl_tables(self) -> None:
        """Create the server-side tables the HITL dialog channel reads/writes.

        The engine's interactive-script dialog channel (``artalized_pipeline.runner``) writes
        ``hitl_items`` rows, transitions ``node_runs``, and looks up the
        pipeline id from a ``pipelines`` row keyed by workspace path. Those
        tables belong to the Artalized server, not the headless engine state
        store, so the harness materialises a minimal compatible schema in the
        shared DB. ``node_runs`` is owned by :class:`IdentityStore` and is
        created when the store opens the same DB, so it is not created here.

        ``pipelines`` carries every column ``artalized_server.store``'s own
        schema declares, not just the two this harness itself reads
        (``id``, ``workspace_path``), with a default on every ``NOT NULL``
        column beyond those two. A real agent node under ``binding_profile:
        mock`` spawns the actual ``artalized-mcp-server`` subprocess, and its
        ``write_output``/``read_input`` handlers open the same DB through
        ``artalized_server.store.SQLiteStateStore`` -- whose own
        ``CREATE TABLE IF NOT EXISTS pipelines (...)`` is a no-op once this
        narrower table already exists, and whose ``open()`` unconditionally
        queries the ``pipeline_config`` column. A ``pipelines`` table missing
        that column turned every such subprocess call into a
        ``state_store_busy`` failure -- latent until a test first drove a real
        (non-``scripted``) agent node through this harness, since the
        ``scripted`` ai_tool never touches the MCP server at all.
        """
        import sqlite3

        conn = sqlite3.connect(str(self._db_path))
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS hitl_items ("
                "id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
                " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
                " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0,"
                " content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
            )
            ensure_server_pipelines_table(conn)
            conn.commit()
        finally:
            conn.close()

    def _register_pipelines_row(self, pipeline_id: str) -> None:
        """Insert the ``pipelines`` row the HITL dialog channel looks up."""
        import sqlite3

        conn = sqlite3.connect(str(self._db_path))
        try:
            register_server_pipeline(conn, pipeline_id, self.workspace_root.resolve())
            conn.commit()
        finally:
            conn.close()

    # -- workspace construction -------------------------------------------

    @property
    def db_path(self) -> Path:
        """Path to the harness state DB (engine + HITL share this DB)."""
        return self._db_path

    def write_model_mapping(self, mapping: dict[str, str] | None = None) -> None:
        """Write ``.artalized/llm_model_mapping.json``."""
        import json

        artalized = self.workspace_root / ".artalized"
        artalized.mkdir(parents=True, exist_ok=True)
        (artalized / "llm_model_mapping.json").write_text(
            json.dumps(mapping or _DEFAULT_MODEL_MAPPING)
        )

    def write_contract(self, contract_name: str, output: dict | None = None) -> Path:
        """Write ``.artalized/contracts/<name>.json`` for an agent contract.

        Agent nodes that declare a ``contract:`` have their captured output
        validated against the contract's ``output`` schema at runtime; the
        engine reads the contract JSON to find that schema. The harness writes
        a minimal contract (empty output schema) unless the test supplies one.
        """
        import json

        contracts = self.workspace_root / ".artalized" / "contracts"
        contracts.mkdir(parents=True, exist_ok=True)
        path = contracts / f"{contract_name}.json"
        path.write_text(json.dumps({"name": contract_name, "output": output or {}}))
        return path

    def write_binding(
        self,
        pipeline_id: str,
        resolve: dict[str, str],
        profile: str = "scripted",
        ai_tool: str = "scripted",
    ) -> Path:
        """Write a binding file mapping each contract to a bare skill name.

        Defaults to ``ai_tool: scripted`` so the run is driven by the
        in-process scripted fixture. The skill values are irrelevant to the
        scripted ai_tool (it never shells out) but must be present so binding
        resolution succeeds.
        """
        bindings = self.workspace_root / ".artalized" / "bindings"
        bindings.mkdir(parents=True, exist_ok=True)
        body = {
            "binding": {
                "pipeline": pipeline_id,
                "profile": profile,
                "ai_tool": ai_tool,
                "resolve": resolve,
            }
        }
        path = bindings / f"{pipeline_id}.{profile}.binding.yaml"
        path.write_text(yaml.dump(body))
        return path

    def write_pipeline(
        self,
        config: dict,
        binding_profile: str = "scripted",
    ) -> Path:
        """Write an inline pipeline dict and auto-create a scripted binding.

        Scans the pipeline body for agent/logic nodes that declare a
        ``contract:`` and writes a ``scripted`` binding resolving each to a
        bare skill of the same name. Sets ``binding_profile`` on the pipeline
        so the run selects the scripted binding.
        """
        body = config.get("pipeline")
        assert isinstance(body, dict), "config must be {'pipeline': {...}}"
        body.setdefault("binding_profile", binding_profile)
        pipeline_id = body["id"]
        nodes = body.get("nodes") or {}
        resolve: dict[str, str] = {}
        for node_def in nodes.values():
            if not isinstance(node_def, dict):
                continue
            if node_def.get("type") not in ("agent", "agent_router"):
                continue
            contract = node_def.get("contract")
            if isinstance(contract, str) and contract.strip():
                resolve[contract.strip()] = contract.strip()
        if resolve:
            self.write_binding(pipeline_id, resolve, profile=binding_profile)
            for contract in resolve:
                self.write_contract(contract)
        path = self.workspace_root / f"{pipeline_id}.yaml"
        path.write_text(yaml.dump(config))
        return path

    # -- execution --------------------------------------------------------

    def run(
        self,
        pipeline_id: str,
        pipeline_path: Path,
        *,
        scripted_fixture: ScriptedFixture | None = None,
        hitl_answers: list[str] | None = None,
        initial_inputs: dict[str, str] | None = None,
        binding_profile: str = "scripted",
        config_overrides: dict[str, str] | None = None,
    ) -> RunResult:
        """Run a pipeline to completion through the real engine entry point.

        ``config_overrides`` are the trigger-time ``config`` overrides a launch
        supplies, accepted only for a setting the pipeline declares.

        Registers the pipeline in the state store, installs the scripted
        fixture, launches the ordered HITL resolver (if answers were given),
        and invokes ``run_pipeline`` headlessly. Always clears the scripted
        fixture and stops the resolver in a ``finally`` so nothing leaks
        between tests.
        """
        store = SQLiteStateStore(self._db_path)
        store.register_pipeline(pipeline_id, str(self.workspace_root.resolve()))
        self._register_pipelines_row(pipeline_id)

        # Per-node lifecycle recording is required for interactive HITL nodes:
        # the dialog channel transitions ``node_runs`` by id, which only exists
        # when the engine records node runs (run_id + identity_store supplied).
        identity_store = IdentityStore(self._db_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="harness-snapshot",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        if scripted_fixture is not None:
            register_scripted_fixture(pipeline_id, scripted_fixture)

        resolver: ScriptedHitlResolver | None = None
        if hitl_answers:
            resolver = ScriptedHitlResolver(self._db_path, hitl_answers)
            resolver.start()

        try:
            final_output = run_pipeline(
                pipeline_id,
                pipeline_path,
                self.workspace_root,
                store,
                run_id=run["id"],
                identity_store=identity_store,
                initial_inputs=initial_inputs,
                hitl_db_path=self._db_path,
                binding_profile=binding_profile,
                config_overrides=config_overrides,
            )
        finally:
            if resolver is not None:
                resolver.stop()
            if scripted_fixture is not None:
                clear_scripted_fixture(pipeline_id)

        return RunResult(
            pipeline_id=pipeline_id,
            store=store,
            final_output=final_output,
            workspace_root=self.workspace_root,
            run_id=run["id"],
            identity_store=identity_store,
        )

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

"""Engine-integration tests for the failed-node diagnostic payload
(REQ-PIPELINE-072): composed once by `_fail_node_terminal` and threaded into
the persisted node_run, the incident, and the Agent Watchdog recovery prompt.
"""

import json
from unittest.mock import patch

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import NodeExecutionError

_write_contract = h.write_contract
_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline
_make_store = h.make_store
_register = h.register


def _write_typed_contract(tmp_path, name: str, input_schema: dict, output_schema: dict) -> None:
    """Write a `.artalized/contracts/<name>.json` with typed input/output
    blocks, plus the empty node bundle directory startup validation expects
    for the default (non-mock) `ai_tool`. Mirrors `test_engine.py`'s own
    `_write_typed_contract` helper.
    """
    contracts_dir = tmp_path / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{name}.json").write_text(
        json.dumps({"name": name, "input": input_schema, "output": output_schema})
    )
    (tmp_path / ".artalized" / "nodes" / name).mkdir(parents=True, exist_ok=True)


class TestFailureDiagnosticPersistedOnNodeRun:
    """AC-001/AC-003: the composed payload lands on the persisted node_run,
    one of the three failure consumers.
    """

    def test_declared_output_not_produced_is_recorded(self, tmp_path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "exit 1",
                        "outputs": {"status": {"type": "string"}},
                    }
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-output")
        identity_store = IdentityStore(tmp_path / "identity.db")
        branch = identity_store.get_or_create_branch("pipe-diag-output", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-diag-output",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("step failed"),
        ):
            try:
                run_pipeline(
                    "pipe-diag-output",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )
            except NodeExecutionError:
                pass

        node_runs = identity_store.list_node_runs(run["id"])
        node_run = next(nr for nr in node_runs if nr["node_id"] == "step")
        assert node_run["failure_diagnostic"] is not None
        diagnostic = json.loads(node_run["failure_diagnostic"])
        assert diagnostic["node_id"] == "step"
        outputs_by_name = {f["name"]: f for f in diagnostic["declared_outputs"]}
        assert outputs_by_name["status"]["supplied"] is False
        assert outputs_by_name["status"]["observed"] is None
        assert diagnostic["capability_boundary_note"]

    def test_declared_input_paired_with_received_value_for_agent_node(self, tmp_path):
        """AC-001, agent-node leg: the declared input contract (resolved via
        the existing node-bundle/contract mechanism) is paired with the
        actual value the run supplied.
        """
        _write_typed_contract(
            tmp_path,
            "analyse",
            input_schema={"topic": {"type": "string"}},
            output_schema={"summary": {"type": "string"}},
        )
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "analyse": {
                        "type": "agent",
                        "contract": "analyse",
                        "input": {"topic": "hello world"},
                    }
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-input")
        identity_store = IdentityStore(tmp_path / "identity.db")
        branch = identity_store.get_or_create_branch("pipe-diag-input", "main")
        run = identity_store.create_run(
            pipeline_id="pipe-diag-input",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=NodeExecutionError("analysis crashed"),
        ):
            try:
                run_pipeline(
                    "pipe-diag-input",
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )
            except NodeExecutionError:
                pass

        node_runs = identity_store.list_node_runs(run["id"])
        node_run = next(nr for nr in node_runs if nr["node_id"] == "analyse")
        diagnostic = json.loads(node_run["failure_diagnostic"])
        inputs_by_name = {f["name"]: f for f in diagnostic["declared_inputs"]}
        assert inputs_by_name["topic"]["observed"] == "hello world"
        assert inputs_by_name["topic"]["supplied"] is True
        outputs_by_name = {f["name"]: f for f in diagnostic["declared_outputs"]}
        assert outputs_by_name["summary"]["supplied"] is False


class TestConfigurationFindingSkipsRecovery:
    """AC-002: a failure attributable to an undeclared capability is a
    configuration finding, reported rather than sent to Agent Watchdog
    recovery.
    """

    def test_network_denial_without_grant_skips_recovery_and_is_flagged(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"deploy": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-config-finding")
        recovery_node_id = "deploy__agent_watchdog_recovery"
        recovery_invoked = []

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                recovery_invoked.append(node.id)
                return ("should never happen", None)
            raise NodeExecutionError(
                "curl: (6) Could not resolve host: internal.example -- Temporary failure in name resolution"
            )

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            try:
                run_pipeline("pipe-diag-config-finding", pipeline_path, tmp_path, store)
            except NodeExecutionError:
                pass

        # AC-002: no recovery strategy can repair a missing grant, so the
        # Agent Watchdog is never invoked for this node's failure.
        assert recovery_invoked == []

        incidents = store.list_incidents(run_id="pipe-diag-config-finding")
        assert len(incidents) == 1
        assert "configuration finding" in incidents[0]["suggested_fix"]

    def test_ordinary_connection_refused_still_attempts_recovery(self, tmp_path):
        """A plain 'connection refused' is not a configuration-denial
        signature (see the composer's own rationale) -- an existing demo
        (agent-watchdog.yaml) relies on this staying recoverable.
        """
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"deploy": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-ordinary-refused")
        recovery_node_id = "deploy__agent_watchdog_recovery"

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                return ("recovered", None)
            raise NodeExecutionError("connection refused on port 8443")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            # No signal_confidence written, so the gate does not clear and
            # recovery is not trusted -- the assertion here is only that the
            # recovery skill WAS invoked (not skipped as a config finding).
            try:
                run_pipeline("pipe-diag-ordinary-refused", pipeline_path, tmp_path, store)
            except NodeExecutionError:
                pass

        incidents = store.list_incidents(run_id="pipe-diag-ordinary-refused")
        assert len(incidents) == 1
        assert "agent watchdog diagnosis" in incidents[0]["suggested_fix"]
        assert "configuration finding" not in incidents[0]["suggested_fix"]

    def test_recovery_skill_is_invoked_on_behalf_of_the_pipelines_own_pack(self, tmp_path):
        """The synthetic recovery node carries the failed pipeline's pack, so a bare
        `mock:` recovery skill resolves from that pack's own `mock-workflows/` instead of
        only from the flat workspace directory.
        """
        _write_contract(tmp_path, "recovery-skill")
        flat_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"deploy": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )
        pack_pipelines = tmp_path / ".artalized" / "packs" / "ownpack" / "pipelines"
        pack_pipelines.mkdir(parents=True)
        (pack_pipelines.parent / "manifest.json").write_text(
            json.dumps({"name": "ownpack", "ai_tool": "claude"})
        )
        pipeline_path = pack_pipelines / "pipeline.yaml"
        pipeline_path.write_text(flat_path.read_text())
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-recovery-pack")
        recovery_packs = []

        def side_effect(node, *args, **kwargs):
            if node.id == "deploy__agent_watchdog_recovery":
                recovery_packs.append(node.pack)
                return ("no signal", None)
            raise NodeExecutionError("connection refused on port 8443")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            try:
                run_pipeline("pipe-diag-recovery-pack", pipeline_path, tmp_path, store)
            except NodeExecutionError:
                pass

        assert recovery_packs == ["ownpack"]

    def _run_failing_deploy(self, tmp_path, run_name, error_text):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {"deploy": {"type": "script", "script": "exit 1"}},
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, run_name)
        identity_store = IdentityStore(tmp_path / "identity.db")
        branch = identity_store.get_or_create_branch(run_name, "main")
        run = identity_store.create_run(
            pipeline_id=run_name,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        recovery_invoked = []

        def side_effect(node, *args, **kwargs):
            if node.id == "deploy__agent_watchdog_recovery":
                recovery_invoked.append(node.id)
                return ("no signal", None)
            raise NodeExecutionError(error_text)

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            try:
                run_pipeline(
                    run_name,
                    pipeline_path,
                    tmp_path,
                    store,
                    run_id=run["id"],
                    identity_store=identity_store,
                )
            except NodeExecutionError:
                pass

        incidents = store.list_incidents(run_id=run["id"])
        node_run = next(
            nr for nr in identity_store.list_node_runs(run["id"]) if nr["node_id"] == "deploy"
        )
        return recovery_invoked, incidents, json.loads(node_run["failure_diagnostic"])

    def test_git_metadata_missing_skips_recovery_and_names_cause(self, tmp_path):
        recovery_invoked, incidents, diagnostic = self._run_failing_deploy(
            tmp_path,
            "pipe-diag-git-meta",
            "git rev-parse failed: fatal: not a git repository: /home/u/repo/.git/worktrees/launchpad",
        )

        assert recovery_invoked == []
        assert len(incidents) == 1
        fix = incidents[0]["suggested_fix"]
        assert fix.startswith("configuration finding:")
        assert "git" in fix
        assert "sandbox" in fix
        assert "not attempted by Agent Watchdog recovery" in fix
        assert diagnostic["configuration_finding"] is True

    def test_command_not_found_skips_recovery_and_names_cause(self, tmp_path):
        recovery_invoked, incidents, diagnostic = self._run_failing_deploy(
            tmp_path,
            "pipe-diag-cmd-missing",
            "bash: line 1: acme: command not found",
        )

        assert recovery_invoked == []
        assert len(incidents) == 1
        fix = incidents[0]["suggested_fix"]
        assert fix.startswith("configuration finding:")
        assert "PATH" in fix
        assert "sandbox" in fix
        assert "not attempted by Agent Watchdog recovery" in fix
        assert diagnostic["configuration_finding"] is True

    def test_prose_mention_of_git_still_attempts_recovery(self, tmp_path):
        recovery_invoked, incidents, _ = self._run_failing_deploy(
            tmp_path,
            "pipe-diag-git-prose",
            "deploy step failed: target directory is not a git repository yet",
        )

        assert recovery_invoked == ["deploy__agent_watchdog_recovery"]
        assert "configuration finding" not in incidents[0]["suggested_fix"]


class TestRecoveryPromptCarriesDiagnosticEvidence:
    """AC-004: the declared-contract evidence reaches the recovery prompt as
    facts, not as an instruction.
    """

    def test_recovery_prompt_includes_declared_output_evidence(self, tmp_path):
        _write_contract(tmp_path, "recovery-skill")
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "step": {
                        "type": "script",
                        "script": "exit 1",
                        "outputs": {"status": {"type": "string"}},
                    }
                },
                watchdog={"skill": "recovery-skill", "enabled": True},
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-diag-prompt")
        recovery_node_id = "step__agent_watchdog_recovery"
        captured_context = {}

        def side_effect(node, *args, **kwargs):
            if node.id == recovery_node_id:
                captured_context["text"] = node.additional_context
                return ("no signal", None)
            raise NodeExecutionError("step failed")

        with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
            try:
                run_pipeline("pipe-diag-prompt", pipeline_path, tmp_path, store)
            except NodeExecutionError:
                pass

        text = captured_context["text"]
        assert "status" in text
        assert "not produced" in text
        assert "boundary" in text
        # AC-004: evidence, never an instruction to produce the declared value.
        assert "you must produce" not in text.lower()

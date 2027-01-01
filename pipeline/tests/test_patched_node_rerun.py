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

"""REQ-PIPELINE-097: the engine re-runs a failed node from a patched copy of its assets.

The runs below execute real scripts: only the Agent Watchdog's own recovery
skill invocation is replaced (by a function that writes the patched copy, as the
node-repair side path would), and every other node execution is delegated to the
real `runner.execute_node`. Nothing here goes through REQ-PIPELINE-071 stub
dispatch, which synthesizes a script node's output without running its script.
"""

import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline import runner
from artalized_pipeline.binding import load_contract
from artalized_pipeline.contract import node_artifact
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.patched_assets import (
    PatchedCopyRefused,
    find_patched_copy,
    patched_copy_directory,
    patched_copy_overlay,
)
from artalized_pipeline.runner import NodeExecutionError

PIPELINE_ID = "test-pipeline"
RECOVERY_SUFFIX = "__agent_watchdog_recovery"
INSTALLED_SCRIPT = "echo installed-broken >&2\nexit 1\n"
PATCHED_SCRIPT = "echo repaired-output\n"

_real_execute_node = runner.execute_node


def _write_script(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(0o755)
    return path


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _work_tree_snapshot(workspace: Path) -> dict[str, str]:
    """Digest every workspace file a run may not touch.

    The run-scoped directory under `.artalized/runs` and the run's own state
    databases are what a run legitimately writes; everything else -- the
    installed scripts, the pipeline, the bindings and contracts -- must be
    identical before and after.
    """
    ignored_prefixes = (".artalized/runs/", "state.db", "identity.db")
    snapshot: dict[str, str] = {}
    for entry in sorted(workspace.rglob("*")):
        relative = entry.relative_to(workspace).as_posix()
        if entry.is_file() and not relative.startswith(ignored_prefixes):
            snapshot[relative] = _digest(entry)
    return snapshot


def _build_workspace(tmp_path: Path, *, with_downstream: bool = True) -> Path:
    """Write the fixture pipeline: a failing script node, optionally feeding a downstream node."""
    h.write_contract(tmp_path, "recovery-skill")
    installed = _write_script(tmp_path / "scripts" / "flaky.sh", INSTALLED_SCRIPT)
    nodes: dict[str, dict] = {
        "flaky": {
            "type": "script",
            "script": "scripts/flaky.sh",
            "outputs": {"output": "stdout"},
        }
    }
    if with_downstream:
        nodes["after"] = {
            "type": "script",
            "script": "cat",
            "input": {"upstream_output": "${nodes.flaky.output}"},
        }
    h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, watchdog={"skill": "recovery-skill"}))
    return installed


def _start_run(tmp_path: Path):
    store = h.make_store(tmp_path)
    h.register(store, PIPELINE_ID)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run["id"]


def _supply_patched_copy(
    tmp_path: Path,
    files: dict[str, str],
    *,
    node_id: str = "flaky",
    recovery_calls: list[str] | None = None,
    candidate_confidence: float | None = None,
):
    """Return an `execute_node` stand-in that writes a patched copy on the watchdog's turn.

    Delegates every other invocation to the real executor, so the failing node
    and the patched re-run both genuinely execute their scripts. Every recovery
    invocation is recorded in ``recovery_calls``. When ``candidate_confidence``
    is given the recovery skill also returns a candidate output and signals that
    confidence, as the real skill would through ``signal_confidence``.
    """
    recovery_node_id = f"{node_id}{RECOVERY_SUFFIX}"

    def side_effect(node, *args, **kwargs):
        if node.id != recovery_node_id:
            return _real_execute_node(node, *args, **kwargs)
        run_key = kwargs["run_id"]
        if recovery_calls is not None:
            recovery_calls.append(run_key)
        directory = patched_copy_directory(tmp_path, run_key, node_id)
        for relative, body in files.items():
            target = directory / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body)
            target.chmod(0o755)
        if candidate_confidence is None:
            return ("", None)
        confidence_dir = tmp_path / ".artalized" / "runs" / run_key / "confidence"
        confidence_dir.mkdir(parents=True, exist_ok=True)
        (confidence_dir / f"{recovery_node_id}.json").write_text(
            json.dumps({"node_id": recovery_node_id, "score": candidate_confidence})
        )
        return ("synthesized-by-skill", None)

    return side_effect


def _run_with_patched_copy(tmp_path: Path, files: dict[str, str], **supply_options):
    store, identity_store, run_id = _start_run(tmp_path)
    with patch(
        "artalized_pipeline.engine.execute_node",
        side_effect=_supply_patched_copy(tmp_path, files, **supply_options),
    ):
        result = run_pipeline(
            PIPELINE_ID,
            tmp_path / "pipeline.yaml",
            tmp_path,
            store,
            run_id=run_id,
            identity_store=identity_store,
        )
    return result, store, identity_store, run_id


class TestPatchedRerunContinuesTheRun:
    """AC-001, AC-002, AC-003 and AC-005 through a real engine run."""

    def test_failed_script_node_is_rerun_from_the_patched_copy_and_the_run_completes(
        self, tmp_path
    ):
        installed = _build_workspace(tmp_path)
        installed_digest_before = _digest(installed)
        snapshot_before = _work_tree_snapshot(tmp_path)

        result, store, identity_store, run_id = _run_with_patched_copy(
            tmp_path, {"flaky.sh": PATCHED_SCRIPT}
        )

        # The downstream node consumed the patched node's output: the run
        # continued from `flaky` as if it had succeeded the first time.
        assert "repaired-output" in result
        assert store.get_pipeline(PIPELINE_ID)["status"] != "failed"
        assert _digest(installed) == installed_digest_before
        assert installed.read_text() == INSTALLED_SCRIPT
        assert _work_tree_snapshot(tmp_path) == snapshot_before
        assert store.list_incidents(run_id=run_id) == []

        node_runs = [nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "flaky"]
        assert len(node_runs) == 1
        assert node_runs[0]["status"] == "completed"
        detail = json.loads(node_runs[0]["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert "watchdog_confidence" not in detail
        assert detail["patched_copy"] == {
            "path": str(patched_copy_directory(tmp_path, run_id, "flaky")),
            "replaced_files": ["flaky.sh"],
        }

    def test_every_later_use_of_the_node_in_the_run_resolves_the_patched_copy(self, tmp_path):
        installed = _build_workspace(tmp_path)
        _result, _store, _identity_store, run_id = _run_with_patched_copy(
            tmp_path, {"flaky.sh": PATCHED_SCRIPT}
        )
        node = PipelineNode(id="flaky", type=NodeType.SCRIPT, script="scripts/flaky.sh")
        config = h_load_config(tmp_path)

        later_use = _real_execute_node(
            node, config, tmp_path, {}, PIPELINE_ID, run_id=run_id, exec_root=tmp_path
        )
        other_run = None
        with pytest.raises(NodeExecutionError):
            other_run = _real_execute_node(
                node,
                config,
                tmp_path,
                {},
                PIPELINE_ID,
                run_id="a-different-run",
                exec_root=tmp_path,
            )

        assert "repaired-output" in later_use[0]
        assert other_run is None
        assert installed.read_text() == INSTALLED_SCRIPT

    def test_a_patched_copy_in_a_pack_leaves_the_recorded_pack_revision_on_the_installed_pack(
        self, tmp_path
    ):
        pack_root = tmp_path / ".artalized" / "packs" / "testpack"
        installed = _write_script(pack_root / "scripts" / "flaky.sh", INSTALLED_SCRIPT)
        h.write_contract(tmp_path, "recovery-skill")
        (pack_root / "manifest.json").write_text(
            json.dumps({"name": "testpack", "ai_tool": "artalized-mock-agent"})
        )
        pipelines_dir = pack_root / "pipelines"
        pipelines_dir.mkdir(parents=True)
        pipeline_path = h.write_pipeline(
            pipelines_dir,
            h.minimal_pipeline(
                {"flaky": {"type": "script", "script": "testpack:scripts/flaky.sh"}},
                watchdog={"skill": "recovery-skill"},
            ),
        )
        store, identity_store, run_id = _start_run(tmp_path)
        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=_supply_patched_copy(tmp_path, {"flaky.sh": PATCHED_SCRIPT}),
        ):
            result = run_pipeline(
                PIPELINE_ID,
                pipeline_path,
                tmp_path,
                store,
                run_id=run_id,
                identity_store=identity_store,
            )

        node_run = next(
            nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "flaky"
        )
        assert "repaired-output" in result
        assert node_run["pack_revision"] is not None
        assert node_run["pack_revision"].startswith("authored:testpack@sha256:")
        # The revision hashes the installed pack as it stands: re-resolving it
        # after the patched re-run gives the same identity the attempt recorded.
        assert installed.read_text() == INSTALLED_SCRIPT
        assert node_run["pack_revision"] == runner_pack_revision(tmp_path, "testpack")


class TestPatchedRerunBehavior:
    """AC-002 through an engine loop, and the outcomes around a failing or stale copy."""

    def test_a_retry_region_reentering_the_node_resolves_the_patched_copy_without_recovering_again(
        self, tmp_path
    ):
        h.write_contract(tmp_path, "recovery-skill")
        installed = _write_script(tmp_path / "scripts" / "entry.sh", INSTALLED_SCRIPT)
        decide_script = (
            "n=$(wc -l < calls.log)\n"
            'if [ "$n" -lt 2 ]; then verdict=retry; else verdict=ok; fi\n'
            'printf \'{"verdict":"%s"}\' "$verdict" > "$ARTALIZED_OUTPUT_FILE"'
        )
        h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "scripts/entry.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "decide": {
                        "type": "script",
                        "script": decide_script,
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 2,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                    "downstream": {
                        "type": "script",
                        "script": "echo finished",
                        "outputs": {"output": "stdout"},
                        "input": {"value": "${nodes.decide.verdict}"},
                    },
                },
                watchdog={"skill": "recovery-skill"},
            ),
        )
        recovery_calls: list[str] = []
        store, identity_store, run_id = _start_run(tmp_path)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=_supply_patched_copy(
                tmp_path,
                {"entry.sh": "echo called >> calls.log\necho patched-entry\n"},
                node_id="entry",
                recovery_calls=recovery_calls,
            ),
        ):
            result = run_pipeline(
                PIPELINE_ID,
                tmp_path / "pipeline.yaml",
                tmp_path,
                store,
                run_id=run_id,
                identity_store=identity_store,
            )

        # The installed script always fails, so the second execution of `entry`
        # (the retry region re-entering it) can only have succeeded by resolving
        # the patched copy -- and it never needed a second recovery.
        assert "finished" in result
        assert (tmp_path / "calls.log").read_text().splitlines() == ["called", "called"]
        assert len(recovery_calls) == 1
        assert installed.read_text() == INSTALLED_SCRIPT
        entry_runs = [
            nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "entry"
        ]
        assert [nr["status"] for nr in entry_runs] == ["completed", "completed"]

    def test_a_failing_patched_rerun_fails_the_node_terminally_and_the_incident_says_so(
        self, tmp_path
    ):
        installed = _build_workspace(tmp_path)
        store, identity_store, run_id = _start_run(tmp_path)

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=_supply_patched_copy(
                tmp_path, {"flaky.sh": "echo still-broken >&2\nexit 3\n"}
            ),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    PIPELINE_ID,
                    tmp_path / "pipeline.yaml",
                    tmp_path,
                    store,
                    run_id=run_id,
                    identity_store=identity_store,
                )

        assert store.get_pipeline(PIPELINE_ID)["status"] == "failed"
        assert installed.read_text() == INSTALLED_SCRIPT
        incidents = store.list_incidents(run_id=run_id)
        assert len(incidents) == 1
        assert "patched re-run of node 'flaky' failed" in incidents[0]["suggested_fix"]
        node_run = next(
            nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "flaky"
        )
        assert node_run["status"] == "failed"

    def test_a_failing_patched_rerun_still_lets_a_confident_candidate_output_recover_the_node(
        self, tmp_path
    ):
        _build_workspace(tmp_path, with_downstream=False)

        result, _store, identity_store, run_id = _run_with_patched_copy(
            tmp_path,
            {"flaky.sh": "exit 3\n"},
            candidate_confidence=0.9,
        )

        assert result == "synthesized-by-skill"
        node_run = next(
            nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "flaky"
        )
        detail = json.loads(node_run["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert "patched_copy" not in detail


class TestPatchedCopyAllowlist:
    """AC-004: a copy may replace only the node's own script, context.md or contract.json."""

    @pytest.mark.parametrize(
        "extra_path", ["helper.sh", "node.yaml", "nested/context.md", "scripts/flaky.sh"]
    )
    def test_a_copy_carrying_any_other_path_is_refused_before_the_rerun(self, tmp_path, extra_path):
        installed = _build_workspace(tmp_path)
        store, identity_store, run_id = _start_run(tmp_path)
        files = {"flaky.sh": PATCHED_SCRIPT, extra_path: "unrelated\n"}

        with patch(
            "artalized_pipeline.engine.execute_node",
            side_effect=_supply_patched_copy(tmp_path, files),
        ):
            with pytest.raises(NodeExecutionError):
                run_pipeline(
                    PIPELINE_ID,
                    tmp_path / "pipeline.yaml",
                    tmp_path,
                    store,
                    run_id=run_id,
                    identity_store=identity_store,
                )

        assert store.get_pipeline(PIPELINE_ID)["status"] == "failed"
        assert installed.read_text() == INSTALLED_SCRIPT
        incidents = store.list_incidents(run_id=run_id)
        assert len(incidents) == 1
        assert f"'{extra_path}'" in incidents[0]["suggested_fix"]
        assert "patched copy refused" in incidents[0]["suggested_fix"]
        node_run = next(
            nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "flaky"
        )
        assert node_run["status"] == "failed"

    def test_a_node_without_a_script_file_may_not_replace_a_script(self, tmp_path):
        directory = patched_copy_directory(tmp_path, "run-1", "inline")
        directory.mkdir(parents=True)
        (directory / "anything.sh").write_text("echo hi\n")
        node = PipelineNode(id="inline", type=NodeType.SCRIPT, script="echo hi")

        with pytest.raises(PatchedCopyRefused) as refused:
            find_patched_copy(tmp_path, "run-1", node)

        assert refused.value.refused_path == "anything.sh"

    def test_a_symlink_in_the_copy_is_refused(self, tmp_path):
        directory = patched_copy_directory(tmp_path, "run-1", "flaky")
        directory.mkdir(parents=True)
        (directory / "context.md").symlink_to(tmp_path / "elsewhere.md")
        node = PipelineNode(id="flaky", type=NodeType.SCRIPT, script="echo hi")

        with pytest.raises(PatchedCopyRefused):
            find_patched_copy(tmp_path, "run-1", node)

    def test_a_node_with_no_copy_resolves_nothing(self, tmp_path):
        node = PipelineNode(id="flaky", type=NodeType.SCRIPT, script="echo hi")

        assert find_patched_copy(tmp_path, "run-1", node) is None

    def test_a_nested_sub_run_never_resolves_its_parents_copy(self, tmp_path):
        """A sub-run shares its parent's run id; only its variable scope tells them apart."""
        parent_directory = patched_copy_directory(tmp_path, "run-1", "flaky")
        parent_directory.mkdir(parents=True)
        (parent_directory / "context.md").write_text("parent copy\n")
        child_scope = "run-1/invoke_child"
        node = PipelineNode(id="flaky", type=NodeType.SCRIPT, script="echo hi")

        parent_copy = find_patched_copy(tmp_path, "run-1", node, "run-1")
        child_copy = find_patched_copy(tmp_path, "run-1", node, child_scope)

        assert parent_copy is not None
        assert child_copy is None
        assert patched_copy_directory(tmp_path, "run-1", "flaky", child_scope) == (
            parent_directory.parent / "sub-runs" / "invoke_child" / "flaky"
        )


class TestPatchedBundleAssets:
    """AC-002: a patched context.md or contract.json shadows the installed one for that node."""

    def _install_bundle(self, tmp_path: Path) -> None:
        node_dir = tmp_path / ".artalized" / "nodes" / "skill-a"
        node_dir.mkdir(parents=True)
        (node_dir / "context.md").write_text("installed context\n")
        (node_dir / "contract.json").write_text(json.dumps({"name": "skill-a"}))
        contracts = tmp_path / ".artalized" / "contracts"
        contracts.mkdir(parents=True)
        (contracts / "contract-a.json").write_text(
            json.dumps({"name": "contract-a", "output": {"installed_key": {"type": "string"}}})
        )

    def test_the_node_resolves_its_patched_context_and_contract_inside_the_overlay_only(
        self, tmp_path
    ):
        self._install_bundle(tmp_path)
        directory = patched_copy_directory(tmp_path, "run-1", "agent")
        directory.mkdir(parents=True)
        (directory / "context.md").write_text("patched context\n")
        (directory / "contract.json").write_text(
            json.dumps({"name": "contract-a", "output": {"patched_key": {"type": "string"}}})
        )
        node = PipelineNode(id="agent", type=NodeType.AGENT, skill="skill-a", contract="contract-a")
        copy = find_patched_copy(tmp_path, "run-1", node)

        with patched_copy_overlay(copy):
            patched_context = node_artifact(tmp_path, "skill-a", "context.md")
            patched_contract = load_contract(tmp_path, "contract-a")
            other_node_context = node_artifact(tmp_path, "skill-b", "context.md")
        installed_context = node_artifact(tmp_path, "skill-a", "context.md")
        installed_contract = load_contract(tmp_path, "contract-a")

        assert patched_context == directory / "context.md"
        assert set(patched_contract.output) == {"patched_key"}
        assert other_node_context is None
        assert installed_context == tmp_path / ".artalized" / "nodes" / "skill-a" / "context.md"
        assert installed_context.read_text() == "installed context\n"
        assert set(installed_contract.output) == {"installed_key"}
        assert copy is not None and copy.replaced_files == ("context.md", "contract.json")


def h_load_config(workspace: Path):
    from artalized_pipeline.engine import load_pipeline_config

    return load_pipeline_config(workspace / "pipeline.yaml", workspace_root=workspace)


def runner_pack_revision(workspace: Path, pack_name: str) -> str | None:
    from artalized_pipeline.engine import _node_attempt_pack_revision

    return _node_attempt_pack_revision(workspace, pack_name)

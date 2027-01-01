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

"""REQ-SERVER-039 AC-001: node identity, definition hash and execution-root commit."""

import dataclasses
import json
import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.node_definition_hash import compute_definition_hash, compute_node_identity


class TestIdentityAndHash:
    def test_identity_format_and_workspace_fallback(self) -> None:
        assert compute_node_identity("pk", "pipe", "node") == "pk:pipe/node"
        assert compute_node_identity(None, "pipe", "node") == "workspace:pipe/node"

    def test_hash_is_stable_for_identical_input(self, tmp_path: Path) -> None:
        asset = tmp_path / "a.sh"
        asset.write_text("echo hi")
        first = compute_definition_hash({"a": 1, "b": 2}, {"w": 1}, {"a.sh": asset}, {"m": "x"})
        second = compute_definition_hash({"b": 2, "a": 1}, {"w": 1}, {"a.sh": asset}, {"m": "x"})
        assert first == second

    def test_hash_changes_per_input_component(self, tmp_path: Path) -> None:
        asset = tmp_path / "a.sh"
        asset.write_text("echo hi")
        base = compute_definition_hash({"a": 1}, {"w": 1}, {"a.sh": asset}, {"m": "x"})
        changed_node = compute_definition_hash({"a": 2}, {"w": 1}, {"a.sh": asset}, {"m": "x"})
        changed_wrapper = compute_definition_hash({"a": 1}, {"w": 2}, {"a.sh": asset}, {"m": "x"})
        changed_binding = compute_definition_hash({"a": 1}, {"w": 1}, {"a.sh": asset}, {"m": "y"})
        asset.write_text("echo bye")
        changed_asset = compute_definition_hash({"a": 1}, {"w": 1}, {"a.sh": asset}, {"m": "x"})
        assert len({base, changed_node, changed_wrapper, changed_binding, changed_asset}) == 5

    def test_an_undeclared_opt_in_field_leaves_the_hash_unchanged(self) -> None:
        @dataclasses.dataclass
        class Before:
            id: str

        @dataclasses.dataclass
        class After:
            id: str
            optional_instruction_files: tuple[str, ...] | None = None
            prompt_file: str | None = None

        def digest(node: object) -> str:
            return compute_definition_hash(node, None, {}, None)

        assert digest(After("a")) == digest(Before("a"))
        assert digest(After("a", ())) != digest(Before("a"))
        assert digest(After("a", ("x.md",))) != digest(Before("a"))
        assert digest(After("a", prompt_file="p.md")) != digest(Before("a"))


class TestRecordedOnNodeRuns:
    def _pipeline(self, e2e_harness) -> Path:
        pipelines_dir = (
            e2e_harness.workspace_root / ".artalized" / "packs" / "histpack" / "pipelines"
        )
        pipelines_dir.mkdir(parents=True)
        path = pipelines_dir / "hist-e2e.yaml"
        path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "hist-e2e",
                        "nodes": {"only": {"type": "script", "script": "printf ok"}},
                    }
                }
            )
        )
        return path

    def test_node_run_records_identity_hash_and_depth(self, e2e_harness) -> None:
        result = e2e_harness.run("hist-e2e", self._pipeline(e2e_harness))
        row = result.node_runs()[0]
        assert row["node_identity"] == "histpack:hist-e2e/only"
        assert len(row["definition_hash"]) == 64
        assert row["sub_run_depth"] == 0

    def test_execution_root_commit_recorded_inside_a_git_repo(self, e2e_harness) -> None:
        root = e2e_harness.workspace_root
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        subprocess.run(
            [
                "git",
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "init",
            ],
            cwd=root,
            check=True,
        )
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, check=True
        ).stdout.strip()
        result = e2e_harness.run("hist-e2e", self._pipeline(e2e_harness))
        assert result.node_runs()[0]["execution_root_commit"] == head

    def test_same_definition_yields_same_hash_across_runs(self, e2e_harness) -> None:
        path = self._pipeline(e2e_harness)
        first = e2e_harness.run("hist-e2e", path).node_runs()[0]["definition_hash"]
        second = e2e_harness.run("hist-e2e", path).node_runs()[0]["definition_hash"]
        assert first == second

    def test_node_run_records_the_resolved_binding_profile(self, e2e_harness) -> None:
        """A run on its declared profile still stamps that profile per node run.

        Regression: only `runs.binding_profile` (an explicit override, NULL
        otherwise) was read, so `--binding-profile mock` matched nothing for a
        pipeline that declares `binding_profile: mock`.
        """
        result = e2e_harness.run("hist-e2e", self._pipeline(e2e_harness))
        row = result.node_runs()[0]
        # The e2e harness runs every pipeline on its "scripted" profile.
        assert row["binding_profile"] == "scripted"

    def test_skipped_node_run_is_stamped_with_its_identity(self, e2e_harness) -> None:
        """Regression: `when`-skipped rows were written without the history stamp.

        A live acme-breakdown run left 56 skipped node runs per run with a
        NULL `node_identity`, so they never appeared in any node's history.
        """
        root = e2e_harness.workspace_root
        (root / ".artalized").mkdir(parents=True, exist_ok=True)
        (root / ".artalized" / "config.json").write_text(json.dumps({"enabled": False}))
        pipelines_dir = root / ".artalized" / "packs" / "histpack" / "pipelines"
        pipelines_dir.mkdir(parents=True)
        path = pipelines_dir / "hist-skip.yaml"
        path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "hist-skip",
                        "nodes": {
                            "first": {
                                "type": "script",
                                "script": "printf ok",
                                "outputs": {"output": "stdout"},
                            },
                            "gated": {
                                "type": "script",
                                "script": "printf gated",
                                "when": "config.enabled",
                                "input": {"x": "${nodes.first.output}"},
                            },
                        },
                    }
                }
            )
        )
        rows = e2e_harness.run("hist-skip", path).node_runs()
        skipped = [row for row in rows if row["status"] == "skipped"]
        assert len(skipped) == 1
        assert skipped[0]["node_identity"] == "histpack:hist-skip/gated"
        assert len(skipped[0]["definition_hash"]) == 64
        assert skipped[0]["binding_profile"] == "scripted"


class TestNodeHistoryStamper:
    """arch-003/004/005: one per-run stamper owns the commit cache and the hash inputs."""

    @staticmethod
    def _stamper(tmp_path: Path, ai_tool: str):
        from types import SimpleNamespace

        from artalized_pipeline.engine import _NodeHistoryStamper

        config = SimpleNamespace(
            id="p",
            binding_profile="default",
            ai_tool=ai_tool,
            streaming=False,
            thinking_budget_tokens=0,
        )
        return _NodeHistoryStamper(config, tmp_path, None, "p", "run1", "run1/sub")

    @staticmethod
    def _node():
        from artalized_pipeline.models import PipelineNode

        return PipelineNode(id="n", type="agent", skill="x:y", contract="c")

    def test_binding_inputs_change_the_hash(self, tmp_path: Path) -> None:
        node = self._node()
        first = self._stamper(tmp_path, "claude").attempt_fields(node, tmp_path)
        second = self._stamper(tmp_path, "other").attempt_fields(node, tmp_path)
        assert first["definition_hash"] != second["definition_hash"]
        assert first["sub_run_depth"] == 1
        assert first["node_identity"] == "workspace:p/n"
        assert first["node_type"] == "agent"

    def test_hash_is_independent_of_the_workspace_location(self, tmp_path: Path) -> None:
        """Regression: asset digests were keyed by absolute path.

        The same pack node then hashed differently in every workspace, so its
        executions from two checkouts never shared a definition hash.
        """
        from artalized_pipeline.models import PipelineNode

        node = PipelineNode(id="n", type="script", script="run.sh")
        hashes = set()
        for name in ("first", "second"):
            root = tmp_path / name
            root.mkdir()
            (root / "run.sh").write_text("echo same")
            hashes.add(self._stamper(root, "claude").attempt_fields(node, root)["definition_hash"])
        assert len(hashes) == 1

    def test_hash_follows_the_script_content(self, tmp_path: Path) -> None:
        from artalized_pipeline.models import PipelineNode

        node = PipelineNode(id="n", type="script", script="run.sh")
        script = tmp_path / "run.sh"
        script.write_text("echo one")
        first = self._stamper(tmp_path, "claude").attempt_fields(node, tmp_path)
        script.write_text("echo two")
        second = self._stamper(tmp_path, "claude").attempt_fields(node, tmp_path)
        assert first["definition_hash"] != second["definition_hash"]

    @pytest.mark.parametrize(
        ("node_fields", "changed_file"),
        [
            ({"type": "script", "script": "acme:scripts/run.sh"}, "scripts/run.sh"),
            ({"type": "script", "script": "acme:scripts/run.sh"}, "scripts/helper.sh"),
            ({"type": "agent", "skill": "acme:judge"}, "nodes/judge/context.md"),
            ({"type": "agent", "skill": "acme:judge"}, "nodes/judge/contract.json"),
        ],
    )
    def test_hash_follows_every_pack_file_a_patch_can_replace(
        self, tmp_path: Path, node_fields: dict, changed_file: str
    ) -> None:
        """Regression: a pack address was read as a path, so a changed pack file kept the hash."""
        from artalized_pipeline.models import PipelineNode

        pack = tmp_path / ".artalized" / "packs" / "acme"
        for directory in ("scripts", "nodes/judge"):
            (pack / directory).mkdir(parents=True)
        (pack / "scripts/run.sh").write_text('"$ARTALIZED_PACK_ROOT"/scripts/helper.sh\n')
        for name in ("scripts/helper.sh", "nodes/judge/context.md", "nodes/judge/contract.json"):
            (pack / name).write_text("{}")
        node = PipelineNode(id="n", **node_fields)
        first = self._stamper(tmp_path, "claude").attempt_fields(node, tmp_path)
        with (pack / changed_file).open("a") as handle:
            handle.write("\n")
        second = self._stamper(tmp_path, "claude").attempt_fields(node, tmp_path)
        assert first["definition_hash"] != second["definition_hash"]

    def test_commit_cache_is_scoped_to_the_stamper(self, tmp_path: Path) -> None:
        first = self._stamper(tmp_path, "claude")
        first.attempt_fields(self._node(), tmp_path)
        assert tmp_path in first._commit_by_root
        assert not self._stamper(tmp_path, "claude")._commit_by_root

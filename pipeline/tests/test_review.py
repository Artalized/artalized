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

"""Tests for the on-demand pipeline review module (REQ-PIPELINE-013)."""

import hashlib
import inspect
import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.cli import main
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_pipeline.review import (
    Severity,
    render_human_readable,
    review_pipeline_tree,
)

# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------
#
# Store/binding/workspace construction is shared via ``tests/_helpers.py``
# (REQ-PIPELINE-052 AC-004). ``_write_pipeline_yaml`` below is review-specific
# (it derives the workspace from the YAML path and writes a default binding).


def _write_contract(workspace: Path, node_name: str) -> None:
    h.write_contract(workspace, node_name)


def _write_model_mapping(workspace: Path) -> None:
    h.write_model_mapping(
        workspace,
        {
            "haiku": "claude-haiku-5-5",
            "sonnet": "claude-sonnet-5-5",
        },
    )


def _write_pipeline_yaml(path: Path, pipeline_id: str, nodes: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": pipeline_id,
                    "nodes": nodes,
                }
            }
        )
    )
    # REQ-PIPELINE-039: auto-bind agent/agent_router contracts for tests that
    # exercise full review/validation paths but do not write bindings
    # explicitly. The workspace root is the ancestor that contains
    # ``.artalized/`` -- derive it from ``path``.
    workspace = _find_workspace_root(path)
    if workspace is None:
        return
    resolve: dict[str, str] = {}
    for node_def in nodes.values():
        if not isinstance(node_def, dict):
            continue
        if node_def.get("type") not in ("agent", "agent_router"):
            continue
        contract = node_def.get("contract")
        if isinstance(contract, str) and contract.strip():
            resolve[contract.strip()] = contract.strip()
    if not resolve:
        return
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    binding_path = bindings_dir / f"{pipeline_id}.default.binding.yaml"
    if binding_path.exists():
        return
    binding_path.write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": pipeline_id,
                    "profile": "default",
                    "ai_tool": "claude",
                    "resolve": resolve,
                }
            }
        )
    )


def _find_workspace_root(path: Path) -> Path | None:
    """Walk up *path*'s parents to find the directory containing ``.artalized``."""
    for parent in path.parents:
        if (parent / ".artalized").exists():
            return parent
    # When the test writes the YAML at <workspace>/.artalized/..., the
    # ``.artalized`` dir is being created right now and the parent above it
    # is the workspace. Fall back to the grandparent of ``.artalized``.
    if ".artalized" in path.parts:
        idx = path.parts.index(".artalized")
        return Path(*path.parts[:idx]) if idx > 0 else None
    return None


def _write_nested_pipeline(workspace: Path, name: str, nodes: dict) -> Path:
    path = workspace / ".artalized" / "pipelines" / f"{name}.yaml"
    _write_pipeline_yaml(path, name, nodes)
    return path


def _build_three_level_healthy_tree(workspace: Path) -> Path:
    """Build root -> child -> grandchild with valid workflow nodes at each level."""
    _write_model_mapping(workspace)
    _write_contract(workspace, "leaf_step")

    _write_nested_pipeline(
        workspace,
        "grandchild",
        {
            "leaf": {
                "type": "agent",
                "contract": "leaf_step",
                "additional_context": "do work",
            }
        },
    )
    _write_nested_pipeline(
        workspace,
        "child",
        {"call_grandchild": {"type": "pipeline", "pipeline": "grandchild"}},
    )
    root_path = workspace / ".artalized" / "pipelines" / "root.yaml"
    _write_pipeline_yaml(
        root_path,
        "root",
        {"call_child": {"type": "pipeline", "pipeline": "child"}},
    )
    return root_path


def _snapshot_tree(workspace: Path) -> dict[str, tuple[str, int, float]]:
    """Capture (sha256, size, mtime_ns) for every file under workspace."""
    snapshot: dict[str, tuple[str, int, float]] = {}
    for path in sorted(workspace.rglob("*")):
        if path.is_file():
            data = path.read_bytes()
            stat = path.stat()
            snapshot[str(path.relative_to(workspace))] = (
                hashlib.sha256(data).hexdigest(),
                stat.st_size,
                stat.st_mtime_ns,
            )
    return snapshot


# ---------------------------------------------------------------------------
# TC-001: Full-tree traversal (AC-001)
# ---------------------------------------------------------------------------


class TestFullTreeTraversal:
    def test_traverses_three_level_healthy_tree(self, tmp_path: Path) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)

        report = review_pipeline_tree(tmp_path, root_path)

        assert report.fatal_count == 0
        # All three pipelines must appear in pipelines_visited.
        visited_stems = [Path(p).stem for p in report.pipelines_visited]
        assert visited_stems == ["root", "child", "grandchild"]

    def test_resolves_node_references_at_each_level(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_contract(tmp_path, "step_a")
        _write_contract(tmp_path, "step_b")

        _write_nested_pipeline(
            tmp_path,
            "child",
            {
                "first": {
                    "type": "agent",
                    "contract": "step_a",
                    "additional_context": "do thing",
                },
                "second": {
                    "type": "agent",
                    "contract": "step_b",
                    "input": {"upstream_output": "${nodes.first.output}"},
                    "additional_context": "do other thing",
                },
            },
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)

        # Node-reference resolution succeeds: no broken-reference findings.
        broken = [f for f in report.findings if f.category == "broken-reference"]
        assert broken == []
        assert report.fatal_count == 0


# ---------------------------------------------------------------------------
# TC-002: Severity classification (AC-002)
# ---------------------------------------------------------------------------


class TestSeverityClassification:
    def test_missing_nested_pipeline_is_fatal_broken_reference(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "ghost"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)

        broken = [f for f in report.findings if f.category == "broken-reference"]
        assert len(broken) >= 1
        assert all(f.severity == Severity.FATAL for f in broken)
        assert any("ghost" in f.message for f in broken)

    def test_unknown_upstream_node_ref_is_fatal(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {
                "alpha": {
                    "type": "script",
                    "script": "echo ok",
                    "input": {"upstream_output": "${nodes.missing.output}"},
                }
            },
        )

        report = review_pipeline_tree(tmp_path, root_path)

        broken = [
            f
            for f in report.findings
            if f.category == "broken-reference" and f.severity == Severity.FATAL
        ]
        assert any("missing" in f.message for f in broken)

    def test_context_resolution_failure_is_fatal(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"step": {"type": "script", "script": "echo ok"}},
        )
        # Sibling context file exists but is unreadable.
        context_path = root_path.parent / "root.context.md"
        context_path.write_text("hello")
        context_path.chmod(0o000)
        try:
            report = review_pipeline_tree(tmp_path, root_path)
        finally:
            # Restore so pytest can clean up.
            context_path.chmod(0o644)

        ctx_findings = [f for f in report.findings if f.category == "context-resolution"]
        assert any(f.severity == Severity.FATAL for f in ctx_findings)
        assert any("root.context.md" in f.message for f in ctx_findings)

    def test_indirect_cycle_is_fatal(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path,
            "cycle_a",
            {"step": {"type": "pipeline", "pipeline": "cycle_b"}},
        )
        _write_nested_pipeline(
            tmp_path,
            "cycle_b",
            {"step": {"type": "pipeline", "pipeline": "cycle_a"}},
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "cycle_a"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)

        cycle_findings = [f for f in report.findings if f.category == "cycle"]
        assert len(cycle_findings) >= 1
        assert all(f.severity == Severity.FATAL for f in cycle_findings)

    def test_pipeline_id_filename_mismatch_is_warning(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_contract(tmp_path, "step_a")
        # Filename stem 'mismatched' but pipeline id is 'something-else'.
        root_path = tmp_path / ".artalized" / "pipelines" / "mismatched.yaml"
        _write_pipeline_yaml(
            root_path,
            "something-else",
            {
                "step": {
                    "type": "agent",
                    "contract": "step_a",
                    "additional_context": "x",
                }
            },
        )

        report = review_pipeline_tree(tmp_path, root_path)

        naming = [f for f in report.findings if f.category == "naming" and "filename" in f.message]
        assert any(f.severity == Severity.WARNING for f in naming)

    def test_deep_nesting_emits_performance_info(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_contract(tmp_path, "leaf_step")

        # Build a 4-level chain: root -> level2 -> level3 -> level4 (leaf workflow).
        _write_nested_pipeline(
            tmp_path,
            "level4",
            {
                "leaf": {
                    "type": "agent",
                    "contract": "leaf_step",
                    "additional_context": "x",
                }
            },
        )
        _write_nested_pipeline(
            tmp_path,
            "level3",
            {"go": {"type": "pipeline", "pipeline": "level4"}},
        )
        _write_nested_pipeline(
            tmp_path,
            "level2",
            {"go": {"type": "pipeline", "pipeline": "level3"}},
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"go": {"type": "pipeline", "pipeline": "level2"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)

        perf = [
            f
            for f in report.findings
            if f.category == "performance" and f.severity == Severity.INFO
        ]
        assert len(perf) >= 1


# ---------------------------------------------------------------------------
# TC-003: On-demand only — review never runs at startup (AC-003)
# ---------------------------------------------------------------------------


class TestOnDemandOnly:
    def test_engine_module_does_not_import_review(self) -> None:
        # Static guarantee: the engine source has no reference to the review module.
        engine_source = inspect.getsource(engine)
        assert "from .review" not in engine_source
        assert "import review" not in engine_source

    def test_validate_pipeline_startup_still_raises_on_broken_tree(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "ghost"}},
        )

        # The engine raises eagerly — proving the review path is not entangled.
        with pytest.raises(PipelineStartupError):
            validate_pipeline_startup(tmp_path, root_path)

    def test_run_command_does_not_invoke_review(self, tmp_path: Path, monkeypatch) -> None:
        from unittest.mock import patch

        from artalized_pipeline.models import (
            NodeType,
            PipelineConfig,
            PipelineNode,
            StartNodeConfig,
        )

        pipeline_path = tmp_path / "pipeline.yaml"
        pipeline_path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "test-pipeline",
                        "nodes": {
                            "trigger": {
                                "type": "start",
                                "run_lane": "main",
                            }
                        },
                    }
                }
            )
        )
        db_path = tmp_path / "identity.db"

        from artalized_pipeline.identity import IdentityStore
        from artalized_pipeline.run_launcher import activate_run_row

        mock_node = PipelineNode(
            id="trigger",
            type=NodeType.START,
            start_config=StartNodeConfig(run_lane="main"),
        )
        mock_config = PipelineConfig(id="test-pipeline", ai_tool="claude", nodes=[mock_node])
        # The engine run entrypoint only executes a run the server created
        # (REQ-CLI-027), so the row is created first, as the server would.
        run = activate_run_row(mock_config, pipeline_path, IdentityStore(db_path))

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                run["id"],
            ],
        )

        review_called: list[bool] = []

        def _spy(*args, **kwargs):
            review_called.append(True)
            raise AssertionError("review_pipeline_tree must not be invoked from run")

        with (
            patch("artalized_pipeline.cli.review_pipeline_tree", side_effect=_spy),
            patch("artalized_pipeline.cli.run_pipeline") as mock_run,
            patch("artalized_pipeline.cli.validate_pipeline_startup") as mock_validate,
        ):
            mock_validate.return_value = mock_config
            mock_run.return_value = None
            main()

        assert review_called == []


# ---------------------------------------------------------------------------
# TC-004: Nested path annotation (AC-004)
# ---------------------------------------------------------------------------


class TestNestedPathAnnotation:
    def test_deep_finding_carries_full_nested_path(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        # root -> child -> grandchild, where grandchild references a missing pipeline.
        _write_nested_pipeline(
            tmp_path,
            "grandchild",
            {"call_missing": {"type": "pipeline", "pipeline": "ghost"}},
        )
        _write_nested_pipeline(
            tmp_path,
            "child",
            {"go": {"type": "pipeline", "pipeline": "grandchild"}},
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"go": {"type": "pipeline", "pipeline": "child"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)

        broken = [
            f for f in report.findings if f.category == "broken-reference" and "ghost" in f.message
        ]
        assert broken, "expected at least one broken-reference finding for 'ghost'"
        assert any(f.path == "root > child > grandchild > ghost" for f in broken)

    def test_path_separator_is_double_arrow(self, tmp_path: Path) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)

        report = review_pipeline_tree(tmp_path, root_path)

        for finding in report.findings:
            # Must use the canonical ' > ' separator.
            assert "  >" not in finding.path
            assert ">  " not in finding.path


# ---------------------------------------------------------------------------
# TC-005: CLI human-readable default + --format=json (AC-005)
# ---------------------------------------------------------------------------


class TestCliFormats:
    def test_human_format_is_default(self, tmp_path: Path, monkeypatch, capsys) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "review",
                str(root_path),
                "--workspace",
                str(tmp_path),
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()

        captured = capsys.readouterr()
        # Human format does NOT start with a JSON object brace.
        assert not captured.out.lstrip().startswith("{")
        assert "Pipelines visited:" in captured.out
        assert "No findings" in captured.out
        assert exc_info.value.code == 0

    def test_json_format_is_canonical_and_parseable(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        # Build a tree that produces both fatal and non-fatal findings so the
        # JSON document covers every key in the schema.
        _write_model_mapping(tmp_path)
        _write_contract(tmp_path, "step_a")
        # Naming inconsistency: one snake_case + one kebab-case node.
        _write_nested_pipeline(
            tmp_path,
            "child",
            {
                "snake_node": {
                    "type": "agent",
                    "contract": "step_a",
                    "additional_context": "x",
                },
                "kebab-node": {
                    "type": "agent",
                    "contract": "step_a",
                    "input": "snake_node.output",
                    "additional_context": "y",
                },
            },
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {
                "go_child": {"type": "pipeline", "pipeline": "child"},
                "go_missing": {"type": "pipeline", "pipeline": "ghost"},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "review",
                str(root_path),
                "--workspace",
                str(tmp_path),
                "--format",
                "json",
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()

        captured = capsys.readouterr()
        parsed = json.loads(captured.out)
        # Top-level schema.
        assert set(parsed.keys()) == {
            "root_pipeline",
            "pipelines_visited",
            "findings",
            "summary",
        }
        # Every finding has the expected keys.
        for finding in parsed["findings"]:
            assert set(finding.keys()) == {
                "severity",
                "category",
                "message",
                "path",
                "node_id",
            }
        # Summary fields are populated.
        assert set(parsed["summary"].keys()) == {"total", "fatal", "warning", "info"}
        assert parsed["summary"]["total"] == len(parsed["findings"])
        # Fatal count > 0 (because of the missing 'ghost' nested pipeline).
        assert parsed["summary"]["fatal"] >= 1
        assert exc_info.value.code == 1

    def test_human_and_json_cover_same_findings(self, tmp_path: Path) -> None:
        # Programmatic equivalence: every finding rendered in human form must
        # be present in the JSON form.
        _write_model_mapping(tmp_path)
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "ghost"}},
        )

        report = review_pipeline_tree(tmp_path, root_path)
        human = render_human_readable(report)
        as_dict = report.to_dict()

        assert len(report.findings) >= 1
        for finding in as_dict["findings"]:
            assert finding["message"] in human

    def test_invalid_format_value_rejected(self, tmp_path: Path, monkeypatch) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "review",
                str(root_path),
                "--workspace",
                str(tmp_path),
                "--format",
                "yaml",
            ],
        )
        # argparse rejects choices it does not know about with SystemExit(2).
        with pytest.raises(SystemExit):
            main()


# ---------------------------------------------------------------------------
# TC-006: Read-only execution (AC-006)
# ---------------------------------------------------------------------------


class TestReadOnlyExecution:
    def test_review_does_not_modify_any_pipeline_file(self, tmp_path: Path) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)
        # Add a sibling context file to widen the read surface.
        (root_path.parent / "root.context.md").write_text("context body")

        before = _snapshot_tree(tmp_path)
        review_pipeline_tree(tmp_path, root_path)
        after = _snapshot_tree(tmp_path)

        assert before == after

    def test_cli_review_does_not_modify_any_pipeline_file(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        root_path = _build_three_level_healthy_tree(tmp_path)

        before = _snapshot_tree(tmp_path)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "review",
                str(root_path),
                "--workspace",
                str(tmp_path),
                "--format",
                "json",
            ],
        )
        with pytest.raises(SystemExit):
            main()
        capsys.readouterr()  # drain output

        after = _snapshot_tree(tmp_path)
        assert before == after

    def test_review_on_broken_tree_is_still_read_only(self, tmp_path: Path) -> None:
        _write_model_mapping(tmp_path)
        _write_nested_pipeline(
            tmp_path,
            "cycle_a",
            {"step": {"type": "pipeline", "pipeline": "cycle_b"}},
        )
        _write_nested_pipeline(
            tmp_path,
            "cycle_b",
            {"step": {"type": "pipeline", "pipeline": "cycle_a"}},
        )
        root_path = tmp_path / ".artalized" / "pipelines" / "root.yaml"
        _write_pipeline_yaml(
            root_path,
            "root",
            {"call": {"type": "pipeline", "pipeline": "cycle_a"}},
        )

        before = _snapshot_tree(tmp_path)
        review_pipeline_tree(tmp_path, root_path)
        after = _snapshot_tree(tmp_path)
        assert before == after


class TestNestedPackReferenceReview:
    """REQ-EXTENSION-023: the review surface resolves through the pack layers too."""

    @pytest.fixture
    def platform_packs(self, tmp_path: Path, monkeypatch) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        pack_source.mkdir(parents=True)
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    @staticmethod
    def _write_pack_pipeline(pack_root: Path, stem: str, pipeline: dict) -> Path:
        pipelines_dir = pack_root / "pipelines"
        pipelines_dir.mkdir(parents=True, exist_ok=True)
        path = pipelines_dir / f"{stem}.yaml"
        path.write_text(yaml.dump({"pipeline": pipeline}))
        return path

    def test_a_pack_sibling_reference_reviews_clean_with_no_flat_copy(
        self, platform_packs: Path, tmp_path: Path
    ) -> None:
        pack_root = platform_packs / "acme"
        self._write_pack_pipeline(
            pack_root,
            "acme-child",
            {
                "id": "acme-child",
                "nodes": {"step": {"type": "script", "script": "echo ok"}},
            },
        )
        parent = self._write_pack_pipeline(
            pack_root,
            "acme-parent",
            {
                "id": "acme-parent",
                "nodes": {"child": {"type": "pipeline", "pipeline": "acme-child"}},
            },
        )
        _write_model_mapping(tmp_path)

        report = review_pipeline_tree(tmp_path, parent)

        broken = [f for f in report.findings if f.category == "broken-reference"]
        assert broken == []

    def test_an_unresolvable_reference_is_fatal_and_names_the_layers(
        self, platform_packs: Path, tmp_path: Path
    ) -> None:
        parent = self._write_pack_pipeline(
            platform_packs / "acme",
            "acme-parent",
            {
                "id": "acme-parent",
                "nodes": {"child": {"type": "pipeline", "pipeline": "ghost-child"}},
            },
        )
        _write_model_mapping(tmp_path)

        report = review_pipeline_tree(tmp_path, parent)

        broken = [f for f in report.findings if f.category == "broken-reference"]
        assert len(broken) == 1
        message = broken[0].message
        assert broken[0].severity == Severity.FATAL
        assert "ghost-child" in message
        assert ".artalized/pipelines/" in message
        assert "<platform packs>/acme/pipelines/" in message
        assert "checked .artalized/pipelines/ and .artalized/extended/pipelines/" not in message


# ---------------------------------------------------------------------------
# REQ-UI-119 AC-003: a refused project overlay is a fatal finding on open
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[2]
_REFERENCE_OVERLAY_PIPELINE = (
    _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-project-overlay.yaml"
)
_DEMO_OVERLAY = (
    _REPO_ROOT / "demo" / "fixtures" / "overlays" / "reference" / "example-project-overlay.yaml"
)
_OVERLAY_RELATIVE = ".artalized/overlays/reference/example-project-overlay.yaml"


class TestProjectOverlayRefusal:
    """The editor runs this review on open, so an overlay the engine would refuse reaches the
    findings panel before any run starts, through the same path as every other refusal."""

    @pytest.fixture
    def workspace(self, tmp_path: Path, monkeypatch) -> Path:
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(_REPO_ROOT / "packs"))
        root = tmp_path / "workspace"
        root.mkdir()
        (root / ".mcp.json").write_text((_REPO_ROOT / "demo" / "fixtures" / "mcp.json").read_text())
        _write_model_mapping(root)
        return root

    @staticmethod
    def _write_overlay(workspace: Path, text: str) -> None:
        path = workspace / _OVERLAY_RELATIVE
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    @staticmethod
    def _fatal_parse_errors(report) -> list:
        return [
            finding
            for finding in report.findings
            if finding.severity == Severity.FATAL and finding.category == "parse-error"
        ]

    def test_an_overlay_the_engine_accepts_produces_no_fatal_finding(self, workspace: Path) -> None:
        self._write_overlay(workspace, _DEMO_OVERLAY.read_text())

        report = review_pipeline_tree(workspace, _REFERENCE_OVERLAY_PIPELINE)

        assert self._fatal_parse_errors(report) == []

    def test_an_unknown_node_id_is_a_fatal_finding_naming_the_file_and_the_entry(
        self, workspace: Path
    ) -> None:
        self._write_overlay(workspace, "nodes:\n  renamed-away:\n    tools:\n      - Read\n")

        report = review_pipeline_tree(workspace, _REFERENCE_OVERLAY_PIPELINE)

        refusals = self._fatal_parse_errors(report)
        assert len(refusals) == 1
        assert _OVERLAY_RELATIVE in refusals[0].message
        assert "nodes.renamed-away" in refusals[0].message

    def test_a_field_outside_the_overlayable_set_is_a_fatal_finding_naming_file_and_entry(
        self, workspace: Path
    ) -> None:
        self._write_overlay(workspace, "nodes:\n  override:\n    model: haiku\n")

        report = review_pipeline_tree(workspace, _REFERENCE_OVERLAY_PIPELINE)

        refusals = self._fatal_parse_errors(report)
        assert len(refusals) == 1
        assert _OVERLAY_RELATIVE in refusals[0].message
        assert "nodes.override.model" in refusals[0].message

    def test_an_mcp_server_configured_nowhere_is_a_fatal_finding_naming_the_entry(
        self, workspace: Path
    ) -> None:
        (workspace / ".mcp.json").write_text(json.dumps({"mcpServers": {}}))
        self._write_overlay(workspace, _DEMO_OVERLAY.read_text())

        report = review_pipeline_tree(workspace, _REFERENCE_OVERLAY_PIPELINE)

        refusals = self._fatal_parse_errors(report)
        assert len(refusals) == 1
        assert _OVERLAY_RELATIVE in refusals[0].message
        assert "mcp_servers" in refusals[0].message

    def test_the_review_command_reports_the_refusal_in_its_json_report(
        self, workspace: Path, capsys, monkeypatch
    ) -> None:
        self._write_overlay(workspace, "nodes:\n  renamed-away:\n    tools:\n      - Read\n")
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "review",
                str(_REFERENCE_OVERLAY_PIPELINE),
                "--workspace",
                str(workspace),
                "--format",
                "json",
            ],
        )

        with pytest.raises(SystemExit):
            main()

        report = json.loads(capsys.readouterr().out)
        messages = [
            finding["message"]
            for finding in report["findings"]
            if finding["severity"] == "fatal" and finding["category"] == "parse-error"
        ]
        assert any(_OVERLAY_RELATIVE in message for message in messages)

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
import stat
from pathlib import Path

from artalized_pipeline.workspace import deploy_workspace

# ---------------------------------------------------------------------------
# TestDeployWorkspaceCreatesFolder — AC-001
# ---------------------------------------------------------------------------


class TestDeployWorkspaceCreatesFolder:
    def test_creates_artalized_directory_in_target(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert (tmp_path / ".artalized").is_dir()

    def test_creates_artalized_directory_when_it_does_not_exist(self, tmp_path: Path) -> None:
        workspace = tmp_path / "some" / "nested" / "workspace"
        workspace.mkdir(parents=True)

        deploy_workspace(workspace_root=workspace)

        assert (workspace / ".artalized").is_dir()


# ---------------------------------------------------------------------------
# TestDeployWorkspaceGeneratedContent — AC-002
# ---------------------------------------------------------------------------


class TestDeployWorkspaceGeneratedContent:
    def test_schema_file_is_present(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert (tmp_path / ".artalized" / "schemas" / "pipeline.schema.json").exists()

    def test_schema_file_is_valid_json(self, tmp_path: Path) -> None:
        import json

        deploy_workspace(workspace_root=tmp_path)

        content = (tmp_path / ".artalized" / "schemas" / "pipeline.schema.json").read_text()
        parsed = json.loads(content)
        assert "$schema" in parsed

    def test_check_version_script_is_present(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert (tmp_path / ".artalized" / "scripts" / "check-version.sh").exists()

    def test_check_version_script_is_executable(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        script = tmp_path / ".artalized" / "scripts" / "check-version.sh"
        mode = script.stat().st_mode
        assert mode & stat.S_IXUSR, "script must be user-executable"

    def test_version_file_is_present(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert (tmp_path / ".artalized" / "VERSION").exists()

    def test_version_file_contains_artalized_version(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path, artalized_version="0.1.0")

        content = (tmp_path / ".artalized" / "VERSION").read_text().strip()
        assert content == "0.1.0"


# ---------------------------------------------------------------------------
# TestDeployWorkspaceIdempotency — AC-003
# ---------------------------------------------------------------------------


class TestDeployWorkspaceIdempotency:
    def test_rerun_overwrites_generated_schema(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path, artalized_version="0.1.0")
        # Corrupt the schema to verify it gets restored
        schema_path = tmp_path / ".artalized" / "schemas" / "pipeline.schema.json"
        schema_path.write_text("{}")

        deploy_workspace(workspace_root=tmp_path, artalized_version="0.1.0")

        import json

        restored = json.loads(schema_path.read_text())
        assert "$schema" in restored, "schema should be restored to template content"

    def test_rerun_does_not_remove_nodes_directory(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        # Simulate pack deploy having placed a node contract
        contract_file = tmp_path / ".artalized" / "nodes" / "implement" / "contract.json"
        contract_file.parent.mkdir(parents=True)
        contract_file.write_text('{"input": "req", "output": "commits"}')

        deploy_workspace(workspace_root=tmp_path)

        assert contract_file.exists(), "node contract must not be removed by re-deploy"
        assert contract_file.read_text() == '{"input": "req", "output": "commits"}'

    def test_rerun_does_not_remove_pipelines_directory(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        # Simulate pack deploy having placed a pipeline config
        pipeline_file = tmp_path / ".artalized" / "pipelines" / "development.yaml"
        pipeline_file.parent.mkdir(parents=True)
        pipeline_file.write_text("ai_tool: claude\nnodes:\n  - implement\n")

        deploy_workspace(workspace_root=tmp_path)

        assert pipeline_file.exists(), "pipeline config must not be removed by re-deploy"
        assert "ai_tool: claude" in pipeline_file.read_text()

    def test_rerun_does_not_overwrite_project_specific_node_content(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        contract_file = tmp_path / ".artalized" / "nodes" / "custom" / "contract.json"
        contract_file.parent.mkdir(parents=True)
        custom_content = '{"input": "special", "output": "result", "model": "opus"}'
        contract_file.write_text(custom_content)

        deploy_workspace(workspace_root=tmp_path)

        assert contract_file.read_text() == custom_content


# ---------------------------------------------------------------------------
# TestDeployWorkspaceVersionFile — AC-004
# ---------------------------------------------------------------------------


class TestDeployWorkspaceVersionFile:
    def test_version_file_updated_on_every_deploy(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path, artalized_version="0.1.0")
        version_path = tmp_path / ".artalized" / "VERSION"
        assert version_path.read_text().strip() == "0.1.0"

        deploy_workspace(workspace_root=tmp_path, artalized_version="0.2.0")

        assert version_path.read_text().strip() == "0.2.0"

    def test_version_file_is_machine_readable_plain_text(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path, artalized_version="1.2.3")

        raw = (tmp_path / ".artalized" / "VERSION").read_bytes()
        # Must be decodable as UTF-8 and contain only the version string + newline
        text = raw.decode("utf-8").strip()
        assert text == "1.2.3"

    def test_version_file_reflects_custom_version(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path, artalized_version="2.5.1")

        content = (tmp_path / ".artalized" / "VERSION").read_text().strip()
        assert content == "2.5.1"


# ---------------------------------------------------------------------------
# TestDeployWorkspaceExtendedPreservation — AC-001, AC-006 (REQ-PLATFORM-007)
# ---------------------------------------------------------------------------


class TestDeployWorkspaceExtendedPreservation:
    def test_rerun_does_not_remove_extended_directory(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        extended_node_file = (
            tmp_path / ".artalized" / "extended" / "nodes" / "custom-lint" / "node.yaml"
        )
        extended_node_file.parent.mkdir(parents=True)
        extended_node_file.write_text("type: script\nscript: ruff check .\n")

        deploy_workspace(workspace_root=tmp_path)

        assert extended_node_file.exists(), "extended node.yaml must survive redeploy"
        assert "ruff check" in extended_node_file.read_text()

    def test_rerun_does_not_remove_extended_pipelines(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        extended_pipeline = tmp_path / ".artalized" / "extended" / "pipelines" / "custom.yaml"
        extended_pipeline.parent.mkdir(parents=True)
        extended_pipeline.write_text("pipeline:\n  id: custom\n  ai_tool: claude\n  nodes: {}\n")

        deploy_workspace(workspace_root=tmp_path)

        assert extended_pipeline.exists(), "extended pipeline must survive redeploy"

    def test_deploy_never_writes_into_extended_directory(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        extended_dir = tmp_path / ".artalized" / "extended"
        assert not extended_dir.exists(), (
            "deploy_workspace must not create .artalized/extended/ — "
            "it is target-owned and must be committed by the target project"
        )


class TestDeployWorkspaceOverlayPreservation:
    """REQ-PIPELINE-120 AC-001: project overlays are committed project state."""

    def test_rerun_preserves_an_overlay_byte_for_byte(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        overlay = tmp_path / ".artalized" / "overlays" / "some-pack" / "verify.yaml"
        overlay.parent.mkdir(parents=True)
        overlay.write_text("nodes:\n  walkthrough:\n    mcp_servers: [playwright]\n")
        before = overlay.read_bytes()

        deploy_workspace(workspace_root=tmp_path)

        assert overlay.read_bytes() == before

    def test_deploy_never_creates_the_overlays_directory(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert not (tmp_path / ".artalized" / "overlays").exists()


class TestDeployWorkspaceAgentContextPreservation:
    """REQ-PIPELINE-124 AC-005: the workspace default agent context is project state."""

    def test_rerun_preserves_the_file_byte_for_byte(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)
        default_file = tmp_path / ".artalized" / "agent-context.yaml"
        default_file.write_text("context_sources: [project_memory]\ninstruction_files: [A.md]\n")
        before = default_file.read_bytes()

        deploy_workspace(workspace_root=tmp_path)

        assert default_file.read_bytes() == before

    def test_deploy_never_creates_the_file(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        assert not (tmp_path / ".artalized" / "agent-context.yaml").exists()


# ---------------------------------------------------------------------------
# TestDeployWorkspaceDependencies — REQ-PLATFORM-021 AC-004
#
# .artalized/dependencies.json is workspace-owned: it is hand-authored and
# version-controlled, never produced by any deploy path. deploy_workspace
# (the artalized deploy backend) must not create or modify it.
# ---------------------------------------------------------------------------


class TestDeployWorkspaceDependencies:
    def test_deploy_does_not_create_dependencies_json(self, tmp_path: Path) -> None:
        deploy_workspace(workspace_root=tmp_path)

        deps_path = tmp_path / ".artalized" / "dependencies.json"
        assert not deps_path.exists(), (
            "deploy_workspace must not create .artalized/dependencies.json; "
            "that file is workspace-owned and version-controlled (REQ-PLATFORM-021 AC-004), "
            "never produced by any deploy path"
        )

    def test_deploy_does_not_modify_existing_dependencies_json(self, tmp_path: Path) -> None:
        deps_path = tmp_path / ".artalized" / "dependencies.json"
        deps_path.parent.mkdir(parents=True, exist_ok=True)
        original_content = json.dumps({"packs": ["my-pack"]})
        deps_path.write_text(original_content)

        deploy_workspace(workspace_root=tmp_path)

        assert deps_path.read_text() == original_content, (
            "deploy_workspace must not modify an existing .artalized/dependencies.json"
        )

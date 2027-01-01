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


"""REQ-UI-107 AC-4: a copied pack pipeline with no binding is refused at startup."""

from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup

REPO_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_PACK = REPO_ROOT / "packs" / "reference"
PIPELINE_ID = "example-inline-prompt"


def _copy_pipeline_into_workspace(workspace: Path) -> Path:
    """Copy the pack pipeline to a flat workspace path, as the UI copy flow does."""
    source = REFERENCE_PACK / "pipelines" / f"{PIPELINE_ID}.yaml"
    target = workspace / ".artalized" / "pipelines" / f"{PIPELINE_ID}.yaml"
    target.parent.mkdir(parents=True)
    document = yaml.safe_load(source.read_text())
    document["pipeline"].pop("pack", None)
    target.write_text(yaml.safe_dump(document))
    return target


def test_copied_pipeline_without_binding_is_refused_at_startup(tmp_path):
    path = _copy_pipeline_into_workspace(tmp_path)

    with pytest.raises(PipelineStartupError) as excinfo:
        validate_pipeline_startup(tmp_path, path, binding_profile="mock")

    message = str(excinfo.value)
    assert f"Binding file missing for pipeline '{PIPELINE_ID}' profile 'mock'" in message
    for leaked in ("bwrap", "execvp", "sandbox", "host"):
        assert leaked not in message


def test_copied_pipeline_with_binding_passes_startup(tmp_path):
    path = _copy_pipeline_into_workspace(tmp_path)
    bindings = tmp_path / ".artalized" / "bindings"
    bindings.mkdir()
    name = f"{PIPELINE_ID}.mock.binding.yaml"
    (bindings / name).write_bytes((REFERENCE_PACK / "bindings" / name).read_bytes())

    config = validate_pipeline_startup(tmp_path, path, binding_profile="mock")

    assert config.ai_tool == "artalized-mock-agent"

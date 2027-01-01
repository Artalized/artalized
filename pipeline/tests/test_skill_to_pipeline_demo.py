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

"""The skill-to-pipeline demo is installed, registered and reads the right report (REQ-PLATFORM-053 AC-006)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "skill-to-pipeline" / "scripts")
)
sys.path.insert(0, str(_REPO_ROOT / "demo" / "scripts"))

import skill_to_pipeline as driver_mod  # noqa: E402
import skill_to_pipeline_demo as demo_mod  # noqa: E402

_WRAPPER = "skill-to-pipeline-example.yaml"


def test_the_demo_wrapper_is_copied_and_registered() -> None:
    assert f'cp "$REPO_ROOT/demo/pipelines/{_WRAPPER}"' in (
        _REPO_ROOT / "demo" / "setup.sh"
    ).read_text(encoding="utf-8")
    assert f'".artalized/pipelines/{_WRAPPER}"' in (_REPO_ROOT / "demo" / "register.sh").read_text(
        encoding="utf-8"
    )


def test_the_demo_script_reads_the_report_the_pipeline_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    demo_mod._stage_fixtures(str(tmp_path))
    input_file, output_file = tmp_path / "in.json", tmp_path / "out.json"
    input_file.write_text(
        json.dumps(
            {
                "skill_path": demo_mod._SKILL_DIRECTORY,
                "exercises_path": demo_mod._EXERCISES_FILE,
                "token_budget": "200000",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(tmp_path))

    assert driver_mod.main(["validate"]) == 0
    generated = Path(json.loads(output_file.read_text(encoding="utf-8"))["destination"])
    assert (
        demo_mod._REPORT_FILE
        == generated.with_name(generated.stem + driver_mod._REPORT_SUFFIX).as_posix()
    )

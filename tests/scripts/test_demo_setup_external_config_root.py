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
"""REQ-CLI-026 AC-003: demo/setup.sh honours ARTALIZED_DEMO_CONFIG_ROOT.

The script runs against a scratch copy of the repository whose engine is a recording
stub, so the test needs no installed engine and observes exactly which config root the
script hands to `deploy` and `install-packs` and where it copies the demo content.
"""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]

# Records each call, and makes `deploy` create the config root the way the real one does.
_ENGINE_STUB = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$(dirname "$0")/engine-calls.log"
root=""
if [ "$1" = "--config-root" ]; then root="$2"; shift 2; fi
if [ "$1" = "deploy" ]; then mkdir -p "${root:-$2/.artalized}"; fi
"""


@pytest.fixture
def scratch_repo(tmp_path: Path) -> dict[str, Path]:
    repo = tmp_path / "repo"
    (repo / ".artalized").mkdir(parents=True)
    (repo / "scripts").mkdir()
    (repo / ".venv" / "bin").mkdir(parents=True)
    shutil.copytree(_REPO_ROOT / "demo", repo / "demo")
    generator_fixtures = Path("packs") / "reference" / "generator" / "fixtures"
    shutil.copytree(_REPO_ROOT / generator_fixtures, repo / generator_fixtures)
    shutil.copy(_REPO_ROOT / ".artalized" / "dependencies.json", repo / ".artalized")
    (repo / "scripts" / "check-sandbox.py").write_text("", encoding="utf-8")
    workspace = tmp_path / "ws"
    (repo / ".artalized" / "dev.json").write_text(
        json.dumps({"workspace_path": str(workspace), "port": 1}), encoding="utf-8"
    )
    engine = repo / ".venv" / "bin" / "artalized-engine"
    engine.write_text(_ENGINE_STUB, encoding="utf-8")
    engine.chmod(0o755)
    return {
        "repo": repo,
        "workspace": workspace,
        "engine_log": repo / ".venv" / "bin" / "engine-calls.log",
    }


def _run_setup(repo: Path, config_root: Path | None) -> subprocess.CompletedProcess[str]:
    environment = {
        key: value for key, value in os.environ.items() if key != "ARTALIZED_DEMO_CONFIG_ROOT"
    }
    if config_root is not None:
        environment["ARTALIZED_DEMO_CONFIG_ROOT"] = str(config_root)
    return subprocess.run(
        ["bash", str(repo / "demo" / "setup.sh")],
        capture_output=True,
        text=True,
        env=environment,
        check=False,
    )


def test_external_root_receives_every_write_and_the_workspace_has_no_config_directory(
    scratch_repo, tmp_path
):
    external = tmp_path / "elsewhere" / "cfg"

    result = _run_setup(scratch_repo["repo"], external)

    assert result.returncode == 0, result.stderr
    assert not (scratch_repo["workspace"] / ".artalized").exists()
    assert (external / "pipelines" / "development.yaml").is_file()
    assert any((external / "mock-workflows").iterdir())
    assert any((external / "bindings").iterdir())
    assert (external / "dependencies.json").is_file()
    assert not (external / "dev.json").exists()


def test_unset_variable_seeds_the_reference_generator_inputs(scratch_repo):
    result = _run_setup(scratch_repo["repo"], None)

    assert result.returncode == 0, result.stderr
    workspace = scratch_repo["workspace"]
    inputs = workspace / ".artalized" / "reference-generator"
    assert json.loads((inputs / "input.json").read_text(encoding="utf-8"))["pipelines"] == ["hello"]
    assert (inputs / "runtime" / "greet.sh").is_file()
    config = json.loads((workspace / ".artalized" / "reference" / "config.json").read_text(encoding="utf-8"))
    assert config["reference_generator"]["greeting"] == "hello from the demo"


def test_external_root_is_passed_to_deploy_and_install_packs(scratch_repo, tmp_path):
    external = tmp_path / "elsewhere" / "cfg"

    _run_setup(scratch_repo["repo"], external)

    calls = scratch_repo["engine_log"].read_text(encoding="utf-8").splitlines()
    workspace = scratch_repo["workspace"]
    assert f"--config-root {external} deploy {workspace}" in calls
    assert f"--config-root {external} install-packs {workspace}" in calls


def test_unset_variable_keeps_the_in_workspace_layout(scratch_repo):
    result = _run_setup(scratch_repo["repo"], None)

    assert result.returncode == 0, result.stderr
    workspace = scratch_repo["workspace"]
    assert (workspace / ".artalized" / "pipelines" / "development.yaml").is_file()
    assert (workspace / ".artalized" / "dev.json").is_file()
    calls = scratch_repo["engine_log"].read_text(encoding="utf-8").splitlines()
    assert f"deploy {workspace}" in calls
    assert f"install-packs {workspace}" in calls


def test_relative_config_root_is_refused(scratch_repo):
    environment = {**os.environ, "ARTALIZED_DEMO_CONFIG_ROOT": "relative/cfg"}

    result = subprocess.run(
        ["bash", str(scratch_repo["repo"] / "demo" / "setup.sh")],
        capture_output=True,
        text=True,
        env=environment,
        check=False,
    )

    assert result.returncode != 0
    assert "must be an absolute path" in result.stderr

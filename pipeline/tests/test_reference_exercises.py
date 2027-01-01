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

"""The reference pack's example-exercises pipeline runs all of its own exercises (REQ-PLATFORM-060)."""

from pathlib import Path

import pytest

from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.exercise_run import _engine_diagnostics, run_exercise
from artalized_pipeline.exercises import load_exercises

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SOURCE_PIPELINE = _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-exercises.yaml"
_EXPECTED = {
    "urgent-request": ("route=escalate", "escalate_handler", "standard_handler"),
    "routine-request": ("route=standard", "standard_handler", "escalate_handler"),
    "origin-stays-local": (None, "standard_handler", "escalate_handler"),
    "prepared-git-identity": (None, "standard_handler", "escalate_handler"),
}


def _assert_all_exercises_pass(workspace: Path, pipeline: Path) -> None:
    for name, (branch, ran, skipped) in _EXPECTED.items():
        report = run_exercise(workspace, pipeline, name, binding_profile="mock")
        assert report.passed, report.to_dict()
        assert report.branch == branch
        assert ran in report.nodes_ran
        assert skipped in report.nodes_skipped


def test_declares_one_exercise_per_branch_and_the_modes_checks_assert(tmp_path):
    exercises = load_exercises(_SOURCE_PIPELINE, "example-exercises").exercises
    assert set(exercises) == set(_EXPECTED)
    assert exercises["origin-stays-local"].mode == "snapshot-only"
    assert (
        exercises["prepared-git-identity"].prepare.git_identity.email == "exercise@example.invalid"
    )


def test_runs_from_the_platform_pack_source(tmp_path):
    _assert_all_exercises_pass(tmp_path, _SOURCE_PIPELINE)


def test_runs_from_a_deployed_pack_copy(tmp_path):
    deploy_pack(_REPO_ROOT, "reference", tmp_path)
    deployed = (
        tmp_path
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / "example-exercises.yaml"
    )
    _assert_all_exercises_pass(tmp_path, deployed)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, ""),
        ("binding: noisy line\nreal problem\n", "real problem"),
    ],
)
def test_engine_diagnostics_drop_binding_chatter(raw, expected):
    assert _engine_diagnostics(raw) == expected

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

"""Guards the committed `*.stub-coverage.json` artifacts against drift (REQ-PIPELINE-071 AC-017).

A committed coverage artifact is a snapshot the generator produced at some
past commit. Nothing re-runs the generator automatically on every pipeline
edit, so this test is the backstop: for each shipped pipeline that carries a
committed artifact, reconcile it against the pipeline's CURRENT shape and
fail if the diff is non-empty -- a pipeline edited without regenerating its
artifact (`artalized-engine stub-coverage-generate`) is caught here rather
than shipping a stale, misleading record.
"""

import ast
import pathlib
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.stub_coverage import reconcile

# `full_demo_workspace` (used as a parameter name below) is a module-scoped
# fixture defined in conftest.py -- pytest discovers it by name with no
# import required.
from ._stub_coverage_artifacts import demo_artifact_path, pack_artifact_path
from .test_demo_pack_pipelines import PACK_PIPELINES, _pytest_ids
from .test_stub_run_shipped_pipelines import (
    _KNOWN_GAP_PIPELINES,
    DEMO_WORKSPACE_PIPELINES,
    _pipeline_path,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]

#: (pack, stem) -> reason this shipped pack pipeline ships no committed
#: coverage snapshot. Presence of a file is not a decision, so the absence of
#: one is declared here or it is a failure: an accidentally deleted artifact
#: and a deliberately absent one are otherwise indistinguishable, which is
#: exactly what the `pytest.skip("no committed artifact yet")` this replaced
#: made impossible to tell apart.
#:
#: Empty on purpose. Every pipeline that reached this list as a gap had an
#: artifact that the generator could simply produce, so each one was
#: generated and committed rather than excused here. A new entry needs a
#: named reason why generation is impossible, not merely undone.
_PACK_ARTIFACT_GAPS: dict[tuple[str, str], str] = {}

#: Same contract as `_PACK_ARTIFACT_GAPS`, keyed by a demo scenario
#: pipeline's path relative to `demo/pipelines/`.
_DEMO_ARTIFACT_GAPS: dict[str, str] = {
    "personal-hello.yaml": (
        "its `confine` node runs scripts/confine.sh from the `demo-personal` pack, which exists only in the "
        "personal pack source that demo/scripts/personal_pack_demo.py builds at launch; `full_demo_workspace` "
        "does not deploy that pack, so the generator cannot resolve the script and raises at startup validation"
    ),
}


def _tracked_paths(pathspec: str) -> list[str]:
    """Return the repository-relative paths git tracks under ``pathspec``.

    Asserting over the live filesystem instead makes an untracked stray file
    -- a local experiment, a generator run nobody committed -- fail a guard
    whose whole subject is what the repository *ships*. What git tracks is
    that subject.
    """
    result = subprocess.run(
        ["git", "-C", str(_REPO_ROOT), "ls-files", "-z", "--", pathspec],
        capture_output=True,
        text=True,
        check=True,
    )
    return [name for name in result.stdout.split("\0") if name]


class TestPackPipelineArtifactsAreCurrent:
    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_committed_artifact_matches_a_fresh_generation(self, pack, stem, full_demo_workspace):
        if (pack, stem) in _KNOWN_GAP_PIPELINES:
            pytest.skip(f"{pack}/{stem}: known gap, see _KNOWN_GAP_PIPELINES")
        deployed_path = _pipeline_path(full_demo_workspace, pack, stem)
        source_artifact = pack_artifact_path(pack, stem)
        if (pack, stem) in _PACK_ARTIFACT_GAPS:
            pytest.skip(f"{pack}/{stem}: declared gap -- {_PACK_ARTIFACT_GAPS[(pack, stem)]}")
        assert source_artifact.is_file(), (
            f"{pack}/{stem} ships no committed .stub-coverage.json at "
            f"{source_artifact.relative_to(_REPO_ROOT)} -- generate it with "
            f"`artalized-engine stub-coverage-generate`, or declare the gap in "
            f"_PACK_ARTIFACT_GAPS with a named reason"
        )

        # Reconcile against the DEPLOYED copy (bindings/contracts resolve
        # from there) but compare against the COMMITTED source artifact --
        # generate_and_write would overwrite the deployed copy's own fresh
        # artifact, which is not what is being checked here.
        result = reconcile(full_demo_workspace, deployed_path)
        fresh_text = result.artifact.to_json_text()
        committed_text = source_artifact.read_text(encoding="utf-8")
        assert fresh_text == committed_text, (
            f"{pack}/{stem}: committed .stub-coverage.json is stale -- "
            f"regenerate with `artalized-engine stub-coverage-generate`. "
            f"Findings: {[f.to_dict() for f in result.findings]}"
        )


class TestDemoScenarioPipelineArtifactsAreCurrent:
    @pytest.mark.parametrize(
        "rel_path",
        DEMO_WORKSPACE_PIPELINES,
        ids=[str(p) for p in DEMO_WORKSPACE_PIPELINES],
    )
    def test_committed_artifact_matches_a_fresh_generation(self, rel_path, full_demo_workspace):
        deployed_path = full_demo_workspace / ".artalized" / "pipelines" / rel_path
        source_artifact = demo_artifact_path(rel_path)
        if str(rel_path) in _DEMO_ARTIFACT_GAPS:
            pytest.skip(f"{rel_path}: declared gap -- {_DEMO_ARTIFACT_GAPS[str(rel_path)]}")
        assert source_artifact.is_file(), (
            f"{rel_path} ships no committed .stub-coverage.json at "
            f"{source_artifact.relative_to(_REPO_ROOT)} -- generate it with "
            f"`artalized-engine stub-coverage-generate`, or declare the gap in "
            f"_DEMO_ARTIFACT_GAPS with a named reason"
        )

        result = reconcile(full_demo_workspace, deployed_path)
        fresh_text = result.artifact.to_json_text()
        committed_text = source_artifact.read_text(encoding="utf-8")
        assert fresh_text == committed_text, (
            f"{rel_path}: committed .stub-coverage.json is stale -- "
            f"regenerate with `artalized-engine stub-coverage-generate`. "
            f"Findings: {[f.to_dict() for f in result.findings]}"
        )


class TestStubCoverageArtifactsStayOutOfInstallablePacks:
    def test_no_pack_directory_carries_a_stub_coverage_test_input(self):
        offenders = sorted(
            name.removeprefix("packs/")
            for name in _tracked_paths("packs")
            if name.endswith(".stub-coverage.json")
        )
        assert not offenders, (
            "found *.stub-coverage.json test input(s) inside an installable pack "
            f"directory: {offenders} -- these are test inputs, not pack content; "
            "move them under pipeline/tests/stub_coverage_artifacts/packs/<pack>/ "
            "instead (see _stub_coverage_artifacts.pack_artifact_path)"
        )

    def test_pack_root_build_metadata_is_excluded_from_the_distribution(self):
        """A pack's test-project build files must not ship inside the pack.

        The per-pack test suites became their own uv projects so CI could
        reach them, which put a `pyproject.toml` and a `uv.lock` at each pack
        root. `packs-dist/hatch_build.py` excluded only directory NAMES, so
        these root-level files were vendored into the installable artifact --
        the same class of leak as a stub-coverage test input, which the test
        above guards. An installed pack has no use for a resolver lockfile.
        """
        excluded_names = _pack_dist_excluded_root_filenames()
        offenders = sorted(
            name
            for name in _tracked_paths("packs")
            # Exactly `packs/<pack>/<file>` -- a nested pyproject.toml that is
            # genuine pack content is not in scope.
            if len(pathlib.Path(name).parts) == 3
            and pathlib.Path(name).name in {"pyproject.toml", "uv.lock"}
            and pathlib.Path(name).name not in excluded_names
        )
        assert not offenders, (
            "pack-root build metadata would be vendored into the installable "
            f"pack: {offenders} -- add the filename to "
            "packs-dist/hatch_build.py::_EXCLUDED_ROOT_FILENAMES"
        )


def _pack_dist_excluded_root_filenames() -> set[str]:
    """Read `_EXCLUDED_ROOT_FILENAMES` without importing the build hook.

    `packs-dist/hatch_build.py` imports `hatchling`, which is a build-time
    dependency the test environment does not carry, so the constant is read
    from the source rather than imported.
    """
    source = (_REPO_ROOT / "packs-dist" / "hatch_build.py").read_text()
    tree = ast.parse(source)
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if any(getattr(target, "id", "") == "_EXCLUDED_ROOT_FILENAMES" for target in node.targets):
            return set(ast.literal_eval(node.value))
    raise AssertionError("packs-dist/hatch_build.py no longer defines _EXCLUDED_ROOT_FILENAMES")


class TestEveryDeclaredArtifactGapCarriesAReason:
    """A gap list whose entries are bare globs is the skip this replaced,
    wearing a list's clothes."""

    def test_every_pack_gap_has_a_non_empty_reason(self):
        for key, reason in _PACK_ARTIFACT_GAPS.items():
            assert reason and reason.strip(), f"pack gap {key!r} has no stated reason"

    def test_every_demo_gap_has_a_non_empty_reason(self):
        for key, reason in _DEMO_ARTIFACT_GAPS.items():
            assert reason and reason.strip(), f"demo gap {key!r} has no stated reason"

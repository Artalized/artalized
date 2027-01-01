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

"""Staleness guard for the self-dogfooded ``.artalized/`` workspaces (REQ-BUG-002).

This repository dogfoods its own deploy: ``deploy_workspace`` vendors the framework
templates listed in ``_GENERATED_FILES`` into ``.artalized/`` at the repo root and into
``pipeline/.artalized/``, and those copies are committed to git. The committed copies --
not the templates -- are what the server, engine, and editor validators actually read
here, so a template edited during ordinary feature work without a re-deploy leaves the
live copy silently stale. This module asserts every vendored copy is byte-identical to
its source template.

Approach and rationale
----------------------
A **test-suite byte-identity guard** was chosen over the two alternatives:

* **Symlinking** the vendored copies at the canonical templates would break on Windows
  checkouts and would convert real tracked files into links, changing both what the
  server reads and what an external consumer of this repository sees.
* **A pre-commit hook** is not viable as the only enforcement surface: this repository
  ships no ``.pre-commit-config.yaml`` and no ``.github/workflows/``, so a hook would be
  opt-in per developer and routinely bypassed.

The pytest suite is the one enforcement surface that actually runs on every change, and
the repository already uses it for the equivalent bundled-UI-schema guard
(``test_ui_asset_schema_matches_template`` in ``test_pipeline_schema_input_refs.py``).

The guard **fails loudly and never repairs the drift**. A test that rewrote tracked files
as a side effect would hide the very drift it exists to surface, and ``deploy_workspace``
is the single mechanism that should ever write these files.

If a test here fails
--------------------
Do **not** hand-edit the vendored copy under ``.artalized/``. Edit the source template
under ``pipeline/artalized_pipeline/templates/artalized/`` and re-run the deploy for each
dogfooded workspace, then commit the regenerated copies alongside your template change::

    uv run --directory pipeline artalized-engine deploy "$PWD"
    uv run --directory pipeline artalized-engine deploy "$PWD/pipeline"

Scope
-----
Only the generated files enumerated by ``_GENERATED_FILES`` are compared. ``.artalized/VERSION``
is excluded: it records the deployed version string and is written from a value, not copied
from a template. Project-owned content (``nodes/``, ``pipelines/``, ``extended/``,
``bindings/``, ``contracts/``, ``packs/``, ``state.db``) is excluded because
``deploy_workspace`` never writes it.

The cases are derived from ``_GENERATED_FILES`` and ``_DOGFOODED_WORKSPACE_ROOTS`` rather
than from a hand-maintained path list, so adding a new generated template to
``deploy_workspace`` automatically brings it under the guard with no change here.
"""

from pathlib import Path

import pytest

from artalized_pipeline.workspace import _GENERATED_FILES, deploy_workspace

_REPO_ROOT = Path(__file__).resolve().parents[2]

# Workspaces inside this repository whose .artalized/ folder is produced by
# `deploy_workspace` and committed to git.
_DOGFOODED_WORKSPACE_ROOTS = [
    _REPO_ROOT,
    _REPO_ROOT / "pipeline",
]

# Paths under .artalized/ that deploy_workspace never copies from a template and that the
# guard must therefore leave alone.
_NON_TEMPLATE_PATHS = [
    "VERSION",
    "nodes",
    "pipelines",
    "extended",
    "bindings",
    "contracts",
    "packs",
    "state.db",
]

_REMEDIATION = (
    "Edit the source template, then re-run the deploy for this workspace "
    "(`uv run --directory pipeline artalized-engine deploy <absolute workspace path>`) "
    "and commit "
    "the regenerated copy. Never hand-edit the vendored copy under .artalized/."
)


def _generated_file_cases() -> list[tuple[Path, Path, str]]:
    """Every (workspace root, source template, destination) triple under guard."""
    return [
        (workspace_root, source, dest_rel)
        for workspace_root in _DOGFOODED_WORKSPACE_ROOTS
        for source, dest_rel in _GENERATED_FILES
    ]


def _case_id(case: tuple[Path, Path, str]) -> str:
    workspace_root, _source, dest_rel = case
    workspace_name = workspace_root.name if workspace_root != _REPO_ROOT else "<repo-root>"
    return f"{workspace_name}:{dest_rel}"


def drift_report(
    workspace_root: Path,
    generated_files: list[tuple[Path, str]] | None = None,
) -> list[str]:
    """Return one message per vendored copy that differs from its source template.

    An empty list means the workspace is in sync. ``generated_files`` defaults to
    ``deploy_workspace``'s own ``_GENERATED_FILES``; the induced-drift regression test
    passes a synthetic pair so it never touches a real template.
    """
    if generated_files is None:
        generated_files = _GENERATED_FILES
    messages: list[str] = []
    for source, dest_rel in generated_files:
        dest = workspace_root / ".artalized" / dest_rel
        if not dest.exists():
            messages.append(f"missing vendored copy {dest} for template {source}")
            continue
        if dest.read_bytes() != source.read_bytes():
            messages.append(f"{dest} is stale relative to template {source}")
    return messages


def guard_failure(
    workspace_root: Path,
    generated_files: list[tuple[Path, str]] | None = None,
) -> str | None:
    """Return the guard's failure message for a workspace, or ``None`` when it is in sync.

    This is the single comparison path: the parametrized guard over the committed
    workspaces and the induced-drift regression tests both go through it, so a regression
    in path construction or byte comparison cannot leave one green while the other rots.
    """
    messages = drift_report(workspace_root, generated_files)
    if not messages:
        return None
    return (
        f"Self-dogfooded workspace {workspace_root} has drifted from its source templates:\n"
        + "\n".join(f"  - {message}" for message in messages)
        + f"\n{_REMEDIATION}"
    )


class TestDogfoodedWorkspaceFreshness:
    """The committed .artalized/ copies must match the templates they were deployed from."""

    @pytest.mark.parametrize("case", _generated_file_cases(), ids=_case_id)
    def test_vendored_copy_matches_source_template(self, case: tuple[Path, Path, str]) -> None:
        workspace_root, source, dest_rel = case
        failure = guard_failure(workspace_root, [(source, dest_rel)])
        assert failure is None, failure

    def test_guard_failure_message_names_both_paths_and_the_remediation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The message a developer actually sees on drift identifies the vendored copy, the
        template it came from, and how to fix it (AC-001)."""
        source = tmp_path / "template.txt"
        source.write_text("original content\n")
        workspace_root = tmp_path / "workspace"
        workspace_root.mkdir()
        synthetic = [(source, "schemas/template.txt")]
        monkeypatch.setattr("artalized_pipeline.workspace._GENERATED_FILES", synthetic)

        deploy_workspace(workspace_root)
        source.write_text("edited without re-deploying\n")

        failure = guard_failure(workspace_root, synthetic)
        assert failure is not None
        assert str(workspace_root / ".artalized" / "schemas/template.txt") in failure
        assert str(source) in failure
        assert _REMEDIATION in failure

    def test_a_new_generated_file_is_covered_without_editing_this_module(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Adding a template to _GENERATED_FILES brings it under the guard automatically:
        the new destination appears as a case id for every dogfooded workspace."""
        assert _GENERATED_FILES, "deploy_workspace declares no generated files"
        added = (Path("/nonexistent/new-template.json"), "schemas/new-template.json")
        monkeypatch.setitem(globals(), "_GENERATED_FILES", [*_GENERATED_FILES, added])
        case_ids = [_case_id(case) for case in _generated_file_cases()]
        for workspace_root in _DOGFOODED_WORKSPACE_ROOTS:
            workspace_name = workspace_root.name if workspace_root != _REPO_ROOT else "<repo-root>"
            assert f"{workspace_name}:schemas/new-template.json" in case_ids

    @pytest.mark.parametrize("excluded", _NON_TEMPLATE_PATHS)
    def test_version_and_project_owned_content_are_not_guarded(self, excluded: str) -> None:
        """VERSION is written from a value rather than copied, and project-owned content is
        never written by deploy_workspace, so neither may appear among the compared paths."""
        guarded = {dest_rel for _source, dest_rel in _GENERATED_FILES}
        assert excluded not in guarded
        assert not any(dest_rel.startswith(f"{excluded}/") for dest_rel in guarded)

    def test_version_differences_do_not_trip_the_guard(self, tmp_path: Path) -> None:
        """A workspace deployed at a different version string is still in sync."""
        deploy_workspace(tmp_path, artalized_version="9.9.9-divergent")
        assert (tmp_path / ".artalized" / "VERSION").read_text() != (
            _REPO_ROOT / ".artalized" / "VERSION"
        ).read_text()
        assert drift_report(tmp_path) == []

    def test_mutating_a_source_template_fails_the_guard_until_redeploy(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The end-to-end loop the guard exists for: a template edited without a re-deploy
        is reported as drift, and re-running the deploy clears it."""
        source = tmp_path / "template.txt"
        source.write_text("original content\n")
        workspace_root = tmp_path / "workspace"
        workspace_root.mkdir()
        synthetic = [(source, "schemas/template.txt")]
        monkeypatch.setattr("artalized_pipeline.workspace._GENERATED_FILES", synthetic)

        deploy_workspace(workspace_root)
        assert drift_report(workspace_root, synthetic) == []

        source.write_text("edited without re-deploying\n")
        report = drift_report(workspace_root, synthetic)
        assert len(report) == 1
        assert "stale relative to template" in report[0]

        deploy_workspace(workspace_root)
        assert drift_report(workspace_root, synthetic) == []

    def test_missing_vendored_copy_is_reported(self, tmp_path: Path) -> None:
        """A generated file absent from a workspace is drift, not a silent pass."""
        deploy_workspace(tmp_path)
        _source, dest_rel = _GENERATED_FILES[0]
        (tmp_path / ".artalized" / dest_rel).unlink()
        report = drift_report(tmp_path)
        assert len(report) == 1
        assert "missing vendored copy" in report[0]

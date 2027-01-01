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

"""REQ-PLATFORM-075 AC 3 and AC 4: a startup refusal carries each reason with its remedy.

The engine collects every startup error, so a consumer that wants to show a
fix next to each reason must not parse the joined prose. The refusal exposes
structured issues, and the engine CLI persists them on the run row it was
handed by the server.
"""

# ruff: noqa: F811, F401

import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.cli import main
from artalized_pipeline.engine import (
    GENERIC_STARTUP_REMEDY,
    PipelineStartupError,
    StartupIssue,
    issues_of,
    startup_issue_of,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from tests.test_supported_build_identity import (
    _PIPELINE_ID,
    _deploy_manifest,
    _pack_pipeline,
    platform_pack_source,
)

_UNKNOWN_ALIAS = "no-such-tier"


def _refusable_pack_pipeline(workspace: Path, pack_source: Path) -> Path:
    """A pack pipeline refused twice: an unknown model alias and a build outside the range."""
    path = _pack_pipeline(workspace, pack_source, "valid", remedy=False)
    document = yaml.safe_load(path.read_text())
    document["pipeline"]["nodes"]["only"]["model"] = _UNKNOWN_ALIAS
    path.write_text(yaml.dump(document))
    _deploy_manifest(workspace, "v0.31.0-abc1234")
    return path


def _refuse(workspace: Path, path: Path) -> PipelineStartupError:
    with pytest.raises(PipelineStartupError) as refusal:
        validate_pipeline_startup(workspace, path)
    return refusal.value


class TestStartupIssues:
    def test_specific_validators_attach_their_own_remedy(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        path = _refusable_pack_pipeline(tmp_path, platform_pack_source)

        issues = issues_of(_refuse(tmp_path, path))

        by_remedy = {issue.remedy: issue.reason for issue in issues}
        alias_remedy = (
            "use one of haiku, sonnet, opus or add the alias to .artalized/llm_model_mapping.json"
        )
        assert _UNKNOWN_ALIAS in by_remedy[alias_remedy]
        build_remedies = [
            remedy for remedy, reason in by_remedy.items() if "outside the build range" in reason
        ]
        assert len(build_remedies) == 1
        assert "v0.31.0-abc1234" in by_remedy[build_remedies[0]]
        assert "regenerate" not in build_remedies[0]

    def test_exact_build_identity_keeps_the_regenerate_remedy(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        path = _pack_pipeline(tmp_path, platform_pack_source, None)
        _deploy_manifest(tmp_path, "v0.99.0-ffffff0")

        (issue,) = issues_of(_refuse(tmp_path, path))

        assert issue.remedy == "regenerate the pipeline with its provenance 'regenerate' command"
        assert "differs from the deployed" in issue.reason

    def test_any_other_error_carries_the_generic_remedy(self, tmp_path: Path) -> None:
        pipeline_path = tmp_path / "pipeline.yaml"
        pipeline_path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "p",
                        "nodes": {
                            "begin": {"type": "start", "run_lane": "main"},
                            "gone": {
                                "type": "script",
                                "script": "echo hi",
                                "input": {"upstream_output": "${nodes.nope.output}"},
                            },
                        },
                    }
                }
            )
        )

        issues = issues_of(_refuse(tmp_path, pipeline_path))

        assert issues
        assert all(issue.remedy == GENERIC_STARTUP_REMEDY for issue in issues)

    def test_the_joined_message_still_contains_every_reason_and_remedy(
        self, tmp_path: Path, platform_pack_source: Path
    ) -> None:
        path = _refusable_pack_pipeline(tmp_path, platform_pack_source)

        refusal = _refuse(tmp_path, path)

        message = str(refusal)
        assert len(refusal.issues) >= 2
        for issue in refusal.issues:
            assert issue.reason in message
            assert issue.remedy in message

    def test_an_error_raised_without_issues_exposes_one_from_its_message(self) -> None:
        (issue,) = issues_of(PipelineStartupError("prefab 'x:y' is missing"))

        assert issue.reason == "prefab 'x:y' is missing"
        assert issue.remedy == GENERIC_STARTUP_REMEDY

    def test_wrapping_is_idempotent_and_does_not_change_the_text(self) -> None:
        specific = StartupIssue("reason", "do this")

        assert startup_issue_of(specific) is specific
        assert str(startup_issue_of("plain")) == "plain"


def _server_run_row(db_path: Path, workspace: Path) -> str:
    """The run row the server creates before it launches the engine child."""
    store = IdentityStore(db_path)
    branch = store.get_or_create_branch(_PIPELINE_ID, "main")
    run = store.create_run(_PIPELINE_ID, branch["id"], "api", dag_snapshot_id="x")
    store.transition_run(run["id"], RunStatus.RUNNING)
    return run["id"]


class TestEngineCliPersistsTheIssuesOnTheRun:
    def test_a_refused_run_row_carries_the_structured_issues(
        self, tmp_path: Path, platform_pack_source: Path, monkeypatch, capsys
    ) -> None:
        path = _refusable_pack_pipeline(tmp_path, platform_pack_source)
        db_path = tmp_path / "identity.db"
        run_id = _server_run_row(db_path, tmp_path)
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "run",
                str(path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--run-id",
                run_id,
            ],
        )

        with pytest.raises(SystemExit) as exited:
            main()

        assert exited.value.code != 0
        persisted = IdentityStore(db_path).get_run(run_id)
        assert persisted["status"] == "failed"
        assert persisted["failure_kind"] == "configuration_error"
        recorded = json.loads(persisted["validation_errors"])
        assert all(set(entry) == {"reason", "remedy"} for entry in recorded)
        assert any(_UNKNOWN_ALIAS in entry["reason"] for entry in recorded)
        assert any("outside the build range" in entry["reason"] for entry in recorded)
        assert all(entry["remedy"] for entry in recorded)
        assert recorded[0]["reason"] in persisted["failure_reason"]

    def test_secret_shaped_text_is_redacted_before_it_is_stored(self, tmp_path: Path) -> None:
        db_path = tmp_path / "identity.db"
        run_id = _server_run_row(db_path, tmp_path)
        store = IdentityStore(db_path)

        store.transition_run(
            run_id,
            RunStatus.FAILED,
            failure_kind="configuration_error",
            validation_errors=[{"reason": "token=hunter2 leaked", "remedy": "rotate it"}],
        )

        stored = json.loads(store.get_run(run_id)["validation_errors"])
        assert "hunter2" not in stored[0]["reason"]

    def test_validation_errors_require_a_configuration_error(self, tmp_path: Path) -> None:
        db_path = tmp_path / "identity.db"
        run_id = _server_run_row(db_path, tmp_path)

        with pytest.raises(ValueError, match="configuration_error"):
            IdentityStore(db_path).transition_run(
                run_id,
                RunStatus.FAILED,
                failure_kind="node_failure",
                validation_errors=[{"reason": "r", "remedy": "m"}],
            )


class TestMigration:
    def test_an_old_runs_table_gains_the_column_on_open(self, tmp_path: Path) -> None:
        db_path = tmp_path / "identity.db"
        run_id = _server_run_row(db_path, tmp_path)
        with sqlite3.connect(db_path) as conn:
            conn.execute("ALTER TABLE runs DROP COLUMN validation_errors")
            assert "validation_errors" not in {
                row[1] for row in conn.execute("PRAGMA table_info(runs)")
            }

        reopened = IdentityStore(db_path)

        assert reopened.get_run(run_id)["validation_errors"] is None

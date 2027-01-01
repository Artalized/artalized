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

"""CLI tests for `artalized-engine exercise list|run` (REQ-PLATFORM-060)."""

import json
import subprocess

import pytest

from artalized_pipeline.cli import main
from tests.test_exercise_run import _exercise, _write_pipeline


@pytest.fixture
def pipeline(tmp_path):
    return _write_pipeline(
        tmp_path,
        {
            "happy": _exercise(branch="check=success"),
            "wrong-branch": _exercise(branch="check=failure"),
            "bad-check": _exercise(checks=[{"type": "file_exists", "path": "missing.txt"}]),
        },
    )


class TestExerciseCli:
    def _argv(self, monkeypatch, *args):
        monkeypatch.setattr("sys.argv", ["artalized-engine", "exercise", *args])

    def test_list_json(self, tmp_path, pipeline, monkeypatch, capsys):
        self._argv(monkeypatch, "list", str(pipeline), "--format", "json")
        main()
        rows = json.loads(capsys.readouterr().out)
        assert {row["name"] for row in rows} == {"happy", "wrong-branch", "bad-check"}

    def test_run_passing_exits_zero_and_prints_ran_skipped(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        self._argv(monkeypatch, "run", str(pipeline), "happy", "--binding-profile", "mock")
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        out = capsys.readouterr().out
        assert "ran:" in out and "skipped:" in out

    def test_run_all_exits_non_zero_when_any_fails(self, tmp_path, pipeline, monkeypatch, capsys):
        self._argv(monkeypatch, "run", str(pipeline), "--all", "--format", "json")
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1
        reports = json.loads(capsys.readouterr().out)
        assert {r["exercise"]: r["passed"] for r in reports} == {
            "happy": True,
            "wrong-branch": False,
            "bad-check": False,
        }


def _write_recording_preparation(directory, log_path, commit_marker=False):
    """An executable that logs its argument and what the repo held when it ran."""
    script = directory / "record-preparation.sh"
    commit_lines = (
        "git add marker.txt && git -c commit.gpgsign=false -c user.name=t -c user.email=t@t "
        'commit -q -m "prepare"\n'
        if commit_marker
        else ""
    )
    script.write_text(
        "#!/bin/sh\n"
        f'printf "%s|%s\\n" "$1" "$(ls "$1" | tr "\\n" " ")" >> "{log_path}"\n'
        "echo prepared > marker.txt\n" + commit_lines
    )
    script.chmod(0o755)
    return script


class TestExercisePrepareOption:
    def _argv(self, monkeypatch, *args):
        monkeypatch.setattr("sys.argv", ["artalized-engine", "exercise", *args])

    def test_prepare_runs_once_after_overlays_and_before_the_baseline(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        overlay = tmp_path / "extra-content"
        overlay.mkdir()
        (overlay / "note.txt").write_text("overlay\n")
        log_path = tmp_path / "prepare.log"
        script = _write_recording_preparation(tmp_path, log_path, commit_marker=True)
        self._argv(
            monkeypatch,
            "run",
            str(pipeline),
            "happy",
            "--binding-profile",
            "mock",
            "--overlay",
            str(overlay),
            "--prepare",
            str(script),
            "--keep-workspace",
            "--format",
            "json",
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        report = json.loads(capsys.readouterr().out)[0]
        lines = log_path.read_text().splitlines()
        assert len(lines) == 1
        repo_path, listing = lines[0].split("|")
        assert repo_path.endswith("/repo")
        assert "extra-content" in listing
        baseline_files = subprocess.run(
            ["git", "-C", report["baseline"], "show", "HEAD:marker.txt"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert baseline_files.stdout.strip() == "prepared"

    def test_absent_prepare_option_leaves_the_run_unchanged(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        self._argv(
            monkeypatch,
            "run",
            str(pipeline),
            "happy",
            "--binding-profile",
            "mock",
            "--format",
            "json",
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        report = json.loads(capsys.readouterr().out)[0]
        assert report["passed"] and report["run_status"] == "completed"
        assert "on_success" in report["nodes_ran"]

    def test_failing_prepare_fails_the_run_with_a_named_error(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        script = tmp_path / "failing-preparation.sh"
        script.write_text("#!/bin/sh\necho 'cannot deploy fixture' >&2\nexit 7\n")
        script.chmod(0o755)
        self._argv(
            monkeypatch,
            "run",
            str(pipeline),
            "happy",
            "--binding-profile",
            "mock",
            "--prepare",
            str(script),
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1
        error = capsys.readouterr().err
        assert "failing-preparation.sh" in error
        assert "exit code 7" in error
        assert "cannot deploy fixture" in error

    def test_prepare_option_is_repeatable_and_runs_in_order(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        order_path = tmp_path / "order.log"
        scripts = []
        for label in ("first", "second"):
            script = tmp_path / f"{label}.sh"
            script.write_text(f'#!/bin/sh\necho {label} >> "{order_path}"\n')
            script.chmod(0o755)
            scripts.append(script)
        self._argv(
            monkeypatch,
            "run",
            str(pipeline),
            "happy",
            "--binding-profile",
            "mock",
            "--prepare",
            str(scripts[0]),
            "--prepare",
            str(scripts[1]),
        )
        with pytest.raises(SystemExit):
            main()
        assert order_path.read_text().split() == ["first", "second"]

    def test_prepare_command_carries_arguments_and_the_exercise_identity(
        self, tmp_path, pipeline, monkeypatch, capsys
    ):
        record_path = tmp_path / "identity.log"
        script = tmp_path / "identity.sh"
        script.write_text(
            "#!/bin/sh\n"
            f'echo "$1|$2|$ARTALIZED_EXERCISE|$ARTALIZED_EXERCISE_PIPELINE" >> "{record_path}"\n'
        )
        script.chmod(0o755)
        self._argv(
            monkeypatch,
            "run",
            str(pipeline),
            "happy",
            "--binding-profile",
            "mock",
            "--prepare",
            f"{script} fixed-argument",
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        fixed_argument, repo_path, exercise_name, pipeline_path = (
            record_path.read_text().strip().split("|")
        )
        assert fixed_argument == "fixed-argument"
        assert repo_path.endswith("/repo")
        assert exercise_name == "happy"
        assert pipeline_path == str(pipeline)

    def test_prepare_relative_program_keeps_a_symlinked_path(self, tmp_path, monkeypatch):
        from artalized_pipeline.cli import _absolute_command

        real_program = tmp_path / "real-tool.sh"
        real_program.write_text("#!/bin/sh\n")
        link = tmp_path / "link-tool"
        link.symlink_to(real_program)
        monkeypatch.chdir(tmp_path)

        assert _absolute_command("./link-tool --flag") == f"{link} --flag"
        assert _absolute_command("bare-name --flag") == "bare-name --flag"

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

"""The engine runs a confined step's exercises for it, and only what a measurement needs."""

import fcntl
import json
import resource
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

from artalized_pipeline import exercise_broker, exercise_run
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.exercise_broker import (
    SOCKET_ENV_VAR,
    ExerciseBroker,
    ExerciseRequestRefused,
    build_command,
    parse_request,
    refuse_unsafe_content,
    request_exercise,
)
from artalized_pipeline.node_capabilities import (
    NODE_CAPABILITY_RUN_EXERCISES_ENV_VAR,
    NodeCapabilities,
    convey,
    load_capability_policy,
    parse_node_capabilities,
)
from artalized_pipeline.runner import NodeExecutionError, _apply_exercise_broker

_RECIPE = {"commits": [{"message": "init", "files": {"a.txt": "one"}}]}


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    pipelines = root / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "changelog.yaml").write_text("pipeline: {}\n", encoding="utf-8")
    _write_exercise(root, {"recipe": _RECIPE})
    return root


def _write_exercise(root: Path, snapshot: dict) -> None:
    exercise = {
        "trigger_inputs": {},
        "workspace_snapshot": snapshot,
        "checks": [{"type": "run_status", "equals": "completed"}],
    }
    document = {"schema_version": 1, "exercises": {"first": exercise}}
    path = root / ".artalized" / "pipelines" / "changelog.exercises.json"
    path.write_text(json.dumps(document), encoding="utf-8")


def _request(root: Path, **changes: object) -> dict:
    return {
        "pipeline": ".artalized/pipelines/changelog.yaml",
        "name": "first",
        "workspace": str(root),
        "scratch_root": str(root / ".artalized" / "improver"),
        **changes,
    }


class TestRequest:
    def test_a_measurement_is_accepted_and_never_runs_the_checks(self, workspace: Path) -> None:
        request = parse_request(_request(workspace, binding_profile="mock"), workspace)
        refuse_unsafe_content(request, workspace)

        command = build_command(request, workspace, None)

        assert "--no-assert" in command
        assert "--prepare" not in command
        assert command[command.index("--binding-profile") + 1] == "mock"

    @pytest.mark.parametrize(
        "changes",
        [
            {"prepare": "touch /tmp/x"},
            {"workspace": "/"},
            {"scratch_root": "/tmp"},
            {"overlays": ["../elsewhere"]},
            {"pipeline": "/etc/passwd"},
            {"pipeline": ".artalized/pipelines/missing.yaml"},
            {"name": "--all"},
            {"name": ""},
            {"pack": "--config-root"},
            {"binding_profile": "other"},
        ],
    )
    def test_anything_beyond_a_measurement_is_refused(self, workspace: Path, changes: dict) -> None:
        with pytest.raises(ExerciseRequestRefused):
            parse_request(_request(workspace, **changes), workspace)

    def test_a_link_out_of_the_project_is_refused(self, workspace: Path, tmp_path: Path) -> None:
        (tmp_path / "secret").write_text("private", encoding="utf-8")
        (workspace / ".artalized" / "pipelines" / "notes").symlink_to(tmp_path / "secret")

        with pytest.raises(ExerciseRequestRefused, match="leads out of the project"):
            refuse_unsafe_content(parse_request(_request(workspace), workspace), workspace)

    def test_a_starting_repository_outside_the_project_is_refused(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        _write_exercise(workspace, {"path": str(tmp_path / "other-repository")})

        with pytest.raises(ExerciseRequestRefused):
            refuse_unsafe_content(parse_request(_request(workspace), workspace), workspace)


def _broker(workspace: Path, scratch: Path, program: str) -> ExerciseBroker:
    return ExerciseBroker(
        workspace=workspace,
        scratch_dir=scratch,
        config_root_path=None,
        environment={"PATH": "/usr/bin:/bin"},
        command_builder=lambda *_arguments: [sys.executable, "-c", program],
    )


class TestBroker:
    def test_the_step_gets_the_answer_of_the_run(self, workspace: Path, tmp_path: Path) -> None:
        program = "import sys; print('report'); print('note', file=sys.stderr); sys.exit(3)"

        with _broker(workspace, tmp_path, program) as broker:
            answer = request_exercise(broker.socket_path, _request(workspace))

        assert (answer.exit_code, answer.stdout, answer.stderr) == (3, "report\n", "note\n")
        assert not broker.socket_path.exists()

    def test_a_refusal_reaches_the_step_and_nothing_runs(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        marker = tmp_path / "ran"

        with _broker(workspace, tmp_path, f"open({str(marker)!r}, 'w')") as broker:
            answer = request_exercise(broker.socket_path, _request(workspace, name="--all"))

        assert answer.exit_code != 0
        assert "is not a name" in answer.stderr
        assert not marker.exists()

    def test_the_end_of_the_step_stops_a_run_that_goes_on(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        started = tmp_path / "started"
        program = f"import time; open({str(started)!r}, 'w').close(); time.sleep(60)"
        failures: list[BaseException] = []

        def ask(socket_path: Path) -> None:
            try:
                request_exercise(socket_path, _request(workspace))
            except ConnectionError as error:
                failures.append(error)

        beginning = time.monotonic()
        with _broker(workspace, tmp_path, program) as broker:
            step = threading.Thread(target=ask, args=(broker.socket_path,))
            step.start()
            while not started.exists() and time.monotonic() - beginning < 20:
                time.sleep(0.02)
        step.join(timeout=20)

        assert started.exists()
        assert len(failures) == 1
        assert time.monotonic() - beginning < 40

    def test_a_caller_is_watched_in_a_process_with_many_open_files(self) -> None:
        high_descriptor = 1100
        soft_limit, hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft_limit, 2048), hard_limit))
        try:
            caller, accepted = socket.socketpair()
            with caller, accepted:
                descriptor = fcntl.fcntl(accepted, fcntl.F_DUPFD_CLOEXEC, high_descriptor)
                with socket.socket(fileno=descriptor) as connection:
                    assert not ExerciseBroker._caller_left(connection)
                    caller.close()
                    assert ExerciseBroker._caller_left(connection)
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft_limit, hard_limit))


class TestCapability:
    def test_the_declaration_is_conveyed_unless_the_operator_denies_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        declared = parse_node_capabilities("measure", {"run_exercises": True})
        assert declared == NodeCapabilities(run_exercises=True)
        assert convey(declared, load_capability_policy(), {}).run_exercises

        monkeypatch.setenv(NODE_CAPABILITY_RUN_EXERCISES_ENV_VAR, "deny")
        conveyed = convey(declared, load_capability_policy(), {})

        assert not conveyed.run_exercises
        assert any("run_exercises" in reason for reason in conveyed.withheld)

    def test_a_script_that_artalized_does_not_ship_is_refused(self, tmp_path: Path) -> None:
        script = tmp_path / "measure.py"
        script.write_text("", encoding="utf-8")

        with pytest.raises(NodeExecutionError, match="only for the packs that Artalized includes"):
            _apply_exercise_broker(
                None,
                node=type("Node", (), {"id": "measure"})(),
                script_path=script,
                resources=None,
                environment={},
                scratch_run_id="run",
                workspace_root=tmp_path,
            )

    def test_only_a_step_with_a_broker_asks_for_one(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv(SOCKET_ENV_VAR, raising=False)
        assert exercise_broker.broker_socket() is None

        monkeypatch.setenv(SOCKET_ENV_VAR, "/run/broker.sock")
        assert exercise_broker.broker_socket() == Path("/run/broker.sock")


def test_an_external_config_root_brings_the_repositorys_own_pipelines(
    workspace: Path, tmp_path: Path
) -> None:
    bind_config_root(workspace, tmp_path / "configuration")
    try:
        paths = exercise_run.caller_content_paths(workspace)
    finally:
        unbind_config_root(workspace)

    assert workspace / ".artalized" / "pipelines" in paths

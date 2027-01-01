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

"""Unit coverage for the shared restart request builder.

The builder owns the wire shape of ``admin_restart``; any change here must
be intentional because the ``artalized server restart`` subcommand routes through it.
"""

from artalized_cli.server_lifecycle import (
    RESTART_RESPONSE_TYPES,
    RunningPipelineSummary,
    ServerIdentity,
    build_restart_request,
    format_running_pipelines,
    parse_restart_warning,
    parse_server_identity,
)


class TestRequestBuilders:
    def test_build_restart_request_default_does_not_confirm(self) -> None:
        assert build_restart_request() == {
            "type": "admin_restart",
            "confirm": False,
        }

    def test_build_restart_request_with_confirm_sets_the_flag(self) -> None:
        assert build_restart_request(confirm=True) == {
            "type": "admin_restart",
            "confirm": True,
        }


class TestResponseTypeTuples:
    def test_restart_tuple_includes_initiated_warning_and_error(self) -> None:
        assert "admin_restart_initiated" in RESTART_RESPONSE_TYPES
        assert "restart_warning" in RESTART_RESPONSE_TYPES
        assert "error" in RESTART_RESPONSE_TYPES


class TestParseRestartWarning:
    def test_parses_full_entries(self) -> None:
        payload = {
            "type": "restart_warning",
            "running_pipelines": [
                {
                    "pipeline_id": "p1",
                    "name": "development",
                    "workspace_path": "/tmp/ws1",
                },
                {
                    "pipeline_id": "p2",
                    "name": "validate",
                    "workspace_path": "/tmp/ws2",
                },
            ],
        }
        result = parse_restart_warning(payload)
        assert result == [
            RunningPipelineSummary(
                pipeline_id="p1",
                name="development",
                workspace_path="/tmp/ws1",
            ),
            RunningPipelineSummary(
                pipeline_id="p2",
                name="validate",
                workspace_path="/tmp/ws2",
            ),
        ]

    def test_missing_running_pipelines_yields_empty_list(self) -> None:
        assert parse_restart_warning({"type": "restart_warning"}) == []

    def test_partial_entries_tolerate_missing_fields(self) -> None:
        result = parse_restart_warning(
            {
                "running_pipelines": [{"pipeline_id": "p1"}],
            }
        )
        assert result == [RunningPipelineSummary(pipeline_id="p1", name="", workspace_path="")]


class TestFormatRunningPipelines:
    def test_renders_one_line_per_entry_with_workspace(self) -> None:
        rendered = format_running_pipelines(
            [
                RunningPipelineSummary(
                    pipeline_id="p1",
                    name="development",
                    workspace_path="/tmp/ws1",
                ),
            ]
        )
        assert "- development [/tmp/ws1]" in rendered

    def test_two_runs_of_one_pipeline_are_told_apart(self) -> None:
        runs = [
            {"run_id": run_id, "pipeline_id": "p1", "name": "dev", "workspace_path": "/ws"}
            for run_id in ("run-1", "run-2")
        ]
        rendered = format_running_pipelines(parse_restart_warning({"running_pipelines": runs}))
        assert rendered.splitlines() == ["  - dev [/ws] (run run-1)", "  - dev [/ws] (run run-2)"]

    def test_falls_back_to_pipeline_id_when_name_missing(self) -> None:
        rendered = format_running_pipelines(
            [
                RunningPipelineSummary(pipeline_id="p1", name="", workspace_path=""),
            ]
        )
        assert "- p1" in rendered

    def test_empty_list_renders_placeholder(self) -> None:
        assert "no pipeline details reported" in format_running_pipelines([])


class TestRestartIdentity:
    def test_check_only_request_carries_the_flag(self) -> None:
        assert build_restart_request(confirm=True, check_only=True) == {
            "type": "admin_restart",
            "confirm": True,
            "check_only": True,
        }

    def test_restart_tuple_includes_the_check_only_acknowledgement(self) -> None:
        assert "admin_restart_allowed" in RESTART_RESPONSE_TYPES

    def test_parses_pid_and_start_time(self) -> None:
        identity = parse_server_identity(
            {"type": "server.info", "server_pid": 12, "server_started_at": 1700000000.5}
        )

        assert identity == ServerIdentity(pid=12, started_at=1700000000.5)

    def test_a_server_without_the_fields_has_no_identity(self) -> None:
        assert parse_server_identity({"type": "server.info"}) is None

    def test_an_error_reply_has_no_identity(self) -> None:
        assert (
            parse_server_identity({"type": "error", "server_pid": 1, "server_started_at": 1.0})
            is None
        )

    def test_malformed_fields_have_no_identity(self) -> None:
        payload = {"type": "server.info", "server_pid": "12", "server_started_at": 1.0}

        assert parse_server_identity(payload) is None
        assert (
            parse_server_identity(
                {"type": "server.info", "server_pid": True, "server_started_at": 1}
            )
            is None
        )

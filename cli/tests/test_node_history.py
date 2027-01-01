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

"""Coverage for ``art node-history`` (REQ-SERVER-039 AC-002)."""

import argparse
import io
import json
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import node_history as node_history_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_IDENTITY = "pack:pipe/build"

_LIST = {
    "type": "node_history",
    "node_identity": _IDENTITY,
    "executions": [
        {
            "node_run_id": "nr-2",
            "run_id": "run-2",
            "status": "failed",
            "start_timestamp": "2026-10-02T10:00:00+00:00",
            "duration_seconds": 3.5,
            "attempt": 2,
            "definition_hash": "abcdef1234567890",
            "served_model": "m1",
            "total_tokens": 120,
        },
        {
            "node_run_id": "nr-1",
            "run_id": "run-1",
            "status": "completed",
            "start_timestamp": "2026-10-01T10:00:00+00:00",
            "duration_seconds": None,
            "attempt": 1,
            "definition_hash": "abcdef1234567890",
            "served_model": None,
            "total_tokens": None,
        },
    ],
    "next_cursor": "cur-2",
}

_DETAIL = {
    "type": "node_history_execution",
    "node_run_id": "nr-2",
    "run_id": "run-2",
    "node_identity": _IDENTITY,
    "status": "failed",
    "inputs": {"x": 1},
    "output": "out",
    "failure_reason": "boom",
    "failure_diagnostic": "trace",
    "retries": 1,
    "watchdog_recoveries": 0,
    "turns": [
        {
            "turn_index": 0,
            "turn_kind": "assistant",
            "tool_name": None,
            "prompt_source": "main",
            "input_tokens": 5,
            "output_tokens": 7,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
        }
    ],
}


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _client(responses: dict[str, dict], projects: bool = True) -> FakeServerClient:
    script = {message_type: (lambda _msg, r=r: r) for message_type, r in responses.items()}
    script["list_projects"] = lambda _msg: {
        "type": "projects_list",
        "projects": (
            [{"id": _PROJECT_ID, "name": "p", "workspace_path": str(_WORKSPACE.resolve())}]
            if projects
            else []
        ),
    }
    return FakeServerClient(script)


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = node_history_command.run(
        _parse(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _list_request(client: FakeServerClient) -> dict:
    return next(r for r in client.sent_requests if r["type"] == "node_history.list")


def test_list_sends_identity_and_all_filters() -> None:
    client = _client({"node_history.list": _LIST})

    _invoke(
        [
            "node-history", _IDENTITY, "--status", "failed", "--since", "2026-10-01",
            "--until", "2026-10-03", "--definition-hash", "h", "--pack-revision", "rev",
            "--model", "m1", "--binding-profile", "mock", "--run", "run-2", "--depth", "1",
            "--min-duration", "1.5", "--max-duration", "9", "--min-tokens", "10",
            "--max-tokens", "500", "--limit", "5", "--cursor", "cur-1",
        ],
        client,
    )  # fmt: skip

    request = _list_request(client)
    assert request["project_id"] == _PROJECT_ID
    assert request["identity"] == _IDENTITY
    assert request["limit"] == 5
    assert request["cursor"] == "cur-1"
    assert request["filters"] == {
        "status": "failed",
        "started_after": "2026-10-01",
        "started_before": "2026-10-03",
        "definition_hash": "h",
        "pack_revision": "rev",
        "served_model": "m1",
        "binding_profile": "mock",
        "run_id": "run-2",
        "sub_run_depth": 1,
        "min_duration_seconds": 1.5,
        "max_duration_seconds": 9.0,
        "min_tokens": 10,
        "max_tokens": 500,
    }


def test_list_without_filters_sends_empty_filters() -> None:
    client = _client({"node_history.list": _LIST})

    _invoke(["node-history", _IDENTITY], client)

    assert _list_request(client)["filters"] == {}


def test_list_renders_table_and_next_cursor() -> None:
    code, out, _err = _invoke(["node-history", _IDENTITY], _client({"node_history.list": _LIST}))

    assert code == EXIT_OK
    assert "nr-2" in out and "failed" in out and "120" in out
    assert "next cursor: cur-2" in out


def test_list_json_is_verbatim() -> None:
    code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--json"], _client({"node_history.list": _LIST})
    )

    assert code == EXIT_OK
    assert json.loads(out) == _LIST


def test_list_empty_state() -> None:
    empty = {"type": "node_history", "node_identity": _IDENTITY, "executions": []}

    code, out, _err = _invoke(["node-history", _IDENTITY], _client({"node_history.list": empty}))

    assert code == EXIT_OK
    assert "No executions" in out


def test_show_sends_get_and_renders_detail() -> None:
    client = _client({"node_history.get": _DETAIL})

    code, out, _err = _invoke(["node-history", "show", "nr-2"], client)

    assert code == EXIT_OK
    assert {
        "type": "node_history.get",
        "project_id": _PROJECT_ID,
        "node_run_id": "nr-2",
    } in client.sent_requests
    assert "boom" in out and "trace" in out and "retries: 1" in out
    assert "assistant" in out


def test_detail_prints_the_failure_class_beside_the_cause() -> None:
    diagnostic = json.dumps(
        {
            "failure_class": "tool_permission_denied",
            "configuration_finding_detail": "the agent's permission mode denied Write /out/r.md",
        }
    )
    detail = {**_DETAIL, "failure_diagnostic": diagnostic}

    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": detail})
    )

    assert (
        "failure_class: tool_permission_denied -- the agent's permission mode denied Write /out/r.md"
        in out
    )


def test_detail_without_a_failure_class_prints_no_class_line() -> None:
    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": _DETAIL})
    )

    assert "failure_class" not in out


def test_detail_prints_why_an_enabled_watchdog_did_not_attempt_recovery() -> None:
    summary = (
        "Agent Watchdog recovery not attempted: environmental failure class "
        "git_remote_unavailable: the remote refused the push"
    )
    detail = {
        **_DETAIL,
        "watchdog_not_attempted": {
            "reason": "environmental_class",
            "failure_class": "git_remote_unavailable",
            "detail": "the remote refused the push",
            "summary": summary,
        },
    }

    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": detail})
    )

    assert f"watchdog_not_attempted: {summary}" in out


def test_detail_without_a_not_attempted_reason_prints_no_such_line() -> None:
    detail = {**_DETAIL, "watchdog_not_attempted": None}

    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": detail})
    )

    assert "watchdog_not_attempted" not in out


def test_detail_prints_when_the_engine_ended_a_stalled_agent_process() -> None:
    detail = {**_DETAIL, "stall_terminated_at": "2026-01-01T00:00:09Z"}

    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": detail})
    )

    assert "stall_terminated_at: 2026-01-01T00:00:09Z" in out


def test_detail_without_a_stall_termination_prints_no_stall_line() -> None:
    _code, out, _err = _invoke(
        ["node-history", "show", "nr-2"], _client({"node_history.get": _DETAIL})
    )

    assert "stall_terminated_at" not in out


def test_show_json_is_verbatim() -> None:
    code, out, _err = _invoke(
        ["node-history", "show", "nr-2", "--json"], _client({"node_history.get": _DETAIL})
    )

    assert code == EXIT_OK
    assert json.loads(out) == _DETAIL


def test_not_found_maps_to_input_exit() -> None:
    error = {"type": "error", "code": "not_found", "message": "gone"}

    code, _out, err = _invoke(["node-history", "show", "x"], _client({"node_history.get": error}))

    assert code == EXIT_INPUT
    assert "gone" in err


def test_invalid_request_maps_to_server_exit() -> None:
    error = {"type": "error", "code": "invalid_request", "message": "bad cursor"}

    code, _out, err = _invoke(["node-history", _IDENTITY], _client({"node_history.list": error}))

    assert code == EXIT_OTHER_SERVER
    assert "bad cursor" in err


def test_unregistered_workspace_is_an_input_error() -> None:
    code, _out, err = _invoke(
        ["node-history", _IDENTITY], _client({"node_history.list": _LIST}, projects=False)
    )

    assert code == EXIT_INPUT
    assert "no_project" in err


def test_listing_prints_the_definition_hash_needed_by_the_hash_filter():
    """Regression: the table omitted the hash, so `--definition-hash` had no visible value."""
    code, out, _ = _invoke(["node-history", _IDENTITY], _client({"node_history.list": _LIST}))
    assert code == 0
    header, first_row = out.splitlines()[:2]
    assert header.split()[-1] == "definition_hash"
    assert first_row.split()[-1] == "abcdef1234567890"


def test_detail_prints_the_definition_hash():
    detail = {**_DETAIL, "definition_hash": "abcdef1234567890"}
    code, out, _ = _invoke(["node-history", "show", "nr-2"], _client({"node_history.get": detail}))
    assert code == 0
    assert "definition_hash: abcdef1234567890" in out


def _block(execution_count: int, failure_rate: float | None, p95: float | None) -> dict:
    kinds = ("input", "output", "cache_creation", "cache_read", "thinking", "total")
    return {
        "execution_count": execution_count,
        "status_counts": {"completed": 20, "failed": 4, "cancelled": 0, "skipped": 0, "other": 0},
        "failure_rate": failure_rate,
        "duration_seconds": {"p50": 3.2, "p95": p95, "max": 4.4, "sample_count": execution_count},
        "tokens": {
            kind: {"total": 1200, "mean": 50.0, "reported_count": 24}
            if kind in ("input", "total")
            else {"total": 0, "mean": None, "reported_count": 0}
            for kind in kinds
        },
        "cost": {"total": None, "mean": None, "reported_count": 0},
        "retry_rate": 0.25,
        "watchdog_recovery_rate": 0.0,
        "watchdog_recoveries": 2,
    }


_ANALYTICS = {
    "type": "node_history_analytics",
    "node_identity": _IDENTITY,
    "filters": {},
    "aggregates": _block(24, 0.1667, 4.3),
    "series": [],
    "series_truncated": False,
}

_DELTA = {
    "failure_rate": {"absolute": -0.1, "relative": -0.6},
    "duration_seconds.p50": {"absolute": 0.5, "relative": 0.15},
    "duration_seconds.p95": {"absolute": None, "relative": None},
}

_COMPARISON = {
    "type": "node_history_comparison",
    "node_identity": _IDENTITY,
    "min_sample": 5,
    "a": {"hash_prefix": "aa", "definition_hash": "aa11", "aggregates": _block(12, 0.25, 4.3)},
    "b": {"hash_prefix": "bb", "definition_hash": "bb22", "aggregates": _block(12, 0.1, None)},
    "delta": _DELTA,
    "reason": None,
}

_NO_DELTA_REASON = "side B has 3 executions, below the minimum sample of 5"
_COMPARISON_SHORT = {
    **_COMPARISON,
    "b": {"hash_prefix": "bb", "definition_hash": "bb22", "aggregates": _block(3, None, None)},
    "delta": None,
    "reason": _NO_DELTA_REASON,
}


def _request_of(client: FakeServerClient, message_type: str) -> dict:
    return next(r for r in client.sent_requests if r["type"] == message_type)


def test_stats_sends_analytics_request_with_filters() -> None:
    client = _client({"node_history.analytics": _ANALYTICS})

    code, _out, _err = _invoke(
        ["node-history", _IDENTITY, "--stats", "--status", "failed", "--depth", "1"], client
    )

    assert code == EXIT_OK
    assert _request_of(client, "node_history.analytics") == {
        "type": "node_history.analytics",
        "project_id": _PROJECT_ID,
        "identity": _IDENTITY,
        "filters": {"status": "failed", "sub_run_depth": 1},
    }


def test_stats_renders_metric_table() -> None:
    _code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--stats"], _client({"node_history.analytics": _ANALYTICS})
    )

    rows = {line.split()[0]: line.split()[1:] for line in out.splitlines()}
    assert rows["metric"] == ["value"]
    assert rows["executions"] == ["24"]
    assert rows["failure_rate"] == ["16.67%"]
    assert rows["duration_p95_s"] == ["4.3"]
    assert rows["tokens_input_total"] == ["1200"]
    assert rows["tokens_output_mean"] == ["-"]
    assert rows["cost"] == ["not", "reported"]
    assert rows["retry_rate"] == ["25.00%"]
    assert rows["watchdog_recoveries"] == ["2"]


def test_stats_json_is_verbatim() -> None:
    code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--stats", "--json"],
        _client({"node_history.analytics": _ANALYTICS}),
    )

    assert code == EXIT_OK
    assert json.loads(out) == _ANALYTICS


def test_stats_error_prints_code_and_message() -> None:
    error = {"type": "error", "code": "invalid_request", "message": "unknown filter"}

    code, _out, err = _invoke(
        ["node-history", _IDENTITY, "--stats"], _client({"node_history.analytics": error})
    )

    assert code == EXIT_OTHER_SERVER
    assert "error[invalid_request]: unknown filter" in err


def test_compare_sends_hashes_min_sample_and_filters() -> None:
    client = _client({"node_history.compare": _COMPARISON})

    code, _out, _err = _invoke(
        [
            "node-history", _IDENTITY, "--compare", "aa", "bb", "--min-sample", "3",
            "--model", "m1",
        ],
        client,
    )  # fmt: skip

    assert code == EXIT_OK
    assert _request_of(client, "node_history.compare") == {
        "type": "node_history.compare",
        "project_id": _PROJECT_ID,
        "identity": _IDENTITY,
        "hash_a": "aa",
        "hash_b": "bb",
        "filters": {"served_model": "m1"},
        "min_sample": 3,
    }


def test_compare_omits_min_sample_when_not_given() -> None:
    client = _client({"node_history.compare": _COMPARISON})

    _invoke(["node-history", _IDENTITY, "--compare", "aa", "bb"], client)

    request = _request_of(client, "node_history.compare")
    assert "min_sample" not in request
    assert request["filters"] == {}


def test_compare_renders_columns_and_delta() -> None:
    _code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aa", "bb"],
        _client({"node_history.compare": _COMPARISON}),
    )

    lines = out.splitlines()
    assert lines[0].split() == ["metric", "A", "B", "delta", "relative"]
    rows = {line.split()[0]: line.split()[1:] for line in lines[1:]}
    assert rows["failure_rate"] == ["25.00%", "10.00%", "-10.00%", "-60.00%"]
    assert rows["duration_p50_s"] == ["3.2", "3.2", "+0.5", "+15.00%"]
    assert rows["duration_p95_s"] == ["4.3", "-", "-", "-"]
    assert not any(line.startswith("no delta") for line in lines)


def test_compare_without_delta_prints_values_and_reason() -> None:
    _code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aa", "bb"],
        _client({"node_history.compare": _COMPARISON_SHORT}),
    )

    lines = out.splitlines()
    assert lines[-1] == f"no delta: {_NO_DELTA_REASON}"
    rows = {line.split()[0]: line.split()[1:] for line in lines[1:-1]}
    assert rows["executions"] == ["12", "3"]
    assert rows["failure_rate"] == ["25.00%", "-"]


def test_compare_json_is_verbatim() -> None:
    _code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aa", "bb", "--json"],
        _client({"node_history.compare": _COMPARISON_SHORT}),
    )

    assert json.loads(out) == _COMPARISON_SHORT


def test_stats_and_compare_together_is_a_usage_error() -> None:
    client = _client({})

    code, _out, err = _invoke(
        ["node-history", _IDENTITY, "--stats", "--compare", "aa", "bb"], client
    )

    assert code == EXIT_INPUT
    assert "usage" in err
    assert not any(r["type"].startswith("node_history.") for r in client.sent_requests)


def test_stats_or_compare_with_show_is_a_usage_error() -> None:
    for flags in (["--stats"], ["--compare", "aa", "bb"]):
        code, _out, err = _invoke(["node-history", "show", "nr-2", *flags], _client({}))

        assert code == EXIT_INPUT
        assert "usage" in err


def test_compare_with_definition_hash_is_a_usage_error() -> None:
    client = _client({})

    code, _out, err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aa", "bb", "--definition-hash", "h"], client
    )

    assert code == EXIT_INPUT
    assert "--definition-hash" in err
    assert not any(r["type"].startswith("node_history.") for r in client.sent_requests)


def test_include_replays_adds_the_filter_only_when_given() -> None:
    client = _client({"node_history.list": _LIST})

    _invoke(["node-history", _IDENTITY, "--include-replays"], client)

    assert _list_request(client)["filters"] == {"include_replays": True}


def test_include_replays_reaches_the_analytics_filters() -> None:
    client = _client({"node_history.analytics": {"type": "node_history_analytics"}})

    _invoke(["node-history", _IDENTITY, "--stats", "--include-replays"], client)

    request = next(r for r in client.sent_requests if r["type"] == "node_history.analytics")
    assert request["filters"] == {"include_replays": True}


def test_compare_lists_the_stored_replay_comparisons() -> None:
    comparison = {
        "type": "node_history_comparison",
        "a": {"aggregates": {"execution_count": 3}},
        "b": {"aggregates": {"execution_count": 3}},
        "delta": None,
        "reason": "below sample",
        "replay_comparisons": [
            {
                "id": "cmp-9",
                "status": "completed",
                "dispatch_class": "sampled",
                "samples_per_side": 3,
                "definition_hash_a": "aaaa",
                "definition_hash_b": "bbbb",
            }
        ],
    }

    code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aaaa", "bbbb"],
        _client({"node_history.compare": comparison}),
    )

    assert code == EXIT_OK
    assert "replay comparisons:" in out and "cmp-9" in out and "sampled" in out


def test_compare_without_replay_comparisons_prints_no_replay_section() -> None:
    comparison = {
        "type": "node_history_comparison",
        "a": {"aggregates": {"execution_count": 3}},
        "b": {"aggregates": {"execution_count": 3}},
        "delta": None,
        "reason": "below sample",
    }

    _code, out, _err = _invoke(
        ["node-history", _IDENTITY, "--compare", "aaaa", "bbbb"],
        _client({"node_history.compare": comparison}),
    )

    assert "replay comparisons" not in out

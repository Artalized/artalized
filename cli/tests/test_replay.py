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

"""Coverage for ``artalized replay`` (REQ-PIPELINE-108 AC-004, AC-002 CLI path)."""

import argparse
import io
import json
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import replay as replay_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_REPLAY_RUN_ID = "replay-run-1"
_COMPARISON_ID = "cmp-1"

_LAUNCHED = {
    "type": "node_history_replay",
    "replay_run_id": _REPLAY_RUN_ID,
    "comparison_id": _COMPARISON_ID,
    "samples_per_side": 3,
    "dispatch_class": "sampled",
    "definition_hash_a": "a" * 16,
    "definition_hash_b": "b" * 16,
}

_FIDELITY = {
    "served_model": {"status": "exact", "detail": "served model 'claude-x'"},
    "workspace": {"status": "not_reproduced", "detail": "no commit recorded"},
}

_SAMPLED = {
    "type": "node_history_replay_comparison",
    "id": _COMPARISON_ID,
    "replay_run_id": _REPLAY_RUN_ID,
    "source_node_run_id": "nr-1",
    "node_identity": "pack:pipe/build",
    "definition_hash_a": "a" * 16,
    "definition_hash_b": "b" * 16,
    "dispatch_class": "sampled",
    "samples_per_side": 3,
    "status": "completed",
    "refusal_reason": None,
    "fidelity": _FIDELITY,
    "distribution": {
        "a": {
            "sample_count": 3,
            "total_tokens": {"min": 90, "median": 100, "p95": 110, "max": 111},
            "duration_seconds": {"min": 1.0, "median": 1.2, "p95": 1.9, "max": 2.0},
            "outcomes": {"completed": 3},
        },
        "b": {
            "sample_count": 3,
            "total_tokens": {"min": 40, "median": 50, "p95": 60, "max": 61},
            "duration_seconds": {"min": 0.5, "median": 0.7, "p95": 0.9, "max": 1.0},
            "outcomes": {"completed": 2, "hitl_diverged": 1},
        },
    },
    "output_diff": None,
}

_SINGLE = {
    **_SAMPLED,
    "dispatch_class": "single",
    "samples_per_side": 1,
    "distribution": None,
    "output_diff": "--- a\n+++ b\n-old line\n+new line\n",
}


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _client(responses: dict[str, dict], projects: bool = True, **extra: object) -> FakeServerClient:
    script = {message_type: (lambda _msg, r=r: r) for message_type, r in responses.items()}
    script["list_projects"] = lambda _msg: {
        "type": "projects_list",
        "projects": (
            [{"id": _PROJECT_ID, "name": "p", "workspace_path": str(_WORKSPACE.resolve())}]
            if projects
            else []
        ),
    }
    script["runs.subscribe"] = lambda msg: {
        "type": "runs_subscribed",
        "scope": msg.get("scope"),
        "scope_id": msg.get("scope_id"),
    }
    script["runs.unsubscribe"] = lambda msg: {
        "type": "runs_unsubscribed",
        "scope": msg.get("scope"),
        "scope_id": msg.get("scope_id"),
    }
    return FakeServerClient(script, **extra)  # type: ignore[arg-type]


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = replay_command.run(
        _parse(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _replay_request(client: FakeServerClient) -> dict:
    return next(r for r in client.sent_requests if r["type"] == "node_history.replay")


def test_launch_sends_samples_and_patch_read_from_files(tmp_path: Path) -> None:
    prompt_file = tmp_path / "prompt.txt"
    prompt_file.write_text("Summarise in one sentence.", encoding="utf-8")
    script_file = tmp_path / "check.sh"
    script_file.write_text("echo ok", encoding="utf-8")
    client = _client({"node_history.replay": _LAUNCHED})

    code, out, _err = _invoke(
        [
            "replay", "nr-1", "--samples", "5", "--patch-prompt", str(prompt_file),
            "--patch-asset", f"scripts/check.sh={script_file}",
        ],
        client,
    )  # fmt: skip

    assert code == EXIT_OK
    assert _replay_request(client) == {
        "type": "node_history.replay",
        "project_id": _PROJECT_ID,
        "node_run_id": "nr-1",
        "samples": 5,
        "patch": {
            "prompt": "Summarise in one sentence.",
            "assets": {"scripts/check.sh": "echo ok"},
        },
    }
    assert _REPLAY_RUN_ID in out and _COMPARISON_ID in out


def test_missing_samples_and_patch_are_omitted_so_the_server_defaults_apply() -> None:
    client = _client({"node_history.replay": _LAUNCHED})

    _invoke(["replay", "nr-1"], client)

    request = _replay_request(client)
    assert "samples" not in request
    assert "patch" not in request


def test_a_samples_value_above_the_maximum_is_forwarded_not_clamped() -> None:
    client = _client({"node_history.replay": _LAUNCHED})

    _invoke(["replay", "nr-1", "--samples", "500"], client)

    assert _replay_request(client)["samples"] == 500


def test_refusal_prints_the_server_reason_and_exits_2() -> None:
    refusal = {
        "type": "error",
        "code": "structural_node",
        "message": "a merge node cannot be replayed",
    }

    code, out, err = _invoke(["replay", "nr-1"], _client({"node_history.replay": refusal}))

    assert code == EXIT_INPUT == 2
    assert "error[structural_node]: a merge node cannot be replayed" in err
    assert out == ""


def test_invalid_input_prints_the_field_and_exits_2() -> None:
    rejection = {
        "type": "error",
        "code": "invalid_input",
        "message": "samples must be at most 20",
        "field": "samples",
    }

    code, _out, err = _invoke(
        ["replay", "nr-1", "--samples", "21"], _client({"node_history.replay": rejection})
    )

    assert code == EXIT_INPUT
    assert "samples must be at most 20" in err and "samples" in err


def test_unexpected_server_error_maps_to_the_server_exit() -> None:
    failure = {"type": "error", "code": "internal_error", "message": "boom"}

    code, _out, err = _invoke(["replay", "nr-1"], _client({"node_history.replay": failure}))

    assert code == EXIT_OTHER_SERVER
    assert "boom" in err


def test_unreadable_patch_file_is_a_usage_error_and_sends_nothing(tmp_path: Path) -> None:
    client = _client({"node_history.replay": _LAUNCHED})

    code, _out, err = _invoke(["replay", "nr-1", "--patch-prompt", str(tmp_path / "gone")], client)

    assert code == EXIT_INPUT
    assert "error[usage]" in err
    assert not [r for r in client.sent_requests if r["type"] == "node_history.replay"]


def test_malformed_patch_asset_is_a_usage_error() -> None:
    code, _out, err = _invoke(
        ["replay", "nr-1", "--patch-asset", "no-equals-sign"],
        _client({"node_history.replay": _LAUNCHED}),
    )

    assert code == EXIT_INPUT
    assert "PATH=FILE" in err


def test_launch_json_is_verbatim() -> None:
    code, out, _err = _invoke(
        ["replay", "nr-1", "--json"], _client({"node_history.replay": _LAUNCHED})
    )

    assert code == EXIT_OK
    assert json.loads(out) == _LAUNCHED


def test_show_sends_get_and_renders_the_sampled_distribution_and_fidelity() -> None:
    client = _client({"node_history.replay_comparison.get": _SAMPLED})

    code, out, _err = _invoke(["replay", "show", _COMPARISON_ID], client)

    assert code == EXIT_OK
    assert {
        "type": "node_history.replay_comparison.get",
        "project_id": _PROJECT_ID,
        "comparison_id": _COMPARISON_ID,
    } in client.sent_requests
    assert "A (installed)" in out and "B (patched)" in out
    assert "90/100/110/111" in out
    assert "completed=2, hitl_diverged=1" in out
    assert "fidelity:" in out and "not_reproduced" in out and "served model 'claude-x'" in out
    assert "output diff" not in out


def test_show_renders_the_unified_diff_of_a_single_comparison() -> None:
    code, out, _err = _invoke(
        ["replay", "show", _COMPARISON_ID], _client({"node_history.replay_comparison.get": _SINGLE})
    )

    assert code == EXIT_OK
    assert "-old line" in out and "+new line" in out
    assert "fidelity:" in out
    assert "A (installed)" not in out


def test_show_prints_a_refusal_reason_stored_on_the_comparison() -> None:
    refused = {**_SAMPLED, "status": "refused", "refusal_reason": "diff does not apply"}

    _code, out, _err = _invoke(
        ["replay", "show", _COMPARISON_ID], _client({"node_history.replay_comparison.get": refused})
    )

    assert "refusal_reason: diff does not apply" in out


def test_show_json_is_verbatim() -> None:
    code, out, _err = _invoke(
        ["replay", "show", _COMPARISON_ID, "--json"],
        _client({"node_history.replay_comparison.get": _SAMPLED}),
    )

    assert code == EXIT_OK
    assert json.loads(out) == _SAMPLED


def test_show_not_found_exits_2() -> None:
    gone = {"type": "error", "code": "not_found", "message": "no such comparison"}

    code, _out, err = _invoke(
        ["replay", "show", "x"], _client({"node_history.replay_comparison.get": gone})
    )

    assert code == EXIT_INPUT
    assert "no such comparison" in err


@pytest.mark.parametrize("flags", [["--samples", "2"], ["--wait"], ["--patch-prompt", "p.txt"]])
def test_launch_flags_are_rejected_with_show(flags: list[str]) -> None:
    code, _out, err = _invoke(
        ["replay", "show", _COMPARISON_ID, *flags],
        _client({"node_history.replay_comparison.get": _SAMPLED}),
    )

    assert code == EXIT_INPUT
    assert "error[usage]" in err


def test_wait_blocks_on_the_replay_run_then_prints_the_comparison() -> None:
    client = _client(
        {
            "node_history.replay": _LAUNCHED,
            "node_history.replay_comparison.get": _SAMPLED,
        },
        pushed_events=[
            {"type": "run_state_changed", "run_id": _REPLAY_RUN_ID, "status": "completed"}
        ],
    )

    code, out, _err = _invoke(["replay", "nr-1", "--wait"], client)

    assert code == EXIT_OK
    assert f"run {_REPLAY_RUN_ID} completed" in out
    assert "A (installed)" in out
    subscribe = [r for r in client.sent_requests if r["type"] == "runs.subscribe"]
    assert subscribe == [{"type": "runs.subscribe", "scope": "run", "scope_id": _REPLAY_RUN_ID}]


def test_wait_on_a_failed_replay_run_still_prints_the_comparison_and_exits_non_zero() -> None:
    refused = {**_SAMPLED, "status": "refused", "refusal_reason": "diff does not apply"}
    client = _client(
        {
            "node_history.replay": _LAUNCHED,
            "node_history.replay_comparison.get": refused,
        },
        pushed_events=[{"type": "run_state_changed", "run_id": _REPLAY_RUN_ID, "status": "failed"}],
    )

    code, out, _err = _invoke(["replay", "nr-1", "--wait"], client)

    assert code != EXIT_OK
    assert "refusal_reason: diff does not apply" in out


def test_unregistered_workspace_is_an_input_error() -> None:
    code, _out, err = _invoke(
        ["replay", "nr-1"], _client({"node_history.replay": _LAUNCHED}, projects=False)
    )

    assert code == EXIT_INPUT
    assert "no_project" in err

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

"""The terminal asks the owner for a pack's permissions, at a run and after an install."""

import pytest

import artalized_cli.pack_permissions as pack_permissions
from artalized_cli.commands import EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient
from tests.test_subcommand_run import (
    _pack_pipeline_entry,
    _run,
    _subscription_handlers,
    _terminal_event,
)

_NEEDED = ["github_session", "oauth_session"]


def _client(*, may_allow: bool = True) -> FakeServerClient:
    """A server that starts `theirs:review` once both permissions were granted."""
    granted: list[str] = []

    def grant(message: dict) -> dict:
        granted.append(message["capability"])
        return {"type": "pack_grant_added", "capability": message["capability"]}

    def trigger(_message: dict) -> dict:
        missing = [capability for capability in _NEEDED if capability not in granted]
        if missing:
            return {
                "type": "error",
                "code": "pack_permissions_missing",
                "pack": "theirs",
                "capabilities": missing,
                "may_allow": may_allow,
                "message": "the pack 'theirs' cannot be used yet",
            }
        return {"type": "pipeline_triggered", "pipeline_id": "pid", "run_id": "run-1"}

    return FakeServerClient(
        {
            "list_pipelines": lambda _message: {
                "type": "pipelines_list",
                "pipelines": [_pack_pipeline_entry("theirs", "review", "pid")],
            },
            "trigger_pipeline": trigger,
            "pack_grant_add": grant,
            **_subscription_handlers(),
        },
        pushed_events=[_terminal_event("run-1", "completed")],
    )


def _sent(client: FakeServerClient, message_type: str) -> list[dict]:
    return [message for message in client.sent_requests if message["type"] == message_type]


@pytest.fixture
def at_a_terminal(monkeypatch):
    monkeypatch.setattr(pack_permissions, "default_is_interactive", lambda: True)


def _start(client: FakeServerClient, answer: str = "y\n") -> tuple[int, str, str]:
    return _run(["run", "theirs:review"], client, ProjectConfig(), stdin_reader=lambda: answer)


@pytest.mark.usefixtures("at_a_terminal")
class TestAtATerminal:
    def test_a_yes_allows_everything_and_starts_the_run(self):
        client = _client()

        code, out, err = _start(client)

        assert code == EXIT_OK
        assert "run-1" in out
        assert "your Claude login" in err and "your GitHub login" in err
        assert [message["capability"] for message in _sent(client, "pack_grant_add")] == _NEEDED

    def test_a_no_grants_nothing(self):
        client = _client()

        code, _, err = _start(client, "\n")

        assert code == EXIT_OTHER_SERVER
        assert "pack_permissions_missing" in err
        assert _sent(client, "pack_grant_add") == []

    def test_somebody_who_may_not_allow_it_is_not_asked(self):
        client = _client(may_allow=False)

        code, _, err = _start(client)

        assert code == EXIT_OTHER_SERVER
        assert "[y/N]" not in err
        assert _sent(client, "pack_grant_add") == []


def test_without_a_terminal_nothing_is_asked(monkeypatch):
    monkeypatch.setattr(pack_permissions, "default_is_interactive", lambda: False)
    client = _client()

    code, _, err = _start(client)

    assert code == EXIT_OTHER_SERVER
    assert "[y/N]" not in err
    assert _sent(client, "pack_grant_add") == []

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

"""End-to-end coverage for ``art workspace multi-user-write`` subcommands."""

import argparse
import io
from collections.abc import Callable

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import workspace as workspace_command
from artalized_cli.commands.workspace import EXIT_OK
from artalized_cli.config import Config
from tests.fakes import FakeServerClient


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = workspace_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestMultiUserWriteEnable:
    def test_enable_emits_correct_payload(self) -> None:
        client = FakeServerClient(
            {
                "workspace_multi_user_write_set": lambda msg: {
                    "type": "workspace_multi_user_write_set_ok",
                    "enabled": msg["enabled"],
                    "active_mode": "api-key",
                    "warning": None,
                }
            }
        )

        rc, out, err = _run(["workspace", "multi-user-write", "enable"], client)

        assert rc == EXIT_OK
        assert "enabled" in out
        assert client.sent_requests == [{"type": "workspace_multi_user_write_set", "enabled": True}]

    def test_disable_emits_correct_payload(self) -> None:
        client = FakeServerClient(
            {
                "workspace_multi_user_write_set": lambda msg: {
                    "type": "workspace_multi_user_write_set_ok",
                    "enabled": msg["enabled"],
                    "active_mode": "api-key",
                    "warning": None,
                }
            }
        )

        rc, out, err = _run(["workspace", "multi-user-write", "disable"], client)

        assert rc == EXIT_OK
        assert "disabled" in out
        assert client.sent_requests == [
            {"type": "workspace_multi_user_write_set", "enabled": False}
        ]

    def test_enable_surfaces_oauth_warning(self) -> None:
        client = FakeServerClient(
            {
                "workspace_multi_user_write_set": lambda msg: {
                    "type": "workspace_multi_user_write_set_ok",
                    "enabled": True,
                    "active_mode": "oauth-personal",
                    "warning": "multi-user write is unenforced in oauth-personal mode",
                }
            }
        )

        rc, out, err = _run(["workspace", "multi-user-write", "enable"], client)

        assert rc == EXIT_OK
        assert "warning" in err
        assert "oauth-personal" in err


class TestMultiUserWriteStatus:
    def test_status_renders_effective_state(self) -> None:
        client = FakeServerClient(
            {
                "workspace_multi_user_write_status": lambda msg: {
                    "type": "workspace_multi_user_write",
                    "enabled": True,
                    "active_mode": "api-key",
                    "effective": True,
                }
            }
        )

        rc, out, err = _run(["workspace", "multi-user-write", "status"], client)

        assert rc == EXIT_OK
        assert "enabled" in out
        assert "effective" in out
        assert client.sent_requests == [{"type": "workspace_multi_user_write_status"}]

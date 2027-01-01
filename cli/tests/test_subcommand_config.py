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

"""End-to-end coverage for the ``artalized config show`` one-shot subcommand."""

import argparse
import io
import json
from collections.abc import Callable

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import (
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
)
from artalized_cli.commands import config as config_command
from artalized_cli.config import SERVER_URL_SOURCE_DEV_JSON, Config
from tests.fakes import FakeServerClient

_CONFIG_RESPONSE = {
    "type": "config",
    "auth_mode": "api-key",
    "bind_address": "127.0.0.1:8765",
    "registration_policy": "owner-only",
    "no_auth": False,
    "allowlist_counts": [
        {"project_id": "p1", "name": "alpha", "count": 2},
        {"project_id": "p2", "name": "beta", "count": 0},
    ],
}


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(
    argv: list[str],
    client: FakeServerClient,
    config: Config | None = None,
) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = config_command.run(
        args,
        config if config is not None else Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestConfigShow:
    def test_text_reports_mode_bind_and_per_project_counts(self) -> None:
        client = FakeServerClient({"config_show": lambda _msg: _CONFIG_RESPONSE})
        rc, out, err = _run(["config", "show"], client)
        assert rc == EXIT_OK
        assert err == ""
        assert "api-key" in out
        assert "127.0.0.1:8765" in out
        # Per-project counts (OQ-002): one line per project.
        assert "alpha" in out and "beta" in out
        assert client.sent_requests == [{"type": "config_show"}]

    def test_json_emits_equivalent_machine_readable(self) -> None:
        client = FakeServerClient({"config_show": lambda _msg: _CONFIG_RESPONSE})
        rc, out, err = _run(["config", "show", "--json"], client)
        assert rc == EXIT_OK
        assert err == ""
        parsed = json.loads(out)
        assert parsed["auth_mode"] == "api-key"
        assert parsed["bind_address"] == "127.0.0.1:8765"
        assert parsed["allowlist_counts"] == _CONFIG_RESPONSE["allowlist_counts"]

    def test_text_reports_resolved_endpoint_and_source(self) -> None:
        # AC-003: "the CLI reports the resolved endpoint and the source it came
        # from when asked" — `config show` is the one-shot surface a developer
        # runs to ask exactly this, so its output must name both.
        client = FakeServerClient({"config_show": lambda _msg: _CONFIG_RESPONSE})
        config = Config(
            server_url="ws://127.0.0.1:37879",
            server_url_source=SERVER_URL_SOURCE_DEV_JSON,
        )
        rc, out, err = _run(["config", "show"], client, config)
        assert rc == EXIT_OK
        assert err == ""
        assert "resolved endpoint:" in out
        assert "ws://127.0.0.1:37879" in out
        assert "from .artalized/dev.json" in out

    def test_json_includes_resolved_endpoint_and_source(self) -> None:
        client = FakeServerClient({"config_show": lambda _msg: _CONFIG_RESPONSE})
        config = Config(
            server_url="ws://127.0.0.1:37879",
            server_url_source=SERVER_URL_SOURCE_DEV_JSON,
        )
        rc, out, err = _run(["config", "show", "--json"], client, config)
        assert rc == EXIT_OK
        assert err == ""
        parsed = json.loads(out)
        assert parsed["resolved_server_url"] == "ws://127.0.0.1:37879"
        assert parsed["resolved_server_url_source"] == SERVER_URL_SOURCE_DEV_JSON

    def test_not_authorized_uses_dedicated_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "config_show": lambda _msg: {
                    "type": "error",
                    "code": "not_authorized",
                    "message": "caller is not the workspace owner",
                }
            }
        )
        rc, out, err = _run(["config", "show"], client)
        assert rc == EXIT_NOT_AUTHORIZED
        assert out == ""
        assert "error[not_authorized]:" in err

    def test_other_server_error_uses_shared_exit_code(self) -> None:
        client = FakeServerClient(
            {
                "config_show": lambda _msg: {
                    "type": "error",
                    "code": "boom",
                    "message": "unexpected",
                }
            }
        )
        rc, _out, err = _run(["config", "show"], client)
        assert rc == EXIT_OTHER_SERVER
        assert "error[boom]: unexpected" in err

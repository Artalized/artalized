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

"""First-start bind failures print one line naming the step and remedy (REQ-PLATFORM-076 AC-002)."""

import asyncio
import errno
import logging

import pytest

from artalized_pipeline.engine_config import SANDBOX_MEMORY_MB_ENV_VAR
from artalized_server import __main__ as server_main


class _FailingServer:
    """Stands in for `Server`, whose `start` raises the given error."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    async def start(self, pre_bound_socket=None) -> None:
        raise self._error


def _start(error: BaseException, port: int = 8765) -> None:
    asyncio.run(
        server_main._start_or_exit(_FailingServer(error), None, host="127.0.0.1", port=port)
    )


def test_port_already_in_use_names_the_port_and_the_remedy(capsys) -> None:
    with pytest.raises(SystemExit) as raised:
        _start(OSError(errno.EADDRINUSE, "address already in use"))

    assert raised.value.code not in (0, None)
    error_output = capsys.readouterr().err
    assert "port 8765 is already in use" in error_output
    assert "another artalized-server" in error_output
    assert "--port" in error_output
    assert "Traceback" not in error_output
    assert len(error_output.strip().splitlines()) == 1


def test_another_bind_failure_names_the_address_and_the_cause(capsys) -> None:
    with pytest.raises(SystemExit) as raised:
        _start(OSError(errno.EACCES, "permission denied"), port=80)

    assert raised.value.code not in (0, None)
    error_output = capsys.readouterr().err
    assert "cannot listen on 127.0.0.1:80" in error_output
    assert "permission denied" in error_output
    assert "--port" in error_output
    assert "Traceback" not in error_output


def test_an_unwritable_state_directory_names_the_step_and_the_remedy(capsys) -> None:
    error = PermissionError(errno.EACCES, "permission denied", "/root/.artalized/state.db")
    with pytest.raises(SystemExit) as raised:
        _start(error)

    assert raised.value.code not in (0, None)
    error_output = capsys.readouterr().err
    assert "/root/.artalized/state.db" in error_output
    assert "Traceback" not in error_output


@pytest.mark.parametrize(
    ("memory_limit", "expected_level"),
    [(None, logging.DEBUG), ("", logging.DEBUG), ("2048", logging.WARNING)],
)
def test_missing_control_groups_are_a_warning_only_with_a_memory_limit(
    memory_limit, expected_level, monkeypatch, caplog
) -> None:
    monkeypatch.setattr(server_main, "enter_server_group", lambda: "the kernel offers none")
    monkeypatch.delenv(SANDBOX_MEMORY_MB_ENV_VAR, raising=False)
    if memory_limit is not None:
        monkeypatch.setenv(SANDBOX_MEMORY_MB_ENV_VAR, memory_limit)

    with caplog.at_level(logging.DEBUG, logger=server_main.logger.name):
        server_main._enter_server_group()

    assert [record.levelno for record in caplog.records] == [expected_level]
    assert "the kernel offers none" in caplog.text

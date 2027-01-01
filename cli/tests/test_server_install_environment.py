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

"""``artalized server install`` records the install shell's environment (REQ-PLATFORM-078).

AC-001: the install shell's PATH reaches the service definition. AC-002: a named credential goes
to a 0600 environment file, never the definition, and the output names that file. AC-005: an
executable in a temporary or cache environment is refused.
"""

import io
import stat
from pathlib import Path
from unittest import mock

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import server as server_command
from artalized_cli.config import Config
from artalized_cli.service import ServiceEnvironment

_EXEC = "/opt/venv/bin/artalized-server"


class _RecordingManager:
    def __init__(self) -> None:
        self.environments: list[ServiceEnvironment | None] = []

    def install(
        self,
        exec_path: str,
        workspace: Path | None = None,
        environment: ServiceEnvironment | None = None,
    ) -> str:
        self.environments.append(environment)
        return "installed"


def _install(
    argv: list[str],
    manager: _RecordingManager,
    env_file: Path,
    environ: dict[str, str],
    exec_path: str = _EXEC,
) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    with mock.patch("artalized_cli.commands.server.shutil.which", lambda _name: exec_path):
        code = server_command.run(
            build_arg_parser().parse_args(["server", "install", *argv]),
            Config(server_url="ws://127.0.0.1:65535"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: manager,
            environ=environ,
            service_env_path=env_file,
        )
    return code, stdout.getvalue(), stderr.getvalue()


def test_install_records_the_shell_path_in_the_definition(tmp_path: Path) -> None:
    manager = _RecordingManager()

    code, out, _err = _install(
        [], manager, tmp_path / "service.env", {"PATH": "/home/u/.local/bin:/usr/bin"}
    )

    assert code == EXIT_OK
    assert manager.environments[0] is not None
    assert manager.environments[0].path == "/home/u/.local/bin:/usr/bin"
    assert "Recorded this shell's PATH" in out


def test_a_named_credential_goes_to_an_owner_only_file_and_the_output_names_it(
    tmp_path: Path,
) -> None:
    manager = _RecordingManager()
    env_file = tmp_path / ".artalized" / "service.env"

    code, out, err = _install(
        ["--credential", "GH_TOKEN"], manager, env_file, {"PATH": "/bin", "GH_TOKEN": "s3cret"}
    )

    assert (code, err) == (EXIT_OK, "")
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
    assert 'GH_TOKEN="s3cret"' in env_file.read_text()
    assert str(env_file) in out
    assert "s3cret" not in out
    assert manager.environments[0] == ServiceEnvironment(
        path="/bin", env_file=env_file, credentials_changed=True
    )


def test_an_unset_credential_is_refused_by_name_before_anything_is_registered(
    tmp_path: Path,
) -> None:
    manager = _RecordingManager()
    env_file = tmp_path / "service.env"

    code, _out, err = _install(["--credential", "GH_TOKEN"], manager, env_file, {"PATH": "/bin"})

    assert code == EXIT_RUNTIME
    assert "error[invalid_credential]" in err and "GH_TOKEN" in err
    assert manager.environments == []
    assert not env_file.exists()


def test_credential_is_repeatable(tmp_path: Path) -> None:
    manager = _RecordingManager()
    env_file = tmp_path / "service.env"

    code, _out, _err = _install(
        ["--credential", "ONE", "--credential", "TWO"],
        manager,
        env_file,
        {"PATH": "/bin", "ONE": "1", "TWO": "2"},
    )

    assert code == EXIT_OK
    assert env_file.read_text().count('="') == 2


def test_an_executable_in_the_uv_cache_is_refused_with_the_reason(tmp_path: Path) -> None:
    manager = _RecordingManager()
    cache = tmp_path / "uvcache"
    executable = cache / "archive-v0" / "x" / "bin" / "artalized-server"
    executable.parent.mkdir(parents=True)
    executable.write_text("")

    code, _out, err = _install(
        [],
        manager,
        tmp_path / "service.env",
        {"PATH": "/bin", "UV_CACHE_DIR": str(cache)},
        exec_path=str(executable),
    )

    assert code == EXIT_RUNTIME
    assert "error[temporary_environment]" in err and "the uv cache" in err
    assert manager.environments == []

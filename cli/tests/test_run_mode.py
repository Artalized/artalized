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

"""Coverage for the run-mode vocabulary and its layered default resolution.

Asserts the resolution order built-in (attached) -> project config -> user
config -> per-invocation flag, that the user layer beats the project layer, and
that only ``attached`` and ``detached`` are accepted values.
"""

import json
from pathlib import Path

import pytest

from artalized_cli.config import (
    ENV_SERVER_URL,
    InvalidRunModeConfigError,
    UserConfigError,
    load_config,
)
from artalized_cli.project_config import ProjectConfigError, load_project_config
from artalized_cli.run_mode import (
    ATTACHED,
    BUILTIN_DEFAULT_RUN_MODE,
    DETACHED,
    InvalidRunModeError,
    flag_mode_from_args,
    resolve_run_mode,
    validate_run_mode,
)


def _write_project_config(workspace: Path, payload: dict) -> Path:
    directory = workspace / ".artalized"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "config.json"
    path.write_text(json.dumps(payload))
    return path


def _write_user_config(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "config.toml"
    path.write_text(body)
    return path


class TestValidateRunMode:
    @pytest.mark.parametrize("value", [ATTACHED, DETACHED])
    def test_accepts_the_two_modes(self, value: str) -> None:
        assert validate_run_mode(value, "somewhere") == value

    @pytest.mark.parametrize("value", ["Attached", "detach", "", "async", 1, None, True])
    def test_rejects_anything_else(self, value: object) -> None:
        with pytest.raises(InvalidRunModeError) as excinfo:
            validate_run_mode(value, "/tmp/config.json")
        assert excinfo.value.code == "invalid_run_mode"
        message = str(excinfo.value)
        # The message names the offending value, the file, and both accepted
        # spellings so the user can fix it without consulting the spec.
        assert "/tmp/config.json" in message
        assert ATTACHED in message and DETACHED in message


class TestResolveRunMode:
    def test_builtin_default_is_attached(self) -> None:
        resolved = resolve_run_mode(flag_mode=None, user_default=None, project_default=None)
        assert resolved == BUILTIN_DEFAULT_RUN_MODE == ATTACHED

    def test_project_layer_overrides_builtin(self) -> None:
        assert (
            resolve_run_mode(flag_mode=None, user_default=None, project_default=DETACHED)
            == DETACHED
        )

    def test_user_layer_overrides_project_layer(self) -> None:
        # The inversion relative to aliases is deliberate: run mode is a caller
        # concern, an alias is shared project semantics.
        assert (
            resolve_run_mode(flag_mode=None, user_default=ATTACHED, project_default=DETACHED)
            == ATTACHED
        )
        assert (
            resolve_run_mode(flag_mode=None, user_default=DETACHED, project_default=ATTACHED)
            == DETACHED
        )

    @pytest.mark.parametrize("flag", [ATTACHED, DETACHED])
    def test_flag_always_wins(self, flag: str) -> None:
        assert (
            resolve_run_mode(flag_mode=flag, user_default=ATTACHED, project_default=DETACHED)
            == flag
        )


class TestFlagModeFromArgs:
    def test_no_flag_yields_none(self) -> None:
        assert flag_mode_from_args(detach=False, attach=False) is None

    def test_detach_yields_detached(self) -> None:
        assert flag_mode_from_args(detach=True, attach=False) == DETACHED

    def test_attach_yields_attached(self) -> None:
        assert flag_mode_from_args(detach=False, attach=True) == ATTACHED


class TestProjectConfigLayer:
    def test_absent_cli_section_expresses_no_opinion(self, tmp_path: Path) -> None:
        _write_project_config(tmp_path, {"aliases": {"commit": "team.git.commit"}})
        assert load_project_config(tmp_path).default_run_mode is None

    def test_reads_default_run_mode(self, tmp_path: Path) -> None:
        _write_project_config(tmp_path, {"cli": {"default_run_mode": DETACHED}})
        assert load_project_config(tmp_path).default_run_mode == DETACHED

    def test_cli_section_without_the_key_expresses_no_opinion(self, tmp_path: Path) -> None:
        _write_project_config(tmp_path, {"cli": {"something_else": 1}})
        assert load_project_config(tmp_path).default_run_mode is None

    def test_invalid_value_fails_at_parse_time(self, tmp_path: Path) -> None:
        _write_project_config(tmp_path, {"cli": {"default_run_mode": "background"}})
        with pytest.raises(ProjectConfigError) as excinfo:
            load_project_config(tmp_path)
        assert excinfo.value.code == "invalid_run_mode"

    def test_non_object_cli_section_rejected(self, tmp_path: Path) -> None:
        _write_project_config(tmp_path, {"cli": "detached"})
        with pytest.raises(ProjectConfigError) as excinfo:
            load_project_config(tmp_path)
        assert excinfo.value.code == "invalid_cli_section"

    def test_aliases_still_parsed_alongside_run_mode(self, tmp_path: Path) -> None:
        _write_project_config(
            tmp_path,
            {
                "aliases": {"commit": "team.git.commit"},
                "cli": {"default_run_mode": ATTACHED},
            },
        )
        config = load_project_config(tmp_path)
        assert config.aliases == {"commit": "team.git.commit"}
        assert config.default_run_mode == ATTACHED


class TestUserConfigLayer:
    def test_absent_file_expresses_no_opinion(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Server-URL resolution is orthogonal to run-mode parsing. Pin it via the
        # override so a missing config.toml (and no discoverable dev.json for
        # `tmp_path`) doesn't trip AC-004's fail-fast path in this unrelated test.
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:8765")
        assert load_config(tmp_path / "missing.toml").default_run_mode is None

    def test_absent_cli_table_expresses_no_opinion(self, tmp_path: Path) -> None:
        path = _write_user_config(tmp_path, '[server]\nurl = "ws://127.0.0.1:8765"\n')
        assert load_config(path).default_run_mode is None

    def test_reads_default_run_mode(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:8765")
        path = _write_user_config(tmp_path, '[cli]\ndefault_run_mode = "detached"\n')
        assert load_config(path).default_run_mode == DETACHED

    def test_invalid_value_fails_at_parse_time(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENV_SERVER_URL, "ws://127.0.0.1:8765")
        path = _write_user_config(tmp_path, '[cli]\ndefault_run_mode = "background"\n')
        with pytest.raises(InvalidRunModeConfigError) as excinfo:
            load_config(path)
        assert excinfo.value.code == "invalid_run_mode"
        # The dispatcher catches the shared base, so every user-config
        # rejection prints one structured envelope.
        assert isinstance(excinfo.value, UserConfigError)

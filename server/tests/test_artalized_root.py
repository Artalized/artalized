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

"""Startup refuses an unresolvable pack source instead of using the cwd (REQ-SERVER-036)."""

import os
import subprocess
import sys

import pytest

from artalized_server import artalized_root as root_module
from artalized_server.artalized_root import ArtalizedRootError, resolve_artalized_root
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR


def _isolate(monkeypatch, tmp_path):
    monkeypatch.delenv(PACK_SOURCE_ENV_VAR, raising=False)
    monkeypatch.setattr(root_module, "platform_pack_source", lambda: None)
    monkeypatch.chdir(tmp_path)


def test_unresolvable_source_raises_naming_locations_and_overrides(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    with pytest.raises(ArtalizedRootError) as caught:
        resolve_artalized_root()
    message = str(caught.value)
    assert PACK_SOURCE_ENV_VAR in message
    assert "--artalized-root" in message
    assert "artalized-packs" in message
    assert str(tmp_path) not in message


def test_server_init_never_defaults_to_cwd(monkeypatch, tmp_path):
    _isolate(monkeypatch, tmp_path)
    with pytest.raises(ArtalizedRootError):
        Server(db_path=tmp_path / "state.db")


def test_explicit_root_without_packs_rejected(tmp_path):
    with pytest.raises(ArtalizedRootError, match="--artalized-root"):
        resolve_artalized_root(tmp_path)


def test_explicit_root_with_packs_accepted_from_pack_less_cwd(monkeypatch, tmp_path):
    (tmp_path / "root" / "packs").mkdir(parents=True)
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    assert resolve_artalized_root(tmp_path / "root") == tmp_path / "root"


def test_missing_env_override_rejected(monkeypatch, tmp_path):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(tmp_path / "missing"))
    with pytest.raises(ArtalizedRootError, match=PACK_SOURCE_ENV_VAR):
        resolve_artalized_root()


def test_checkout_walk_up_resolves_without_cwd_packs(monkeypatch, tmp_path):
    monkeypatch.delenv(PACK_SOURCE_ENV_VAR, raising=False)
    monkeypatch.chdir(tmp_path)
    assert (resolve_artalized_root() / "packs").is_dir()


def test_cli_rejects_explicit_root_without_packs_before_binding(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "artalized_server",
            "--artalized-root",
            str(tmp_path / "nope"),
            "--no-auth",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
        env={**os.environ, PACK_SOURCE_ENV_VAR: ""},
    )
    assert result.returncode != 0
    assert "--artalized-root" in result.stderr
    assert "ARTALIZED_PACK_SOURCE" in result.stderr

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

"""How the environment of a step reaches its sandbox without being a program argument."""

import os
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.sandbox import (
    SandboxPolicy,
    _confined_command,
    sandbox_available,
)


@pytest.mark.skipif(not sandbox_available(), reason="needs a working bubblewrap")
@pytest.mark.parametrize("python_has_memory_files", [True, False])
def test_a_step_gets_a_key_that_is_not_in_the_program_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, python_has_memory_files: bool
) -> None:
    """Some Python 3.12 builds, such as those of an older uv, have no `os.memfd_create`."""
    if not python_has_memory_files:
        monkeypatch.delattr(os, "memfd_create", raising=False)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    policy = SandboxPolicy.for_execution(workspace, home_dir=tmp_path / "home").with_env(
        {"KEY": "the-secret"}
    )
    with _confined_command(policy, ["/bin/sh", "-c", 'printf %s "$KEY"']) as (command, descriptors):
        result = subprocess.run(
            command, pass_fds=descriptors, capture_output=True, text=True, check=False
        )
    assert result.stdout == "the-secret", result.stderr
    assert not any("the-secret" in argument for argument in command)

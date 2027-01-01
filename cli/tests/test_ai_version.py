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


"""`ai --version` reports the platform version (REQ-PLATFORM-071 AC-002).

`ai` is sugar for `artalized run`, so without its own handling `--version` would reach the
`run` subcommand as a pipeline name. After a one-command install all four commands must report
the release version, `ai` included.
"""

import pytest

import artalized_cli.app as app_module
from artalized_cli.app import ai_main


def test_ai_version_prints_the_platform_version(capsys) -> None:
    with pytest.raises(SystemExit) as excinfo:
        ai_main(["--version"])

    assert excinfo.value.code == 0
    assert app_module._VERSION in capsys.readouterr().out


def test_ai_still_forwards_everything_else_to_run(monkeypatch) -> None:
    forwarded: list[list[str]] = []
    monkeypatch.setattr(app_module, "main", lambda argv: forwarded.append(argv) or 0)

    assert ai_main(["commit", "--version"]) == 0
    assert forwarded == [["run", "commit", "--version"]]

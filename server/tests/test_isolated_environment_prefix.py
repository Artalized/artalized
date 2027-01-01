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

"""Unit tests for ``isolated_environment_prefix``, runnable without network namespaces."""

import subprocess

import pytest

from tests.environment_isolation import isolated_environment_prefix

_HARNESS_VARIABLES = ("ARTALIZED_SANDBOX", "ARTALIZED_PACK_SOURCE", "PYTHONPATH")


def test_prefix_names_each_harness_variable_for_removal_and_pins_home(tmp_path):
    prefix = isolated_environment_prefix(tmp_path)

    assert prefix[0] == "env"
    removed = [prefix[index + 1] for index, token in enumerate(prefix) if token == "-u"]
    assert removed == list(_HARNESS_VARIABLES)
    assert prefix[-1] == f"HOME={tmp_path}"


def test_prefixed_child_sees_no_harness_variable_and_the_isolated_home(tmp_path, monkeypatch):
    for variable in _HARNESS_VARIABLES:
        monkeypatch.setenv(variable, f"/harness/{variable.lower()}")
    isolated_home = tmp_path / "isolated-home"
    isolated_home.mkdir()

    result = subprocess.run(
        [*isolated_environment_prefix(isolated_home), "env"],
        capture_output=True,
        text=True,
        check=True,
    )

    child_environment = dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )
    assert not set(_HARNESS_VARIABLES) & set(child_environment)
    assert child_environment["HOME"] == str(isolated_home)


@pytest.mark.parametrize("variable", _HARNESS_VARIABLES)
def test_prefix_leaves_an_unrelated_variable_untouched(tmp_path, monkeypatch, variable):
    monkeypatch.setenv("UNRELATED_MARKER", "kept")
    monkeypatch.setenv(variable, "/harness/value")

    result = subprocess.run(
        [*isolated_environment_prefix(tmp_path), "env"], capture_output=True, text=True, check=True
    )

    assert "UNRELATED_MARKER=kept" in result.stdout.splitlines()

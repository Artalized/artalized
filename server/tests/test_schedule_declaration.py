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

"""The schedule a pipeline declares in its own YAML is read in exactly one place."""

from pathlib import Path

import pytest

from artalized_server.schedule_declaration import read_schedule_cron


def _write(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "pipeline.yaml"
    path.write_text(body)
    return path


def test_a_declared_cron_is_returned_trimmed(tmp_path: Path) -> None:
    path = _write(tmp_path, 'pipeline:\n  id: p\n  schedule:\n    cron: " 0 * * * * "\n')

    assert read_schedule_cron(path) == "0 * * * *"


@pytest.mark.parametrize(
    "body",
    [
        "pipeline:\n  id: p\n",
        "pipeline:\n  id: p\n  schedule:\n",
        "not a pipeline\n",
        "pipeline: [unclosed\n",
        "pipeline: 3\n",
    ],
)
def test_a_yaml_that_declares_no_schedule_yields_none(tmp_path: Path, body: str) -> None:
    assert read_schedule_cron(_write(tmp_path, body)) is None


def test_a_missing_file_declares_no_schedule(tmp_path: Path) -> None:
    assert read_schedule_cron(tmp_path / "absent.yaml") is None


@pytest.mark.parametrize(
    "schedule_block",
    ["{}", "{cron: ''}", "{cron: 7}", "{cron: '* * *'}", "{cron: '0 * * * *', tz: UTC}", "hourly"],
)
def test_a_schedule_block_that_is_not_a_valid_cron_is_refused(
    tmp_path: Path, schedule_block: str
) -> None:
    path = _write(tmp_path, f"pipeline:\n  id: p\n  schedule: {schedule_block}\n")

    with pytest.raises(ValueError):
        read_schedule_cron(path)

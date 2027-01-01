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

"""The provenance ``config`` block: applied setting values of a generated pipeline.

The block maps a dotted acme setting key to its flattened string value.
It is independent of ``manifest``/``build_identity``.
"""

from pathlib import Path

import pytest

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR
from tests.test_provenance_build_identity import _write_pipeline

_MESSAGE = "'config' must be a mapping of setting keys to string values"


@pytest.fixture(autouse=True)
def _empty_platform(tmp_path: Path, monkeypatch) -> None:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))


def test_a_valid_config_block_parses_onto_provenance(tmp_path: Path) -> None:
    applied = {
        "implement.review_enabled": "false",
        "default_assistant": "claude",
        "slack.channel_id": "",
    }
    path = _write_pipeline(tmp_path, config=applied)

    assert validate_pipeline_startup(tmp_path, path).provenance.config == applied


@pytest.mark.parametrize("invalid", ["claude", ["a", "b"], 3])
def test_a_non_mapping_config_is_refused(tmp_path: Path, invalid: object) -> None:
    path = _write_pipeline(tmp_path, config=invalid)

    with pytest.raises(PipelineStartupError, match=_MESSAGE):
        validate_pipeline_startup(tmp_path, path)


@pytest.mark.parametrize("invalid", [{"a.b": True}, {"a.b": 3}, {"a.b": None}, {"": "x"}, {1: "x"}])
def test_a_non_string_entry_is_refused(tmp_path: Path, invalid: dict) -> None:
    path = _write_pipeline(tmp_path, config=invalid)

    with pytest.raises(PipelineStartupError, match=_MESSAGE):
        validate_pipeline_startup(tmp_path, path)


def test_an_absent_config_block_leaves_none(tmp_path: Path) -> None:
    path = _write_pipeline(tmp_path)

    assert validate_pipeline_startup(tmp_path, path).provenance.config is None

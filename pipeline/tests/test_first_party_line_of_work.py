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

"""First-party pack manifests declare valid lines of work (REQ-PLATFORM-059 AC-001/AC-005/AC-007)."""

import json
from pathlib import Path

import pytest

from artalized_pipeline.pack_line_of_work import validate_pack_line_of_work

PACKS_ROOT = Path(__file__).resolve().parents[2] / "packs"
DECLARING_PACKS = sorted(
    manifest.parent.name
    for manifest in PACKS_ROOT.glob("*/manifest.json")
    if "line_of_work" in json.loads(manifest.read_text())
)


def test_first_party_packs_declare_lines_of_work():
    assert "reference" in DECLARING_PACKS


@pytest.mark.parametrize("pack_name", DECLARING_PACKS)
def test_declaration_validates(pack_name):
    assert validate_pack_line_of_work(PACKS_ROOT / pack_name, pack_name) is not None


def test_reference_declares_only_the_two_new_stage_pipelines():
    declaration = validate_pack_line_of_work(PACKS_ROOT / "reference", "reference")
    staged = [pipeline for stage in declaration.stages for pipeline in stage.pipelines]
    assert staged == ["example-line-of-work-plan", "example-line-of-work-build"]
    assert declaration.key.name == "item"

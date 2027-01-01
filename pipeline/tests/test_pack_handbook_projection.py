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

"""The artalized pack ships a generated copy of the pipeline authoring handbook (REQ-PIPELINE-114)."""

import re
import sys
from pathlib import Path

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPOSITORY_ROOT / "tools"))
import project_pack_handbook  # noqa: E402

_SOURCES = _REPOSITORY_ROOT / "packs" / "artalized" / "sources"
_WORKFLOW = _SOURCES / "pipeline.optimizer.workflow.md"
_GENERATOR_WORKFLOW = _SOURCES / "pipeline.generator.workflow.md"


def test_the_pack_copy_matches_the_projection_of_the_authored_handbook():
    projected = project_pack_handbook.project_handbook(
        project_pack_handbook.HANDBOOK_SOURCE.read_text(encoding="utf-8")
    )
    committed = project_pack_handbook.HANDBOOK_PACK_COPY.read_text(encoding="utf-8")

    assert committed == projected, (
        "packs/artalized/docs/pipeline-authoring.md drifted from doc/pipeline-authoring.md; "
        "regenerate it with tools/project_pack_handbook.py"
    )


def test_the_pack_ships_the_pipeline_schema_that_the_engine_validates_against():
    committed = project_pack_handbook.SCHEMA_PACK_COPY.read_text(encoding="utf-8")

    assert committed == project_pack_handbook.SCHEMA_SOURCE.read_text(encoding="utf-8"), (
        "packs/artalized/docs/pipeline.schema.json is stale; regenerate it with tools/project_pack_handbook.py"
    )


def test_the_generator_reads_its_references_from_the_pack_and_asks_the_user_for_neither():
    text = _GENERATOR_WORKFLOW.read_text(encoding="utf-8")

    assert "ARTALIZED_PACK_ROOT" in text
    assert "docs/pipeline.schema.json" in text
    assert "docs/pipeline-authoring.md" in text
    assert "Never ask the developer where these files are" in text


def test_the_pack_copy_says_it_is_generated_and_keeps_every_authored_heading():
    copy = project_pack_handbook.HANDBOOK_PACK_COPY.read_text(encoding="utf-8")
    source = project_pack_handbook.HANDBOOK_SOURCE.read_text(encoding="utf-8")

    assert copy.startswith("<!-- Generated from doc/pipeline-authoring.md")
    assert [line for line in source.splitlines() if line.startswith("#")] == [
        line for line in copy.splitlines() if line.startswith("#")
    ]


def test_the_optimizer_instructions_name_the_pack_copy_as_the_place_to_read_the_handbook():
    text = _WORKFLOW.read_text(encoding="utf-8")

    assert "docs/pipeline-authoring.md" in text
    assert project_pack_handbook.HANDBOOK_PACK_COPY.is_file()


def test_every_relative_link_of_the_pack_copy_resolves_beside_it():
    copy = project_pack_handbook.HANDBOOK_PACK_COPY.read_text(encoding="utf-8")
    prose = re.sub(r"```.*?```", "", copy, flags=re.DOTALL)
    prose = re.sub(r"`[^`]*`", "", prose)
    destinations = re.findall(r"(?<!!)\[[^\]]+\]\(([^)\s]+)\)", prose)
    unresolved = [
        destination
        for destination in destinations
        if not re.match(r"^(?:[a-zA-Z][a-zA-Z0-9+.-]*:|//|#)", destination)
        and not (
            project_pack_handbook.HANDBOOK_PACK_COPY.parent / destination.partition("#")[0]
        ).exists()
    ]

    assert unresolved == []


def test_a_link_to_another_repository_file_is_written_out_with_its_repository_path():
    projected = project_pack_handbook.rewrite_relative_links(
        "See [the design](design.md#context), [`agent`](nodes/agent.md) and [a section](#model-tier).\n"
        "A code span `[kept](design.md)` and [an external page](https://example.com/page) stay as written.\n"
    )

    assert "the design (`doc/design.md#context`)" in projected
    assert "`agent` (`doc/nodes/agent.md`)" in projected
    assert "[a section](#model-tier)" in projected
    assert "`[kept](design.md)`" in projected
    assert "[an external page](https://example.com/page)" in projected

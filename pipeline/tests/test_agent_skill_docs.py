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

"""REQ-CLI-032 AC-007: the documentation names the skill command, its triggers, the doctor check and the schema fields."""

import json
import re
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DOC = _REPO_ROOT / "doc"
_NEW_LINK_SOURCES = [
    "configuration.md",
    "doctor.md",
    "pipeline-authoring.md",
    "demo.md",
    "server-websocket-api.md",
    "public-addon-api.md",
]


def _text(name: str) -> str:
    return (_DOC / name).read_text(encoding="utf-8")


def _anchors(markdown: str) -> set[str]:
    anchors = set()
    in_fence = False
    for line in markdown.splitlines():
        if line.startswith("```"):
            in_fence = not in_fence
        match = re.match(r"^#{1,6}\s+(.*?)\s*$", line)
        if match and not in_fence:
            slug = re.sub(r"[^\w\- ]", "", match.group(1).lower()).replace(" ", "-")
            anchors.add(slug)
    return anchors


class TestTopicsAreDocumented:
    def test_configuration_documents_the_command_triggers_and_location(self) -> None:
        text = _text("configuration.md")
        assert "artalized skill generate" in text
        assert ".claude/skills/artalized/SKILL.md" in text
        for trigger in (
            "install_packs",
            "install_third_party_pack",
            "remove_pack",
            "add_project",
            "register_pipeline",
        ):
            assert trigger in text

    def test_doctor_documents_the_fingerprint_check(self) -> None:
        text = _text("doctor.md")
        assert "### agent-skill" in text
        assert "catalog-fingerprint" in text

    def test_pipeline_authoring_and_schema_describe_purpose_and_keywords(self) -> None:
        assert "## Purpose and keywords" in _text("pipeline-authoring.md")
        for schema in (
            _REPO_ROOT
            / "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
            _REPO_ROOT / ".artalized/schemas/pipeline.schema.json",
        ):
            properties = json.loads(schema.read_text())["properties"]["pipeline"]["properties"]
            assert "REQ-CLI-032" in properties["description"]["description"]
            assert "REQ-CLI-032" in properties["keywords"]["description"]

    def test_demo_carries_a_walkthrough_that_generates_the_skill(self) -> None:
        text = _text("demo.md")
        assert "## Drive pipelines from a chat assistant: the generated skill (REQ-CLI-032)" in text
        assert (
            "artalized skill generate"
            in text.split("## Drive pipelines from a chat assistant", 1)[1]
        )


class TestLinksResolve:
    @pytest.mark.parametrize("name", _NEW_LINK_SOURCES)
    def test_every_relative_link_in_the_edited_documents_resolves(self, name: str) -> None:
        broken = []
        text = _text(name)
        if name == "demo.md":
            # The demo document predates this requirement; only the new walkthrough is checked.
            text = text.split("## Drive pipelines from a chat assistant", 1)[1]
        for target in re.findall(r"\]\(([^)\s]+)\)", text):
            if re.match(r"^[a-z]+:", target):
                continue
            path_part, _, anchor = target.partition("#")
            destination = (_DOC / name) if not path_part else (_DOC / path_part).resolve()
            if not destination.exists():
                broken.append(target)
            elif (
                anchor
                and destination.suffix == ".md"
                and anchor not in _anchors(destination.read_text(encoding="utf-8"))
            ):
                broken.append(target)
        assert broken == []

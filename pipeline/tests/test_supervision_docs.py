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

"""REQ-CLI-035: the documentation names the supervision skill, its fields and the demo walkthrough."""

from __future__ import annotations

from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DOC = _REPO_ROOT / "doc"


def _text(name: str) -> str:
    return (_DOC / name).read_text(encoding="utf-8")


def _section(markdown: str, heading: str) -> str:
    """The text from `heading` to the next heading of the same or a higher level."""
    level = len(heading) - len(heading.lstrip("#"))
    body = markdown.split(heading, 1)[1]
    following = [
        index
        for index, line in enumerate(body.splitlines()[1:], start=1)
        if line.startswith("#") and len(line) - len(line.lstrip("#")) <= level
    ]
    lines = body.splitlines()
    return "\n".join(lines[: following[0]] if following else lines)


def test_configuration_documents_generation_inputs_preflight_and_routing() -> None:
    section = _section(
        _text("configuration.md"),
        "### Supervision skill and pipeline (`artalized:pipeline-supervisor`)",
    )

    for topic in (
        "artalized skill generate",
        ".claude/skills/artalized-supervise/SKILL.md",
        "`poll_interval_seconds` | `30`",
        "`dialog_threshold_seconds` | `300`",
        "`progress_threshold_seconds` | `300`",
        "--non-interactive",
        "`spend_ceiling`",
        "`unmeasured`",
        "authorize",
        "`halted`",
        "`driver_or_fixture`",
        "`product`",
        "`environment_or_configuration`",
        "`unclassified`",
        "awaiting_watchdog",
        "`usage not recorded`",
        "3600",
    ):
        assert topic in section, topic


@pytest.mark.parametrize(
    "field",
    ["last_output_at", "inactive_reason", "budget_consumed", "reprompt", "created_at"],
)
def test_the_websocket_api_documents_each_added_field(field: str) -> None:
    assert f"`{field}`" in _text("server-websocket-api.md")


def test_the_websocket_api_names_the_version_that_introduced_the_fields() -> None:
    # hitl.get_chunk, hitl.history, the run supervision fields and the incident field.
    assert _text("server-websocket-api.md").count("`1.10.0-alpha`") >= 4


def test_public_api_reference_lists_the_supervision_fields() -> None:
    text = _text("public-addon-api.md")

    assert "`1.10.0-alpha` adds the supervision fields" in text
    for field in ("last_output_at", "watchdog", "reprompt", "budget_consumed"):
        assert field in text.split("`1.10.0-alpha` adds the supervision fields", 1)[1][:1200]


def test_demo_carries_the_stall_walkthrough_for_the_interactive_reference() -> None:
    section = _section(
        _text("demo.md"), "## Supervise a run: the supervision skill and pipeline (REQ-CLI-035)"
    )

    for topic in (
        "pipeline-supervisor",
        "reference:example-interactive-agent",
        "supervise_demo.py",
        "unanswered_dialog",
        "Hello! What is your name?",
        "usage not recorded",
        "residue clean: True",
    ):
        assert topic in section, topic
    assert (_REPO_ROOT / "demo" / "scripts" / "supervise_demo.py").is_file()

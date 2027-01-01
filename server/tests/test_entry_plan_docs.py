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

"""The documentation of entry plans, the state probe and `runs.enter` (REQ-PIPELINE-136 AC-009)."""

import re
from pathlib import Path

from artalized_pipeline.entry_plan import EntryPlanRefusal
from artalized_pipeline.run_continuation import REASON_ENDED_RUN

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WEBSOCKET_API = REPOSITORY_ROOT / "doc" / "server-websocket-api.md"
PUBLIC_API = REPOSITORY_ROOT / "doc" / "public-addon-api.md"
LIFECYCLE = REPOSITORY_ROOT / "doc" / "run-lifecycle-status-pipeline-vs-run.md"
NODES = REPOSITORY_ROOT / "doc" / "nodes" / "README.md"
AUTHORING = REPOSITORY_ROOT / "doc" / "pipeline-authoring.md"
HEADING = "## Starting From Existing Work (`runs.enter`, entry plans and the state probe)"


def _section() -> str:
    text = WEBSOCKET_API.read_text(encoding="utf-8")
    start = text.index(HEADING)
    return text[start : text.index("\n## ", start + 1)]


def test_the_public_reference_lists_runs_enter_as_a_public_trigger_verb():
    assert "| `runs.enter` | public | trigger |" in PUBLIC_API.read_text(encoding="utf-8")


def test_the_section_documents_every_refusal_code_and_the_ended_run_reason():
    section = _section()

    for refusal in EntryPlanRefusal:
        assert f"`{refusal.value}`" in section
    assert f"`{REASON_ENDED_RUN}`" in section


def test_the_section_states_the_source_order_and_the_neighbours():
    section = _section()

    assert "recorded results" in section and "state probe" in section
    assert "caller's plan wins" in section
    for neighbour in (
        "runs.resume",
        "Agent Watchdog repair",
        "node_history.replay",
        "run-level retry",
    ):
        assert neighbour in section


def test_the_section_states_no_saving_figure():
    section = _section()

    assert "no\nsaving figure" in section or "no saving figure" in section
    assert not re.search(r"\d\s*%|\bUSD\b|\$\s*\d|\bsaves?\b|\bsaved\b", section)


def test_the_other_documents_describe_the_probe_and_the_plan():
    assert "Continuing an incomplete run" in LIFECYCLE.read_text(encoding="utf-8")
    assert "assumed node run" in NODES.read_text(encoding="utf-8")
    authoring = AUTHORING.read_text(encoding="utf-8")
    assert "## State probe and entry plans" in authoring
    assert "never an agent" in authoring

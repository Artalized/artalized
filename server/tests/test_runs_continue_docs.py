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

"""The documentation of `runs.continue` (REQ-PIPELINE-134 AC-001, AC-008, AC-009)."""

import re
from pathlib import Path

from artalized_pipeline.run_continuation import REASON_CODES

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WEBSOCKET_API = REPOSITORY_ROOT / "doc" / "server-websocket-api.md"
PUBLIC_API = REPOSITORY_ROOT / "doc" / "public-addon-api.md"
LIFECYCLE = REPOSITORY_ROOT / "doc" / "run-lifecycle-status-pipeline-vs-run.md"
DEMO = REPOSITORY_ROOT / "doc" / "demo.md"
SECTION_HEADING = "## Continuing a Failed or Cancelled Run (`runs.continue`)"


def _continue_section() -> str:
    text = WEBSOCKET_API.read_text(encoding="utf-8")
    start = text.index(SECTION_HEADING)
    end = text.index("\n## ", start + 1)
    return text[start:end]


def test_the_public_reference_lists_the_verb_as_a_public_trigger_verb():
    assert "| `runs.continue` | public | trigger |" in PUBLIC_API.read_text(encoding="utf-8")


def test_the_section_documents_every_reason_code_and_every_refusal_code():
    section = _continue_section()

    for reason in REASON_CODES:
        assert f"`{reason}`" in section
    for code in (
        "invalid_status",
        "workspace_changed",
        "superseded",
        "deep_audit_run",
        "audit_patch_run",
        "worktree_locked",
        "concurrency_cap_reached",
    ):
        assert f"`{code}`" in section


def test_the_section_states_how_the_verb_differs_from_its_neighbours():
    section = _continue_section()

    for neighbour in (
        "runs.resume",
        "Agent Watchdog repair",
        "node_history.replay",
        "Run-level retry",
    ):
        assert neighbour in section


def test_the_section_states_no_saving_figure():
    section = _continue_section()

    assert "no saving figure" in section
    assert not re.search(r"\d\s*%|\bUSD\b|\$\s*\d|\bsaves?\b|\bsaved\b", section)


def test_the_lifecycle_document_describes_the_attempt_chain():
    text = LIFECYCLE.read_text(encoding="utf-8")

    assert "## The attempt chain" in text
    assert "attempt_chain" in text
    assert "`runs.continue`" in text


def test_the_demo_document_walks_the_continue_demo_pipeline():
    text = DEMO.read_text(encoding="utf-8")

    assert "## continue-failed-run" in text
    assert (REPOSITORY_ROOT / "demo" / "pipelines" / "continue-failed-run.yaml").is_file()
    assert (REPOSITORY_ROOT / "demo" / "scripts" / "continue_demo_publish.py").is_file()
    assert "artalized runs continue <run-id>" in text

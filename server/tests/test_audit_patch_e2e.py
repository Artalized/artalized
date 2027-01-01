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

"""REQ-PIPELINE-109 end to end: the audit-patch walkthrough of doc/demo.md on the mock binding.

A real server, engine and mock agent run the commands doc/demo.md documents: a deep audit of
``audit-patch-target``, a patch plan of its two findings, the approval and the listing.
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.test_deep_audit_e2e import _Demo, deploy_workspace, install_demo_assets, running_server

_BIN = Path(sys.executable).parent
_TOTAL = "workspace:audit-patch-target/total"
_SUMMARY = "workspace:audit-patch-target/summary"
_PIPELINES = (
    ".artalized/pipelines/audit-patch-target.yaml",
    "artalized:pipelines/run-auditor.yaml",
    "artalized:pipelines/audit-patch-author.yaml",
)

pytestmark = pytest.mark.skipif(
    not all((_BIN / name).is_file() for name in ("artalized-mock-agent", "artalized")),
    reason="artalized-mock-agent and artalized are not installed beside the interpreter",
)


@pytest.fixture
def demo(tmp_path: Path) -> Iterator[_Demo]:
    workspace = deploy_workspace(tmp_path)
    install_demo_assets(workspace, ("audit-patch-target.yaml",))
    with running_server(tmp_path, workspace, analytics_min_sample=2) as running:
        running.register_pipelines(_PIPELINES)
        running.seed_history("--pipeline-config", "audit-patch-target.yaml")
        yield running


def _audit_patch(demo: _Demo, *arguments: str) -> str:
    return demo.run([str(_BIN / "artalized"), "audit-patch", *arguments])


def _wait_until_settled(demo: _Demo, plan_id: str) -> dict:
    deadline = time.monotonic() + 180
    record: dict = {}
    while time.monotonic() < deadline:
        record = json.loads(_audit_patch(demo, "show", plan_id, "--json"))["plan"]
        if record["status"] in ("completed", "failed"):
            return record
        time.sleep(0.5)
    raise AssertionError(f"the patch plan did not end: {record}")


def test_the_demo_yields_one_proven_and_one_unproven_patch(demo: _Demo) -> None:
    audit = json.loads(
        demo.deep_audit(
            "plan", "audit-patch-target", "--node", _TOTAL, "--node", _SUMMARY, "--json"
        )
    )["plan"]
    demo.deep_audit("approve", audit["id"])
    ended = demo.wait_until_ended(audit["id"])
    findings = {
        (verdict["node_identity"], verdict["scope"]): verdict["verdict_id"]
        for verdict in ended["verdicts"]
        if verdict["verdict"] == "finding"
    }
    assert set(findings) == {(_TOTAL, "correctness"), (_SUMMARY, "efficiency")}

    selected = [argument for verdict in findings.values() for argument in ("--finding", verdict)]
    plan = json.loads(_audit_patch(demo, "plan", audit["id"], *selected, "--json"))["plan"]
    assert plan["plan"]["not_patched"] == []
    assert all(finding["can_be_proven"] for finding in plan["plan"]["findings"])
    _audit_patch(demo, "approve", plan["id"])
    settled = _wait_until_settled(demo, plan["id"])
    assert settled["status"] == "completed", settled["status_reason"]

    listing = json.loads(_audit_patch(demo, "list", "--deep-audit", audit["id"], "--json"))
    patches = {patch["node_identity"]: patch for patch in listing["audit_patches"]}
    proven, unproven = patches[_TOTAL], patches[_SUMMARY]

    assert proven["status"] == "proven", proven["reason"]
    assert proven["decision"]["regression_test"] == {
        "passed_on_installed": False,
        "passed_on_patched": True,
    }
    assert Path(proven["finding_path"]).is_file()
    assert unproven["status"] == "unproven"
    assert "were not measured" in unproven["reason"]
    assert unproven["comparison_ids"]
    assert unproven["finding_path"] is None

    text = _audit_patch(demo, "list", "--deep-audit", audit["id"])
    assert f"[proven]: {_TOTAL} correctness" in text
    assert f"[unproven]: {_SUMMARY} efficiency" in text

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

"""REQ-PIPELINE-109 AC-1 and AC-3: the stored audit-patch rows and the model-free planner."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_server.audit_patch import AuditPatchPlanError, AuditPatchPlanner
from artalized_server.audit_patch_nodes import InstalledNode, PatchableFile
from artalized_server.run_monitor import NewAuditPatch, RunMonitorStore
from tests.audit_patch_world import (
    CHECK,
    INLINE,
    INNER,
    PUBLISH,
    REPORT,
    SCOPE_CATALOG,
    AuditPatchWorld,
)
from tests.deep_audit_rows import insert_deep_verdict

AGENT = "pack:pipe/agent"


@pytest.fixture
def store(tmp_path: Path) -> RunMonitorStore:
    return RunMonitorStore(tmp_path / "state.db")


@pytest.fixture
def deep_audit_id(store: RunMonitorStore) -> str:
    return store.create_deep_audit_plan("project", "pipe", {}, 1000, None)["id"]


@pytest.fixture
def verdict_ids(tmp_path: Path, store: RunMonitorStore, deep_audit_id: str) -> list[str]:
    """Two findings of the deep audit on one execution."""
    branch = store.get_or_create_branch("pipe", "main")
    run = store.create_run("pipe", branch["id"], "api", "snap")
    node_run = IdentityStore(tmp_path / "state.db").create_node_run(
        run["id"], node_id="agent", node_type="agent", definition_hash="hash-1"
    )
    return [
        insert_deep_verdict(
            store, deep_audit_id, [node_run["id"]], scope, "finding", definition_hash="hash-1"
        )["id"]
        for scope in ("intent", "efficiency")
    ]


def _add_patch(store: RunMonitorStore, deep_audit_id: str, verdict_id: str, status: str) -> dict:
    """Record a patch of the verdict under a plan of its own."""
    plan = store.create_audit_patch_plan("project", deep_audit_id, {}, 100)
    patch = NewAuditPatch(verdict_id, AGENT, "intent", "hash-1", status=status)
    return store.create_audit_patches(plan["id"], [patch])[0]


def test_a_verdict_gets_at_most_one_proven_patch(store, deep_audit_id, verdict_ids) -> None:
    first, second = (_add_patch(store, deep_audit_id, verdict_ids[0], "judging") for _ in range(2))
    other = _add_patch(store, deep_audit_id, verdict_ids[1], "judging")
    store.update_audit_patch(first["id"], status="proven")

    with pytest.raises(sqlite3.IntegrityError):
        store.update_audit_patch(second["id"], status="proven")

    assert store.get_audit_patch(second["id"])["status"] == "judging"
    assert store.update_audit_patch(second["id"], status="unproven")["status"] == "unproven"
    assert store.update_audit_patch(other["id"], status="proven")["status"] == "proven"


@pytest.mark.parametrize(
    ("status", "blocks"),
    [
        ("authoring", True),
        ("replaying", True),
        ("judging", True),
        ("proven", True),
        ("unproven", False),
        ("not_patched", False),
    ],
)
def test_only_a_proven_or_in_progress_patch_blocks_its_verdict(
    store, deep_audit_id, verdict_ids, status: str, blocks: bool
) -> None:
    _add_patch(store, deep_audit_id, verdict_ids[0], "not_patched")
    patch = _add_patch(store, deep_audit_id, verdict_ids[0], status)

    blocking = store.get_blocking_audit_patch(verdict_ids[0])

    assert (blocking["id"] if blocking is not None else None) == (patch["id"] if blocks else None)
    assert store.get_blocking_audit_patch(verdict_ids[1]) is None


def test_a_proposed_plan_blocks_nothing(store, deep_audit_id, verdict_ids) -> None:
    store.create_audit_patch_plan("project", deep_audit_id, {"findings": verdict_ids}, 100)

    assert store.get_blocking_audit_patch(verdict_ids[0]) is None


def test_plan_and_patch_fields_survive_a_reopened_database(
    tmp_path, store, deep_audit_id, verdict_ids
) -> None:
    plan = store.create_audit_patch_plan("project", deep_audit_id, {"findings": [1]}, 100)
    patch = store.create_audit_patches(
        plan["id"], [NewAuditPatch(verdict_ids[0], AGENT, "intent", "hash-1")]
    )[0]
    assert (patch["status"], patch["patch"], patch["steps"]) == ("authoring", None, [])
    store.update_audit_patch_plan(plan["id"], status="approved", dropped=[verdict_ids[1]])
    store.update_audit_patch(
        patch["id"], patch={"assets": {"a.sh": "x"}}, steps=[{"kind": "author"}]
    )

    reopened = RunMonitorStore(tmp_path / "state.db")

    assert reopened.list_audit_patch_plans(status="proposed") == []
    [stored_plan] = reopened.list_audit_patch_plans(deep_audit_id=deep_audit_id)
    assert stored_plan == reopened.get_audit_patch_plan(plan["id"])
    assert (stored_plan["plan"], stored_plan["dropped"]) == ({"findings": [1]}, [verdict_ids[1]])
    [stored_patch] = reopened.list_audit_patches(plan_id=plan["id"])
    assert stored_patch["deep_audit_id"] == deep_audit_id
    assert stored_patch["patch"] == {"assets": {"a.sh": "x"}}
    assert stored_patch["steps"] == [{"kind": "author"}]
    with pytest.raises(ValueError, match="verdict_id"):
        reopened.update_audit_patch(patch["id"], verdict_id="other")


# -- The planner --------------------------------------------------------------------------------


@pytest.fixture
def world(tmp_path: Path, monkeypatch) -> AuditPatchWorld:
    monkeypatch.setattr(
        "artalized_server.audit_patch.load_scope_catalog",
        lambda _workspace: SCOPE_CATALOG,
    )
    return AuditPatchWorld(tmp_path)


def _reasons(record: dict) -> dict[str, str]:
    return {entry["verdict_id"]: entry["reason"] for entry in record["plan"]["not_patched"]}


def test_standing_findings_are_planned_with_an_estimate_and_the_cap_is_their_sum(world) -> None:
    script_runs = [world.execution(CHECK) for _ in range(2)]
    agent_run = world.execution(REPORT, tokens=1000)
    world.execution(REPORT, tokens=3000)
    world.execution(REPORT)
    verdicts = {
        "correctness": world.finding(script_runs, "correctness"),
        "robustness": world.finding(script_runs, "robustness"),
        "intent": world.finding([agent_run], "intent"),
        "efficiency": world.finding([agent_run], "efficiency"),
    }
    before = world.counts()

    record = world.plan(list(verdicts.values()))

    assert world.counts() == before
    assert record["status"] == "proposed"
    assert record["plan"]["not_patched"] == []
    assert world.store.list_audit_patches(plan_id=record["id"]) == []
    planned = {entry["scope"]: entry for entry in record["plan"]["findings"]}
    assert {scope: entry["verdict_id"] for scope, entry in planned.items()} == verdicts
    assert planned["correctness"]["patchable_files"] == ["check.sh"]
    assert planned["intent"]["patchable_files"] == ["report.md"]
    # A script invokes no model; an agent costs samples x 2 sides x the mean measured tokens.
    assert planned["correctness"]["estimate"]["replay_tokens"] == 0
    assert planned["intent"]["samples_per_side"] == 3
    assert planned["intent"]["estimate"]["replay_tokens"] == 3 * 2 * 2000
    # The auditor checks only the patched side where a regression test decides.
    assert {scope: entry["judging_sessions"] for scope, entry in planned.items()} == {
        "correctness": 2,
        "robustness": 0,
        "intent": 2,
        "efficiency": 2,
    }
    for entry in planned.values():
        estimate = entry["estimate"]
        assert estimate["authoring_tokens"] > 0
        assert entry["estimate_tokens"] == (
            estimate["authoring_tokens"] + estimate["replay_tokens"] + estimate["judging_tokens"]
        )
        assert [execution["preflight"]["outcome"] for execution in entry["executions"]] == [
            "ready"
        ] * len(entry["executions"])
        assert entry["can_be_proven"] is True
    assert record["cap_tokens"] == sum(entry["estimate_tokens"] for entry in planned.values())


def test_an_agent_without_measured_tokens_is_estimated_from_its_evidence(world) -> None:
    verdict_id = world.finding([world.execution(REPORT)], "efficiency")

    [entry] = world.plan([verdict_id])["plan"]["findings"]

    assert entry["estimate"]["replay_basis"] == "evidence_size"
    assert entry["estimate"]["replay_tokens"] > 0


def test_findings_that_cannot_be_patched_are_reported_each_with_its_own_reason(world) -> None:
    check_run = world.execution(CHECK)
    superseded = world.finding([check_run], "intent")
    earlier_audit = world.deep_audit_id
    world.deep_audit_id = world.store.create_deep_audit_plan(
        world.project_id, world.pipeline_id, {}, 1000, None
    )["id"]
    world.finding([check_run], "intent")
    world.deep_audit_id = earlier_audit
    fit = world.finding([check_run], "fit")
    passed = world.finding([check_run], "efficiency", "pass")
    inline = world.finding([world.execution(INLINE)], "intent")
    changed = world.finding([world.execution(REPORT)], "intent")
    removed = world.finding([world.execution("workspace:ap/gone", definition_hash="h")], "intent")
    world.write("prompts/report.md", "Summarise it better.\n")

    record = world.plan([superseded, fit, passed, inline, changed, removed])

    reasons = _reasons(record)
    assert record["plan"]["findings"] == []
    assert record["cap_tokens"] == 0
    assert "no longer stands" in reasons[superseded]
    assert "fit" in reasons[fit]
    assert "pass" in reasons[passed]
    assert "inline prompt" in reasons[inline]
    assert "changed since" in reasons[changed]
    assert "not a node" in reasons[removed]
    rows = world.store.list_audit_patches(plan_id=record["id"])
    assert {row["verdict_id"]: (row["status"], row["reason"]) for row in rows} == {
        verdict_id: ("not_patched", reason) for verdict_id, reason in reasons.items()
    }


def test_the_preflight_names_a_replay_that_cannot_prove_the_patch(world) -> None:
    refused = world.finding([world.execution(CHECK, snapshot=False)], "correctness")
    external = world.finding([world.execution(PUBLISH)], "correctness")
    nested = world.finding([world.execution(INNER)], "correctness")
    other_profile = world.finding([world.execution(REPORT, profile="other")], "intent")

    record = world.plan([refused, external, nested, other_profile])

    assert record["plan"]["not_patched"] == []
    entries = {entry["verdict_id"]: entry for entry in record["plan"]["findings"]}
    preflights = {key: entry["executions"][0]["preflight"] for key, entry in entries.items()}
    assert {key: (value["outcome"], value["code"]) for key, value in preflights.items()} == {
        refused: ("refused", "no_replay_snapshot"),
        external: ("refused", "external_without_recorded_responses"),
        nested: ("refused", "node_not_replayable"),
        other_profile: ("definition_differs", None),
    }
    assert not any(entry["can_be_proven"] for entry in entries.values())
    # No regression test is rendered for an external script, so the auditor judges both sides.
    assert entries[external]["judging_sessions"] == 2


def test_a_patch_that_may_have_no_regression_test_is_estimated_with_both_sides_judged(
    world, monkeypatch
) -> None:
    """A contract without a recorded output to check gets no test; then both sides are judged."""
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    [tested] = world.plan([verdict_id])["plan"]["findings"]
    patchable_files = InstalledNode.patchable_files
    world.write("contract.json", '{"name": "check"}\n')
    contract = PatchableFile("contract.json", "contract", world.workspace / "contract.json")
    monkeypatch.setattr(
        InstalledNode,
        "patchable_files",
        lambda installed: {**patchable_files(installed), contract.name: contract},
    )

    [untested] = world.plan([verdict_id])["plan"]["findings"]

    assert (tested["judging_sessions"], untested["judging_sessions"]) == (1, 2)


def test_a_replay_on_the_mock_profile_is_a_substitute_for_a_live_recording(
    world, monkeypatch
) -> None:
    prepare = world.store.prepare_node_replay

    def _on_the_mock_route(*arguments):
        prepared = prepare(*arguments)
        prepared.fidelity["external_responses"] = {"status": "substituted", "detail": "mocked"}
        return prepared

    monkeypatch.setattr(world.store, "prepare_node_replay", _on_the_mock_route)
    verdict_id = world.finding([world.execution(CHECK)], "correctness")

    [entry] = world.plan([verdict_id])["plan"]["findings"]

    assert entry["executions"][0]["preflight"] == {
        "outcome": "mock_substitute",
        "code": None,
        "message": "mocked",
    }
    assert entry["can_be_proven"] is False


@pytest.mark.parametrize("status", ["proven", "judging"])
def test_a_verdict_with_a_proven_or_running_patch_is_refused_naming_it(world, status) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    patch = _add_patch(world.store, world.deep_audit_id, verdict_id, status)

    with pytest.raises(AuditPatchPlanError, match=patch["id"]) as refusal:
        world.plan([verdict_id])

    assert refusal.value.field == "verdict_ids"
    assert len(world.store.list_audit_patch_plans(deep_audit_id=world.deep_audit_id)) == 1


def test_a_malformed_request_is_refused_naming_the_field(world) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    planner = AuditPatchPlanner(world.store, world.db_path)
    for project_id, deep_audit_id, verdict_ids, field in (
        (world.project_id, world.deep_audit_id, [], "verdict_ids"),
        (world.project_id, world.deep_audit_id, "text", "verdict_ids"),
        (world.project_id, world.deep_audit_id, ["unknown"], "verdict_ids"),
        (world.project_id, "unknown", [verdict_id], "deep_audit_id"),
        ("another-project", world.deep_audit_id, [verdict_id], "deep_audit_id"),
    ):
        with pytest.raises(AuditPatchPlanError) as refusal:
            planner.plan(project_id, deep_audit_id, verdict_ids)
        assert refusal.value.field == field
    assert world.store.list_audit_patch_plans() == []


def test_the_patchable_files_of_a_pack_script_name_their_kind_and_pack_path(tmp_path) -> None:
    pack = tmp_path / ".artalized" / "packs" / "demo"
    files = {
        "scripts/run.sh": '#!/bin/sh\n"$ARTALIZED_PACK_ROOT"/scripts/shared/helper.sh\n',
        "scripts/shared/helper.sh": "#!/bin/sh\necho hi\n",
        "nodes/step/context.md": "Do it.\n",
        "nodes/step/contract.json": '{"name": "step"}\n',
    }
    for relative, text in files.items():
        (pack / relative).parent.mkdir(parents=True, exist_ok=True)
        (pack / relative).write_text(text)
    node = PipelineNode(
        id="step", type=NodeType.SCRIPT, script="demo:scripts/run.sh", skill="demo:step"
    )
    installed = InstalledNode(tmp_path, pack / "pipelines" / "p.yaml", None, node, "hash")

    found = {
        name: (file.kind, file.pack_path) for name, file in installed.patchable_files().items()
    }

    assert found == {
        "context.md": ("brief", None),
        "contract.json": ("contract", None),
        "helper.sh": ("helper", "scripts/shared/helper.sh"),
        "run.sh": ("script", "scripts/run.sh"),
    }

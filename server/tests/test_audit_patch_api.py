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

# ruff: noqa: F811

"""REQ-PIPELINE-109 AC-005: the `audit_patches.plan/approve/get/list` verbs."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest

from artalized_pipeline.history_config import HistorySettings
from artalized_server.api import WebSocketAPI
from artalized_server.projects import ProjectRegistry
from artalized_server.run_start_gate import UpgradeInProgressError
from artalized_server.runner import PipelineRunner
from tests.audit_patch_stand_ins import Author, usable
from tests.audit_patch_world import CHECK, REPORT, AuditPatchWorld
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _send_recv,
    deployer,
    session_store,
    verifier,
)
from tests.test_audit_patch_service import (  # noqa: F401  (fixtures are consumed by name)
    COMMIT,
    FIXED,
    MERGED_HASH,
    TESTED,
    _claim,
    _integration_run,
    _later_run,
    _service,
    author,
    judge,
    replays,
    world,
)

FIXTURE_PATH = (
    Path(__file__).resolve().parents[1]
    / "artalized_server"
    / "wire_fixtures"
    / "audit_patch_wire.json"
)


@pytest.fixture
async def patch_api(world, author, replays, judge, deployer, session_store, verifier, tmp_path):
    author.answers = {
        "correctness": lambda item: usable(item, {"check.sh": FIXED}, **TESTED),
        "intent": lambda item: usable(item, {"check.sh": FIXED}, **TESTED),
        "efficiency": lambda item: usable(item, {"report.md": "Be brief.\n"}),
    }
    replays.tokens = {"a": 100, "b": 120}
    service = _service(world, author, replays, judge)
    server = WebSocketAPI(
        world.registry,
        world.state,
        PipelineRunner(world.registry, pipeline_fn=lambda *args, **kwargs: None),
        ProjectRegistry(world.state),
        deployer,
        world.store,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        audit_patch_service=service,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server, service
    await service.wait_idle()
    await server.stop()


async def _call(ws, world: AuditPatchWorld, verb: str, **arguments) -> dict:
    return await _send_recv(
        ws, {"type": f"audit_patches.{verb}", "project_id": world.project_id, **arguments}
    )


async def _plan(ws, world: AuditPatchWorld, verdict_ids: object) -> dict:
    return await _call(
        ws, world, "plan", deep_audit_id=world.deep_audit_id, verdict_ids=verdict_ids
    )


def _error(reply: dict) -> tuple:
    return reply["type"], reply.get("code"), reply.get("field")


async def test_plan_stores_a_proposal_and_only_approve_starts_the_author(
    patch_api, world: AuditPatchWorld, author: Author
) -> None:
    server, service = patch_api
    runs = [world.execution(CHECK)]
    kept, dropped = world.finding(runs, "correctness"), world.finding(runs, "intent")
    async with await _connect(server) as ws:
        planned = await _plan(ws, world, [kept, dropped])
        await service.wait_idle()
        assert author.calls == []
        cap_tokens = planned["plan"]["cap_tokens"] - 1
        approval = await _call(
            ws,
            world,
            "approve",
            plan_id=planned["plan"]["id"],
            drop=[dropped],
            cap_tokens=cap_tokens,
        )
        await service.wait_idle()
        got = await _call(ws, world, "get", plan_id=planned["plan"]["id"])

    assert (planned["type"], planned["plan"]["status"]) == ("audit_patch_plan", "proposed")
    assert (approval["type"], approval["plan"]["status"]) == ("audit_patch_approval", "running")
    assert [call["cap"] for call in author.calls] == [cap_tokens]
    assert (got["type"], got["plan"]["status"]) == ("audit_patch_plan", "completed")
    assert got["plan"]["dropped"] == [dropped]
    assert [patch["verdict_id"] for patch in got["plan"]["patches"]] == [kept]


async def test_a_plan_of_another_project_answers_like_an_unknown_one(
    patch_api, world: AuditPatchWorld, author: Author
) -> None:
    server, _service_ = patch_api
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    async with await _connect(server) as ws:
        plan_id = (await _plan(ws, world, [verdict_id]))["plan"]["id"]
        for verb in ("approve", "get"):
            unknown = await _call(ws, world, verb, plan_id="nope")
            foreign = await _call(ws, world, verb, plan_id=plan_id, project_id="other-project")
            assert unknown == foreign
            assert _error(unknown) == ("error", "invalid_request", "plan_id")
        foreign_audit = await _call(
            ws,
            world,
            "plan",
            project_id="other-project",
            deep_audit_id=world.deep_audit_id,
            verdict_ids=[verdict_id],
        )
        listed = await _call(
            ws, world, "list", project_id="other-project", deep_audit_id=world.deep_audit_id
        )
    assert _error(foreign_audit) == ("error", "invalid_request", "deep_audit_id")
    assert (listed["type"], listed["audit_patches"]) == ("audit_patches_list", [])
    assert author.calls == []


@pytest.mark.parametrize(
    ("verb", "arguments", "field"),
    [
        ("plan", {"deep_audit_id": ["x"], "verdict_ids": ["v"]}, "deep_audit_id"),
        ("plan", {"verdict_ids": "text"}, "verdict_ids"),
        ("plan", {"verdict_ids": []}, "verdict_ids"),
        ("plan", {}, "verdict_ids"),
        ("plan", {"verdict_ids": ["unknown"]}, "verdict_ids"),
        ("approve", {"plan_id": {"a": 1}}, "plan_id"),
        ("approve", {"drop": "text"}, "drop"),
        ("approve", {"cap_tokens": "5"}, "cap_tokens"),
        ("approve", {"cap_tokens": 10**12}, "cap_tokens"),
        ("get", {"plan_id": 5}, "plan_id"),
        ("get", {"project_id": ["x"]}, "project_id"),
        ("list", {}, "deep_audit_id"),
        ("list", {"deep_audit_id": "a", "run_id": "b"}, "run_id"),
        ("list", {"run_id": ["x"]}, "run_id"),
    ],
)
async def test_a_malformed_request_names_its_field_and_starts_nothing(
    patch_api, world: AuditPatchWorld, author: Author, verb: str, arguments: dict, field: str
) -> None:
    server, _service_ = patch_api
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    async with await _connect(server) as ws:
        defaults = {"plan": {"deep_audit_id": world.deep_audit_id}, "list": {}}
        if verb not in defaults:
            defaults[verb] = {"plan_id": (await _plan(ws, world, [verdict_id]))["plan"]["id"]}
        reply = await _call(ws, world, verb, **{**defaults[verb], **arguments})
    assert _error(reply) == ("error", "invalid_request", field)
    assert author.calls == []


async def test_an_author_pipeline_that_cannot_start_answers_unavailable(
    patch_api, world: AuditPatchWorld
) -> None:
    server, service = patch_api
    # Without a launcher the service looks up the author pipeline, which is not registered.
    service._author_launcher = service._launch_author
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    async with await _connect(server) as ws:
        plan_id = (await _plan(ws, world, [verdict_id]))["plan"]["id"]
        reply = await _call(ws, world, "approve", plan_id=plan_id)
        got = await _call(ws, world, "get", plan_id=plan_id)
    assert _error(reply) == ("error", "unavailable", None)
    assert "not registered" in reply["message"]
    assert got["plan"]["status"] == "failed"


async def test_an_approval_during_a_server_upgrade_leaves_the_plan_to_be_approved_again(
    patch_api, world: AuditPatchWorld, author: Author
) -> None:
    server, service = patch_api

    async def refuse(*_arguments) -> str:
        raise UpgradeInProgressError("an upgrade is in progress")

    service._author_launcher = refuse
    runs = [world.execution(CHECK)]
    verdict_id, not_patched = world.finding(runs, "correctness"), world.finding(runs, "fit")
    async with await _connect(server) as ws:
        planned = (await _plan(ws, world, [verdict_id, not_patched]))["plan"]
        refused = await _call(
            ws, world, "approve", plan_id=planned["id"], cap_tokens=planned["cap_tokens"] - 1
        )
        after = (await _call(ws, world, "get", plan_id=planned["id"]))["plan"]
        service._author_launcher = author
        accepted = await _call(ws, world, "approve", plan_id=planned["id"])
        await service.wait_idle()

    assert _error(refused) == ("error", "upgrade_in_progress", None)
    assert (after["status"], after["approved_cap_tokens"], after["dropped"]) == (
        "proposed",
        None,
        [],
    )
    assert [patch["verdict_id"] for patch in after["patches"]] == [not_patched]
    assert accepted["type"] == "audit_patch_approval"
    rows = world.store.list_audit_patches(plan_id=planned["id"])
    assert sorted(row["verdict_id"] for row in rows) == sorted([verdict_id, not_patched])


async def test_the_paid_runs_of_a_patch_plan_are_not_continued(
    patch_api, world: AuditPatchWorld
) -> None:
    """The plan has settled its patches, so a continuation would pay for results nobody reads."""
    server, service = patch_api
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    async with await _connect(server) as ws:
        plan_id = (await _plan(ws, world, [verdict_id]))["plan"]["id"]
        await service.approve(plan_id)
        await service.wait_idle()
        (patch,) = world.store.list_audit_patches(plan_id=plan_id)
        paid_runs = [patch["author_run_id"], *patch["judge_run_ids"]]
        replies = []
        for number, run_id in enumerate(paid_runs, start=100):
            world.execute(
                "UPDATE runs SET pipeline_id = ?, run_number = ?, status = 'failed' WHERE id = ?",
                (world.pipeline_id, number, run_id),
            )
            request = {"type": "runs.continue", "project_id": world.project_id, "run_id": run_id}
            replies += [
                await _send_recv(ws, {**request, "dry_run": dry_run}) for dry_run in (True, False)
            ]
    assert len(paid_runs) == 2
    for reply in replies:
        assert (reply["type"], reply.get("code")) == ("error", "audit_patch_run")
        assert reply["plan_id"] == plan_id
        assert "artalized audit-patch plan" in reply["message"]


async def test_get_answers_the_entries_of_list_with_the_patched_files_and_the_costs(
    patch_api, world: AuditPatchWorld
) -> None:
    server, service = patch_api
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    async with await _connect(server) as ws:
        plan_id = (await _plan(ws, world, [verdict_id]))["plan"]["id"]
        await _call(ws, world, "approve", plan_id=plan_id)
        await service.wait_idle()
        (detailed,) = (await _call(ws, world, "get", plan_id=plan_id))["plan"]["patches"]
        (listed,) = (await _call(ws, world, "list", deep_audit_id=world.deep_audit_id))[
            "audit_patches"
        ]
    assert set(detailed) - set(listed) == {"patch", "costs"}
    assert {name: detailed[name] for name in listed} == listed
    assert detailed["patch"]["assets"] == {"check.sh": FIXED}
    assert [cost["kind"] for cost in detailed["costs"]] == ["author", "replay", "judge"]


# -- Wire fixture -----------------------------------------------------------------------------

_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_HASH = re.compile(r"\b[0-9a-f]{64}\b")
_STAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)")
# The estimates count the characters of random ids and temporary paths.
_ESTIMATE = re.compile(
    r'("(?:estimate_tokens|authoring_tokens|judging_tokens|cap_tokens|approved_cap_tokens)": '
    r"|estimate of )[1-9]\d*"
)
# A step without a measurement is charged its estimate; a measured charge stays as it is.
_UNMEASURED_CHARGE = re.compile(r'("measured_tokens": null, "charged_tokens": )[1-9]\d*')


def _stabilized(captured: dict, workspace: Path) -> dict:
    """Replace the random ids, the paths and the clock of a capture by stable stand-ins."""
    text = json.dumps(captured).replace(str(workspace), "/workspace")
    for pattern, name in ((_ID, "id"), (_HASH, "hash")):
        seen: dict[str, str] = {}
        text = pattern.sub(
            lambda match, seen=seen, name=name: seen.setdefault(
                match.group(0), f"{name}-{len(seen) + 1}"
            ),
            text,
        )
    text = _ESTIMATE.sub(r"\g<1>1000", text)
    text = _UNMEASURED_CHARGE.sub(r"\g<1>1000", text)
    text = _STAMP.sub("2026-04-01T00:00:00Z", text)
    return json.loads(text)


def _took(world: AuditPatchWorld, node_run_id: str, seconds: int) -> None:
    """Give an execution a fixed duration, so the before/after delta does not follow the clock."""
    world.execute(
        "UPDATE node_runs SET start_timestamp = '2026-04-01T00:00:00Z', end_timestamp = ? "
        "WHERE id = ?",
        (f"2026-04-01T00:00:0{seconds}Z", node_run_id),
    )


async def test_audit_patch_wire_fixture_matches_real_wire(
    patch_api, world: AuditPatchWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The replies of a plan with two proven, one unproven and one not patched finding.

    One proven patch is merged by the run its claim names, the other by a run a person started.
    Set REGENERATE_UI_FIXTURES=1 to rewrite
    `server/artalized_server/wire_fixtures/audit_patch_wire.json`; the default run fails when the
    checked-in fixture has drifted from the wire.
    """
    monkeypatch.setattr(
        "artalized_server.audit_patch_listing.load_history_settings_or_defaults",
        lambda: HistorySettings(analytics_min_sample=1),
    )
    server, service = patch_api
    check, report = world.execution(CHECK), world.execution(REPORT, tokens=100)
    claimed = world.finding([check], "correctness")
    by_hand = world.finding([check], "intent")
    unproven = world.finding([report], "efficiency")
    not_patched = world.finding([check], "fit")
    audited_run = world.run_id
    async with await _connect(server) as ws:
        plan = await _plan(ws, world, [claimed, by_hand, unproven, not_patched])
        plan_id = plan["plan"]["id"]
        refused = await _call(ws, world, "approve", plan_id=plan_id, cap_tokens=10**12)
        approval = await _call(ws, world, "approve", plan_id=plan_id)
        await service.wait_idle()
        got = await _call(ws, world, "get", plan_id=plan_id)
        settled = await _call(ws, world, "list", deep_audit_id=world.deep_audit_id)

        patches = {patch["verdict_id"]: patch for patch in got["plan"]["patches"]}
        claimed_run = _integration_run(world, patches[claimed]["finding_path"], "completed")
        _claim(world, patches[claimed], "started", claimed_run)
        hand_run = _integration_run(world, patches[by_hand]["finding_path"], "completed")
        world.run_id = _later_run(world)
        _took(world, check, 4)
        _took(world, world.execution(CHECK, definition_hash=MERGED_HASH), 2)
        merged = await _call(ws, world, "list", deep_audit_id=world.deep_audit_id)
        of_run = await _call(ws, world, "list", run_id=audited_run)

    entries = {entry["verdict_id"]: entry for entry in merged["audit_patches"]}
    assert {verdict_id: entry["status"] for verdict_id, entry in entries.items()} == {
        claimed: "proven",
        by_hand: "proven",
        unproven: "unproven",
        not_patched: "not_patched",
    }
    for verdict_id, run_id in ((claimed, claimed_run), (by_hand, hand_run)):
        integration = entries[verdict_id]["integration"]
        assert (integration["run_id"], integration["commit"]) == (run_id, COMMIT)
        delta = entries[verdict_id]["definitions"]["delta"]
        assert delta["duration_seconds.p50"]["absolute"] == -2.0
    assert of_run["audit_patches"] == merged["audit_patches"]
    assert (of_run["run_id"], of_run["deep_audit_id"]) == (audited_run, None)

    captured = _stabilized(
        {
            "audit_patch_plan": plan,
            "audit_patch_approval_refused": refused,
            "audit_patch_approval": approval,
            "audit_patch_plan_get": got,
            "audit_patches_list": settled,
            "audit_patches_list_merged": merged,
        },
        world.workspace,
    )
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        FIXTURE_PATH.write_text(json.dumps(captured, indent=2) + "\n")
    assert json.loads(FIXTURE_PATH.read_text()) == captured

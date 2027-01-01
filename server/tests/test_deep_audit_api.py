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

"""REQ-PIPELINE-152 AC-002 and REQ-UI-138: the `deep_audit.plan/approve/get/list` verbs."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest

from artalized_server.api import WebSocketAPI
from artalized_server.deep_audit_service import DeepAuditService
from tests.run_audit_world import World, answer
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _send_recv,
    deployer,
    project_registry,
    registry,
    runner,
    session_store,
    store,
    verifier,
)
from tests.test_deep_audit_service import (  # noqa: F401  (fixtures are consumed by name)
    ALPHA,
    BETA,
    Auditor,
    _history,
    pinned_environment,
)

FIXTURE_PATH = (
    Path(__file__).resolve().parents[1]
    / "artalized_server"
    / "wire_fixtures"
    / "deep_audit_wire.json"
)


@pytest.fixture
def world(tmp_path: Path) -> World:
    (tmp_path / "world").mkdir()
    return World(tmp_path / "world")


@pytest.fixture
async def deep_api(world, runner, deployer, session_store, verifier, tmp_path):
    auditor = Auditor(world)
    service = DeepAuditService(
        world.monitor,
        world.registry,
        runner=None,
        db_path=world.db_path,
        launcher=auditor,
        poll_seconds=0.01,
    )
    server = WebSocketAPI(
        world.registry,
        world.state,
        runner,
        _projects(world),
        deployer,
        world.monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        deep_audit_service=service,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server, service, auditor
    await service.wait_idle()
    await server.stop()


def _projects(world: World):
    from artalized_server.projects import ProjectRegistry

    return ProjectRegistry(world.state)


async def _plan(ws, world: World, **arguments) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "deep_audit.plan",
            "project_id": world.project.id,
            "pipeline_id": world.audited.id,
            "nodes": [ALPHA, BETA],
            **arguments,
        },
    )


async def test_plan_replies_with_a_proposed_plan_and_starts_nothing(deep_api, world) -> None:
    server, _service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        reply = await _plan(ws, world)
    assert reply["type"] == "deep_audit_plan"
    assert reply["plan"]["status"] == "proposed"
    assert {node["node_identity"] for node in reply["plan"]["plan"]["nodes"]} == {ALPHA, BETA}
    assert auditor.calls == []


async def test_plan_without_a_selection_is_an_invalid_request(deep_api, world) -> None:
    server, _service, _auditor = deep_api
    async with await _connect(server) as ws:
        reply = await _send_recv(
            ws,
            {
                "type": "deep_audit.plan",
                "project_id": world.project.id,
                "pipeline_id": world.audited.id,
            },
        )
    assert reply["type"] == "error"
    assert reply["code"] == "invalid_request"


async def test_approve_runs_the_plan_and_get_reports_cost_and_verdicts(deep_api, world) -> None:
    server, service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        planned = (await _plan(ws, world))["plan"]
        approval = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": planned["id"],
                "drop": [BETA],
            },
        )
        await service.wait_idle()
        got = await _send_recv(
            ws,
            {
                "type": "deep_audit.get",
                "project_id": world.project.id,
                "deep_audit_id": planned["id"],
            },
        )
    assert approval["type"] == "deep_audit_approval"
    assert approval["status"] == "running"
    assert [item["node_identity"] for item in auditor.calls[0]["items"]] == [ALPHA]
    assert got["type"] == "deep_audit"
    assert got["deep_audit"]["status"] == "completed"
    assert got["deep_audit"]["measured_tokens"] > 0
    assert got["deep_audit"]["verdicts"]
    assert {entry["node_identity"] for entry in got["deep_audit"]["not_covered"]} == {BETA}


async def test_approve_is_refused_for_an_unknown_plan_and_a_foreign_project(
    deep_api, world
) -> None:
    server, _service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        planned = (await _plan(ws, world))["plan"]
        unknown = await _send_recv(
            ws,
            {"type": "deep_audit.approve", "project_id": world.project.id, "deep_audit_id": "nope"},
        )
        foreign = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": "other-project",
                "deep_audit_id": planned["id"],
            },
        )
        refused = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": planned["id"],
                "drop": ["missing-node"],
            },
        )
    assert unknown["code"] == foreign["code"] == "invalid_request"
    assert refused["code"] == "invalid_request"
    assert refused["field"] == "drop"
    assert auditor.calls == []


@pytest.mark.parametrize(
    ("verb", "field", "value"),
    [
        ("plan", "nodes", ALPHA),
        ("plan", "nodes", 5),
        ("plan", "nodes", [""]),
        ("plan", "rejudge", ALPHA),
        ("approve", "drop", BETA),
        ("approve", "drop", 5),
    ],
)
async def test_a_malformed_node_list_is_an_invalid_request_naming_the_field(
    deep_api, world, verb: str, field: str, value: object
) -> None:
    server, _service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        if verb == "plan":
            reply = await _plan(ws, world, **{field: value})
        else:
            planned = (await _plan(ws, world))["plan"]
            reply = await _send_recv(
                ws,
                {
                    "type": "deep_audit.approve",
                    "project_id": world.project.id,
                    "deep_audit_id": planned["id"],
                    field: value,
                },
            )
    assert (reply["type"], reply.get("code"), reply.get("field")) == (
        "error",
        "invalid_request",
        field,
    )
    assert "list" in reply["message"]
    assert auditor.calls == []


async def test_an_auditor_run_of_a_deep_audit_is_not_continued(deep_api, world) -> None:
    """Its plan is closed, so a continuation would pay for verdicts nobody stores."""
    server, service, auditor = deep_api
    auditor.run_status = "failed"
    _history(world)
    async with await _connect(server) as ws:
        planned = (await _plan(ws, world))["plan"]
        await service.approve(planned["id"])
        await service.wait_idle()
        audit_run_id = world.monitor.get_deep_audit_plan(planned["id"])["audit_run_id"]
        world.execute(
            "UPDATE runs SET pipeline_id = ? WHERE id = ?", (world.auditor.id, audit_run_id)
        )
        replies = [
            await _send_recv(
                ws,
                {
                    "type": "runs.continue",
                    "project_id": world.project.id,
                    "run_id": audit_run_id,
                    "dry_run": dry_run,
                },
            )
            for dry_run in (True, False)
        ]
    for reply in replies:
        assert (reply["type"], reply.get("code")) == ("error", "deep_audit_run")
        assert reply["deep_audit_id"] == planned["id"]
        assert "artalized deep-audit plan" in reply["message"]


async def test_approve_after_the_history_changed_returns_the_rebuilt_plan(deep_api, world) -> None:
    server, _service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        planned = (await _plan(ws, world))["plan"]
        _history(world, runs=1)
        reply = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": planned["id"],
            },
        )
    assert reply["status"] == "superseded"
    assert reply["plan"]["id"] != planned["id"]
    assert reply["plan"]["status"] == "proposed"
    assert auditor.calls == []


# -- REQ-UI-138: the listing ----------------------------------------------------------------


async def _list(ws, world: World, **arguments) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "deep_audit.list",
            "project_id": world.project.id,
            "pipeline_id": world.audited.id,
            **arguments,
        },
    )


async def _judge(service: DeepAuditService, ws, world: World, **arguments) -> str:
    deep_audit_id = (await _plan(ws, world, **arguments))["plan"]["id"]
    await service.approve(deep_audit_id)
    await service.wait_idle()
    return deep_audit_id


def _standing(reply: dict) -> dict[str, dict[str, tuple[str, str]]]:
    return {
        node["node_identity"]: {
            entry["scope"]: (entry["verdict"], entry["deep_audit_id"]) for entry in node["verdicts"]
        }
        for node in reply["standing_verdicts"]
    }


async def test_list_is_newest_first_bounded_and_starts_nothing(deep_api, world) -> None:
    server, service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        judged = await _judge(service, ws, world, nodes=[ALPHA])
        proposed = (await _plan(ws, world, nodes=[BETA]))["plan"]["id"]
        calls = len(auditor.calls)
        plans_before = world.rows("SELECT * FROM deep_audit_plans ORDER BY id")
        everything = await _list(ws, world)
        newest = await _list(ws, world, limit=1)
        above_the_maximum = await _list(ws, world, limit=10**6)

    assert everything["type"] == "deep_audit_list"
    assert [(entry["id"], entry["status"]) for entry in everything["deep_audits"]] == [
        (proposed, "proposed"),
        (judged, "completed"),
    ]
    assert everything["deep_audits"][0]["measured_tokens"] is None
    assert everything["deep_audits"][1]["measured_tokens"] > 0
    assert everything["deep_audits"][1]["node_count"] == 1
    assert "plan" not in everything["deep_audits"][0]
    assert [entry["id"] for entry in newest["deep_audits"]] == [proposed]
    # The limit bounds the listing, never the badges.
    assert newest["standing_verdicts"] == everything["standing_verdicts"]
    assert above_the_maximum == everything
    assert len(auditor.calls) == calls
    assert [tuple(row) for row in world.rows("SELECT * FROM deep_audit_plans ORDER BY id")] == [
        tuple(row) for row in plans_before
    ]


async def test_list_serves_the_latest_verdicts_of_the_current_definition_only(
    deep_api, world
) -> None:
    server, service, auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        await _judge(service, ws, world, nodes=[ALPHA])
        latest = await _judge(service, ws, world, nodes=[ALPHA], rejudge=[ALPHA])
        before = await _list(ws, world)
        world.agent_node(world.make_run(), "alpha", "hash-alpha-changed", variable_scope=None)
        after = await _list(ws, world)

    standing = _standing(before)
    assert set(standing) == {ALPHA}
    assert set(standing[ALPHA].values()) == {("pass", latest)}
    assert before["standing_verdicts"][0]["definition_hash"] == "hash-alpha"
    assert after["standing_verdicts"] == []
    assert after["deep_audits"] == before["deep_audits"]


async def test_list_shows_an_unauditable_verdict_only_where_nothing_was_judged(
    deep_api, world
) -> None:
    server, service, auditor = deep_api
    judged_factory = auditor.verdict_factory
    auditor.verdict_factory = lambda item: "no verdict object"
    _history(world)
    async with await _connect(server) as ws:
        failed = await _judge(service, ws, world, nodes=[ALPHA])
        unjudged = await _list(ws, world)
        auditor.verdict_factory = judged_factory
        judged = await _judge(service, ws, world, nodes=[ALPHA])
        auditor.verdict_factory = lambda item: "no verdict object"
        await _judge(service, ws, world, nodes=[ALPHA], rejudge=[ALPHA])
        rejudged = await _list(ws, world)

    assert set(_standing(unjudged)[ALPHA].values()) == {("unauditable", failed)}
    assert set(_standing(rejudged)[ALPHA].values()) == {("pass", judged)}


async def test_list_carries_the_severity_of_a_finding(deep_api, world) -> None:
    server, service, auditor = deep_api
    auditor.verdict_factory = lambda item: answer(
        item, verdict="finding", severity="warn", reason="Not good enough."
    )
    _history(world)
    async with await _connect(server) as ws:
        await _judge(service, ws, world, nodes=[ALPHA])
        reply = await _list(ws, world)

    intent = next(
        entry for entry in reply["standing_verdicts"][0]["verdicts"] if entry["scope"] == "intent"
    )
    assert (intent["verdict"], intent["severity"]) == ("finding", "warn")


async def test_list_shows_another_project_nothing(deep_api, world) -> None:
    server, service, _auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        await _judge(service, ws, world, nodes=[ALPHA])
        foreign = await _list(ws, world, project_id="other-project")
        unknown = await _list(ws, world, pipeline_id="no-such-pipeline")

    for reply in (foreign, unknown):
        assert (reply["deep_audits"], reply["standing_verdicts"]) == ([], [])


@pytest.mark.parametrize("limit", [0, -1, True, "5", 1.5])
async def test_list_refuses_a_limit_that_is_no_positive_integer(deep_api, world, limit) -> None:
    server, _service, _auditor = deep_api
    async with await _connect(server) as ws:
        reply = await _list(ws, world, limit=limit)
    assert (reply["type"], reply["code"]) == ("error", "invalid_request")


async def test_list_names_a_missing_pipeline_id(deep_api, world) -> None:
    server, _service, _auditor = deep_api
    async with await _connect(server) as ws:
        reply = await _send_recv(ws, {"type": "deep_audit.list", "project_id": world.project.id})
    assert (reply["type"], reply["field"]) == ("error", "pipeline_id")


# -- Wire fixture -----------------------------------------------------------------------------

_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_HASH = re.compile(r"\b[0-9a-f]{64}\b")
_SIZE = re.compile(r'"evidence_size": \d+')
_TOKENS = re.compile(
    r'("(?:estimate_tokens|cap_tokens|approved_cap_tokens)": |estimate of )[1-9]\d*'
)
_STAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)")


def _stabilized(captured: dict, fixed: dict[str, str]) -> dict:
    """Replace the random ids and the clock of a capture by stable stand-ins."""
    text = json.dumps(captured)
    for random_id, stable_id in fixed.items():
        text = text.replace(random_id, stable_id)
    seen: dict[str, str] = {}
    text = _ID.sub(lambda match: seen.setdefault(match.group(0), f"id-{len(seen) + 1}"), text)
    # A fingerprint hashes the random ids of the audited runs, so it differs on every capture.
    text = _HASH.sub("fingerprint", text)
    # The evidence size counts the characters of random ids and temporary paths.
    text = _SIZE.sub('"evidence_size": 1', text)
    # The estimates follow that size, down to the digits of a measured duration.
    # The cap of a plan without a session stays 0.
    text = _TOKENS.sub(r"\g<1>1000", text)
    text = _STAMP.sub("2026-04-01T00:00:00Z", text)
    return json.loads(text)


async def test_deep_audit_wire_fixture_matches_real_wire(deep_api, world) -> None:
    """The plan (new and already judged), approve, get and list replies are the server's own.

    Set REGENERATE_UI_FIXTURES=1 to rewrite
    `server/artalized_server/wire_fixtures/deep_audit_wire.json`; the default run fails when the
    checked-in fixture has drifted from the wire.
    """
    server, service, _auditor = deep_api
    _history(world)
    async with await _connect(server) as ws:
        plan = await _plan(ws, world)
        accepted = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": plan["plan"]["id"],
                "drop": [BETA],
            },
        )
        await service.wait_idle()
        got = await _send_recv(
            ws,
            {
                "type": "deep_audit.get",
                "project_id": world.project.id,
                "deep_audit_id": plan["plan"]["id"],
            },
        )
        already_judged = await _plan(ws, world, nodes=[ALPHA])
        listed = await _list(ws, world)
        second = (await _plan(ws, world, rejudge=[ALPHA]))["plan"]
        _history(world, runs=1)
        superseded = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": second["id"],
            },
        )
        refused = await _send_recv(
            ws,
            {
                "type": "deep_audit.approve",
                "project_id": world.project.id,
                "deep_audit_id": superseded["plan"]["id"],
                "cap_tokens": 10**12,
            },
        )
    captured = _stabilized(
        {
            "deep_audit_plan": plan,
            "deep_audit_approval_running": accepted,
            "deep_audit_approval_superseded": superseded,
            "deep_audit_approval_refused": refused,
            "deep_audit_get": got,
            "deep_audit_plan_already_judged": already_judged,
            "deep_audit_list": listed,
        },
        {world.project.id: "project-deep-1", world.audited.id: "pipeline-deep-1"},
    )
    rendered = json.dumps(captured, indent=2) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        FIXTURE_PATH.write_text(rendered)
    assert json.loads(FIXTURE_PATH.read_text()) == captured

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

"""REQ-PIPELINE-152 AC-002, AC-003 and AC-004: approval, dispatch, ingest, cost and coverage."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from artalized_pipeline.audit_model import SCOPES, SPEND_CAP_SKIP_REASON
from artalized_server import pipeline_audit
from artalized_server.audit_verdicts import (
    list_deep_verdicts_for_deep_audit,
    list_deep_verdicts_for_definition_hash,
    list_deep_verdicts_for_node_run,
    list_verdicts_for_node_run,
    list_verdicts_for_run,
)
from artalized_server.deep_audit import DeepAuditPlanner
from artalized_server.deep_audit_evidence import EVIDENCE_TEXT_LIMIT
from artalized_server.deep_audit_service import DeepAuditApprovalError, DeepAuditService
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.run_audit import AuditorUnavailableError
from tests.legacy_audit_rows import insert_audit_verdict
from tests.run_audit_world import REPO_PACKS, World, answer, fenced, pass_verdict

PREFIX = "reference:pipelines/subject.yaml/"
ALPHA, BETA = PREFIX + "alpha", PREFIX + "beta"
SERVER_PACKAGE = Path(__file__).resolve().parents[1] / "artalized_server"


@pytest.fixture(autouse=True)
def pinned_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(REPO_PACKS))
    monkeypatch.setattr(
        pipeline_audit,
        "load_history_settings_or_defaults",
        lambda: type("Settings", (), {"analytics_min_sample": 2})(),
    )


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


class Auditor:
    """Stands in for the auditor pipeline: records what it was handed and writes its node runs."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.calls: list[dict] = []
        self.covered = 99
        self.skip_reason = SPEND_CAP_SKIP_REASON
        self.run_status: str | None = "completed"  # None leaves the auditor run running
        self.verdict_factory = pass_verdict
        self.tokens = 1000
        self.after_run = lambda: None

    async def __call__(
        self, record: dict, items: list[dict], cap_tokens: int, profile: str | None
    ) -> str:
        self.calls.append({"record": record, "items": items, "cap": cap_tokens, "profile": profile})
        world = self.world
        branch = world.monitor.get_or_create_branch("auditor-pipeline", "main")
        run_id = world.monitor.create_run("auditor-pipeline", branch["id"], "api", "snap-2")["id"]
        world.monitor.transition_run(run_id, "running")
        for index, item in enumerate(items):
            node_id = f"fan.branches.{index}.nodes.audit"
            record_row = world.identity.create_node_run(
                run_id, node_id, short_id="audit_item", node_type="agent"
            )
            if index >= self.covered:
                world.execute(
                    "UPDATE node_runs SET status = 'skipped', item_key = ?, failure_reason = ? "
                    "WHERE id = ?",
                    (f"audit_fan_out/{index}", self.skip_reason, record_row["id"]),
                )
                continue
            world.state.set_variable(
                run_id, f"nodes.{node_id}.input", "item", json.dumps(item), "string"
            )
            world.identity.transition_node_run(
                record_row["id"], "completed", output=self.verdict_factory(item)
            )
            world.ledger(run_id, record_row["id"], node_id, "agent_node", self.tokens)
        self.after_run()
        if self.run_status is not None:
            world.monitor.transition_run(run_id, self.run_status)
        return run_id


@pytest.fixture
def auditor(world: World) -> Auditor:
    return Auditor(world)


def _service(world: World, auditor: Auditor, runner=None) -> DeepAuditService:
    return DeepAuditService(
        world.monitor,
        world.registry,
        runner=runner,
        db_path=world.db_path,
        launcher=auditor,
        poll_seconds=0.01,
    )


def _history(world: World, runs: int = 3, nodes: tuple[str, ...] = ("alpha", "beta")) -> None:
    for number in range(runs):
        run_id = world.make_run()
        for node in nodes:
            world.agent_node(
                run_id, node, f"hash-{node}", output=f"answer {number}", variable_scope=None
            )


def _plan(world: World, **arguments) -> dict:
    planner = DeepAuditPlanner(world.monitor, world.db_path)
    return planner.plan(
        world.project.id,
        world.audited.id,
        world.workspace,
        **({"nodes": [ALPHA, BETA]} | arguments),
    )


def _rows(world: World, sql: str, parameters: tuple = ()) -> list:
    return world.rows(sql, parameters)


def _auditor_runs(world: World) -> int:
    return len(_rows(world, "SELECT id FROM runs WHERE pipeline_id = 'auditor-pipeline'"))


# -- AC-002: nothing is spent without an approval -------------------------------------------


async def test_a_plan_alone_starts_no_auditor_run(world: World, auditor: Auditor) -> None:
    _history(world)
    service = _service(world, auditor)
    record = _plan(world)
    await service.resume()
    await service.wait_idle()

    assert auditor.calls == []
    assert _auditor_runs(world) == 0
    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "proposed"


async def test_dropped_node_and_lowered_cap_are_honored(world: World, auditor: Auditor) -> None:
    _history(world)
    record = _plan(world)
    service = _service(world, auditor)
    lowered = record["cap_tokens"] - 1

    outcome = await service.approve(record["id"], drop=[BETA], cap_tokens=lowered)
    await service.wait_idle()

    assert outcome.status == "running"
    (call,) = auditor.calls
    assert [item["node_identity"] for item in call["items"]] == [ALPHA]
    assert call["cap"] == lowered
    stored = world.monitor.get_deep_audit_plan(record["id"])
    assert stored["approved_cap_tokens"] == lowered
    assert stored["dropped_nodes"] == [BETA]
    assert any(entry["node_identity"] == BETA for entry in stored["not_covered"])


async def test_cap_defaults_to_the_estimate_of_the_remaining_nodes(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    service = _service(world, auditor)

    await service.approve(record["id"], drop=[BETA])
    await service.wait_idle()

    (remaining,) = [n for n in record["plan"]["nodes"] if n["node_identity"] == ALPHA]
    assert auditor.calls[0]["cap"] == remaining["estimate_tokens"]


@pytest.mark.parametrize(
    ("arguments", "field"),
    [
        ({"cap_tokens": 10**9}, "cap_tokens"),
        ({"drop": ["nope"]}, "drop"),
        ({"drop": [ALPHA, BETA]}, "drop"),
    ],
)
async def test_invalid_approval_is_refused_and_dispatches_nothing(
    world: World, auditor: Auditor, arguments: dict, field: str
) -> None:
    _history(world)
    record = _plan(world)

    with pytest.raises(DeepAuditApprovalError) as refusal:
        await _service(world, auditor).approve(record["id"], **arguments)

    assert refusal.value.field == field
    assert auditor.calls == []
    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "proposed"


async def test_unknown_approved_and_superseded_plans_are_refused(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    service = _service(world, auditor)
    with pytest.raises(DeepAuditApprovalError):
        await service.approve("no-such-plan")

    record = _plan(world)
    await service.approve(record["id"])
    await service.wait_idle()
    with pytest.raises(DeepAuditApprovalError) as again:
        await service.approve(record["id"])
    assert again.value.field == "deep_audit_id"
    assert len(auditor.calls) == 1

    stale = _plan(world)
    world.monitor.update_deep_audit_plan(stale["id"], status="superseded")
    with pytest.raises(DeepAuditApprovalError):
        await service.approve(stale["id"])
    assert len(auditor.calls) == 1


async def test_changed_history_supersedes_the_plan_and_returns_a_rebuilt_one(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    _history(world, runs=1)

    outcome = await _service(world, auditor).approve(record["id"])

    assert outcome.status == "superseded"
    assert outcome.plan["id"] != record["id"]
    assert outcome.plan["status"] == "proposed"
    old = world.monitor.get_deep_audit_plan(record["id"])
    assert old["status"] == "superseded"
    assert old["superseded_by"] == outcome.plan["id"]
    assert auditor.calls == []
    assert _auditor_runs(world) == 0


def test_dispatch_has_exactly_one_caller_and_nothing_else_reaches_it() -> None:
    mentions = [
        (path.name, text.count("_dispatch_approved("))
        for path in SERVER_PACKAGE.glob("*.py")
        if (text := path.read_text()).count("_dispatch_approved(")
    ]
    # one definition and one call site, both in the service
    assert mentions == [("deep_audit_service.py", 2)]
    service_source = (SERVER_PACKAGE / "deep_audit_service.py").read_text()
    approve_body = service_source.split("async def approve(")[1].split("async def resume(")[0]
    assert "await self._dispatch_approved(" in approve_body


# -- AC-003: cap, coverage and cost on the audit --------------------------------------------


@pytest.mark.parametrize("reason", [SPEND_CAP_SKIP_REASON, "refused for another reason"])
async def test_uncovered_nodes_are_reported_with_the_reason_the_engine_recorded(
    world: World, auditor: Auditor, reason: str
) -> None:
    auditor.skip_reason = reason
    _history(world)
    record = _plan(world)
    auditor.covered = 1
    service = _service(world, auditor)

    await service.approve(record["id"])
    await service.wait_idle()

    stored = world.monitor.get_deep_audit_plan(record["id"])
    assert stored["status"] == "completed"
    assert stored["not_covered"] == [
        {"node_identity": BETA, "reason": reason},
    ]


async def test_measured_cost_is_on_the_deep_audit_only(world: World, auditor: Auditor) -> None:
    _history(world)
    audited_before = _rows(world, "SELECT id, usage_input_tokens FROM node_runs ORDER BY id")
    record = _plan(world)

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    costs = world.monitor.list_deep_audit_costs(record["id"])
    assert sorted(cost["node_identity"] for cost in costs) == [ALPHA, BETA]
    assert all(cost["input_tokens"] == auditor.tokens for cost in costs)
    assert all(cost["model_tier"] == "sonnet" for cost in costs)
    assert _rows(world, "SELECT * FROM node_run_audit_costs") == []
    audited_after = _rows(
        world,
        "SELECT id, usage_input_tokens FROM node_runs WHERE run_id NOT IN "
        "(SELECT id FROM runs WHERE pipeline_id = 'auditor-pipeline') ORDER BY id",
    )
    assert [tuple(row) for row in audited_after] == [tuple(row) for row in audited_before]


async def test_a_session_that_reports_no_usage_is_unmeasured_not_zero(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world, nodes=[ALPHA])
    auditor.tokens = None

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    stored = await service.get(record["id"])
    assert stored["status"] == "completed"
    assert stored["measured_tokens"] is None


async def test_failed_auditor_run_fails_the_plan_and_keeps_the_spend(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    auditor.run_status = "failed"
    auditor.covered = 1

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    stored = world.monitor.get_deep_audit_plan(record["id"])
    assert stored["status"] == "failed"
    assert "failed" in stored["status_reason"]
    assert len(world.monitor.list_deep_audit_costs(record["id"])) == 1
    assert stored["not_covered"][0]["node_identity"] == BETA


async def test_a_cancelled_auditor_run_keeps_the_spend_of_its_unfinished_session(
    world: World, auditor: Auditor
) -> None:
    """A cancel ends the run row first; the engine then stops and writes the partial usage."""
    _history(world)
    record = _plan(world)
    auditor.run_status = "cancelled"
    in_flight = "short_id = 'audit_item' AND node_id = 'fan.branches.1.nodes.audit'"

    def leave_the_second_session_running() -> None:
        world.execute("DELETE FROM node_run_usage WHERE node_id = 'fan.branches.1.nodes.audit'")
        world.execute(f"UPDATE node_runs SET status = 'running', output = NULL WHERE {in_flight}")

    auditor.after_run = leave_the_second_session_running

    class StoppingEngine:
        polls = 0

        def is_driving(self, run_id: str) -> bool:
            self.polls += 1
            if self.polls == 3:
                (session,) = _rows(world, f"SELECT id, node_id FROM node_runs WHERE {in_flight}")
                world.ledger(run_id, session["id"], session["node_id"], "agent_node", 1000)
                world.execute(f"UPDATE node_runs SET status = 'cancelled' WHERE {in_flight}")
            return self.polls < 3

    await (service := _service(world, auditor, StoppingEngine())).approve(record["id"])
    await service.wait_idle()

    stored = await service.get(record["id"])
    assert stored["status"] == "failed"
    assert stored["measured_tokens"] == 2 * 2 * auditor.tokens
    reasons = {v["reason"] for v in stored["verdicts"] if v["verdict"] == "unauditable"}
    assert len(reasons) == 1
    assert "cancelled" in reasons.pop()


async def test_a_node_whose_verdicts_cannot_be_stored_keeps_its_cost_and_stops_no_other(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    (alpha,) = [n for n in record["plan"]["nodes"] if n["node_identity"] == ALPHA]
    first_execution = alpha["executions"][0]["node_run_id"]
    world.execute(
        "CREATE TRIGGER refuse_one BEFORE INSERT ON node_run_audit_verdicts "
        f"WHEN NEW.scope = 'fit' AND NEW.node_run_id = '{first_execution}' "
        "BEGIN SELECT RAISE(ABORT, 'refused by the test'); END"
    )

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    stored = await service.get(record["id"])
    assert stored["status"] == "completed"
    assert [verdict["node_identity"] for verdict in stored["verdicts"]] == [BETA] * len(SCOPES)
    assert sorted(cost["node_identity"] for cost in stored["costs"]) == [ALPHA, BETA]
    (uncovered,) = stored["not_covered"]
    assert uncovered["node_identity"] == ALPHA
    assert "refused by the test" in uncovered["reason"]


async def test_the_reason_verdicts_could_not_be_stored_survives_a_restart(
    world: World, auditor: Auditor
) -> None:
    """The server stops after the session was recorded and before the plan was closed."""
    _history(world)
    record = _plan(world, nodes=[ALPHA])
    world.execute(
        "CREATE TRIGGER refuse_all BEFORE INSERT ON node_run_audit_verdicts "
        "BEGIN SELECT RAISE(ABORT, 'refused by the test'); END"
    )
    stopped = _service(world, auditor)
    stopped._finish = lambda *_arguments: None  # type: ignore[method-assign]
    await stopped.approve(record["id"])
    await stopped.wait_idle()
    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "running"

    restarted = _service(world, auditor)
    await restarted.resume()
    await restarted.wait_idle()

    stored = world.monitor.get_deep_audit_plan(record["id"])
    assert stored["status"] == "completed"
    (uncovered,) = stored["not_covered"]
    assert uncovered["node_identity"] == ALPHA
    assert "refused by the test" in uncovered["reason"]


async def test_unreachable_auditor_fails_the_plan(world: World) -> None:
    _history(world)
    record = _plan(world)
    service = DeepAuditService(
        world.monitor, world.registry, runner=None, db_path=world.db_path, poll_seconds=0.01
    )
    world.execute("DELETE FROM pipelines WHERE id = ?", (world.auditor.id,))

    with pytest.raises(AuditorUnavailableError):
        await service.approve(record["id"])

    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "failed"


async def test_running_plan_is_finished_after_a_restart(world: World, auditor: Auditor) -> None:
    _history(world)
    record = _plan(world)
    first = _service(world, auditor)
    first._complete = _never_completes  # type: ignore[method-assign]
    await first.approve(record["id"])
    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "running"

    restarted = _service(world, auditor)
    await restarted.resume()
    await restarted.wait_idle()

    assert world.monitor.get_deep_audit_plan(record["id"])["status"] == "completed"
    assert len(world.monitor.list_deep_audit_costs(record["id"])) == 2


async def test_a_session_without_a_readable_result_is_not_reported_as_capped(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world, nodes=[ALPHA])
    service = _service(world, auditor)
    recorded_input = "UPDATE run_variables SET value = 'garbage' WHERE key = 'item'"
    auditor.after_run = lambda: world.execute(recorded_input)

    await service.approve(record["id"])
    await service.wait_idle()

    (entry,) = world.monitor.get_deep_audit_plan(record["id"])["not_covered"]
    assert entry["node_identity"] == ALPHA
    assert "no readable result" in entry["reason"]


async def test_a_plan_that_cannot_be_resumed_fails_alone(world: World, auditor: Auditor) -> None:
    _history(world)
    records = [_plan(world, nodes=[node]) for node in (ALPHA, BETA)]
    first = _service(world, auditor)
    first._complete = _never_completes  # type: ignore[method-assign]
    for record in records:
        await first.approve(record["id"])
    world.execute(
        "UPDATE deep_audit_plans SET pipeline_id = 'gone' WHERE id = ?", (records[0]["id"],)
    )

    restarted = _service(world, auditor)
    await restarted.resume()
    await restarted.wait_idle()

    unregistered, other = (world.monitor.get_deep_audit_plan(r["id"]) for r in records)
    assert unregistered["status"] == "failed"
    assert "no longer registered" in unregistered["status_reason"]
    assert other["status"] == "completed"


async def test_an_error_while_dispatching_fails_the_plan(world: World) -> None:
    _history(world)
    record = _plan(world)

    async def full_disk(*_arguments) -> str:
        raise OSError("no space left on device")

    with pytest.raises(AuditorUnavailableError):
        await _service(world, full_disk).approve(record["id"])

    stored = world.monitor.get_deep_audit_plan(record["id"])
    assert (stored["status"], stored["status_reason"]) == ("failed", "no space left on device")


async def test_the_auditor_run_is_capped_and_never_retried(world: World) -> None:
    _history(world)
    record = _plan(world)
    started: list[dict] = []

    class Runner:
        async def run(self, pipeline_id: str, *, run_id: str, **options) -> None:
            started.append(options)
            world.monitor.transition_run(run_id, "failed")

        def is_driving(self, run_id: str) -> bool:
            return False

    pipelines = world.workspace / ".artalized" / "packs" / "artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "run-auditor.yaml").write_text(
        (REPO_PACKS / "artalized" / "pipelines" / "run-auditor.yaml").read_text()
    )
    service = DeepAuditService(
        world.monitor, world.registry, runner=Runner(), db_path=world.db_path, poll_seconds=0.01
    )

    await service.approve(record["id"])
    await service.wait_idle()

    (row,) = _rows(
        world,
        "SELECT max_retries, spend_cap_tokens FROM runs WHERE pipeline_id = ?",
        (world.auditor.id,),
    )
    assert tuple(row) == (0, record["cap_tokens"])
    assert [options["max_retries"] for options in started] == [0]


async def test_the_auditor_follows_the_profile_stamped_on_old_node_runs(
    world: World, auditor: Auditor
) -> None:
    """A run row created before REQ-BUG-030 stores no profile; its node runs do."""
    run_id = world.make_run()
    world.agent_node(run_id, "alpha", "hash-alpha", binding_profile="mock")
    world.execute("UPDATE runs SET binding_profile = NULL")
    record = _plan(world, nodes=[ALPHA])

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    assert [call["profile"] for call in auditor.calls] == ["mock"]


async def _never_completes(*_arguments) -> None:
    return None


# -- AC-004: verdicts, reuse and reads ------------------------------------------------------


async def test_verdicts_are_stored_per_definition_hash_with_their_executions(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    (alpha,) = [n for n in record["plan"]["nodes"] if n["node_identity"] == ALPHA]
    executions = [entry["node_run_id"] for entry in alpha["executions"]]
    with world.monitor.open_read_connection() as conn:
        by_hash = list_deep_verdicts_for_definition_hash(conn, "hash-alpha", None)
        by_audit = list_deep_verdicts_for_deep_audit(conn, record["id"])
        for_execution = list_deep_verdicts_for_node_run(conn, executions[-1])
        per_run = list_verdicts_for_node_run(conn, executions[0])
    assert [verdict["scope"] for verdict in by_hash] == list(SCOPES)
    assert {verdict["deep_audit_id"] for verdict in by_hash} == {record["id"]}
    assert all(verdict["execution_node_run_ids"] == executions for verdict in by_hash)
    assert len(by_audit) == 2 * len(SCOPES)
    assert [verdict["scope"] for verdict in for_execution] == list(SCOPES)
    assert per_run == []
    cache = _rows(
        world,
        "SELECT scope FROM node_audit_cache WHERE definition_hash = 'hash-alpha' "
        "AND inputs_digest = ''",
    )
    assert sorted(row["scope"] for row in cache) == sorted(SCOPES)


async def test_judged_node_is_not_planned_again_until_asked_or_redefined(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    again = _plan(world)
    assert again["plan"]["nodes"] == []
    assert sorted(entry["node_identity"] for entry in again["plan"]["already_judged"]) == [
        ALPHA,
        BETA,
    ]
    rejudged = _plan(world, rejudge=[ALPHA])
    assert [node["node_identity"] for node in rejudged["plan"]["nodes"]] == [ALPHA]
    world.execute("UPDATE node_runs SET definition_hash = 'hash-new' WHERE node_id = 'alpha'")
    redefined = _plan(world)
    assert [node["node_identity"] for node in redefined["plan"]["nodes"]] == [ALPHA]


async def _judge_alpha(world: World, auditor: Auditor, **arguments) -> dict:
    """Plan `alpha`, approve the plan and return the ended record."""
    record = _plan(world, nodes=[ALPHA], **arguments)
    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()
    return world.monitor.get_deep_audit_plan(record["id"])


async def test_an_approved_rejudge_of_unchanged_executions_stores_new_standing_verdicts(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    first = await _judge_alpha(world, auditor)
    auditor.verdict_factory = lambda item: answer(item, verdict="pass", reason="Judged again.")

    second = await _judge_alpha(world, auditor, rejudge=[ALPHA])

    assert (second["status"], second["status_reason"]) == ("completed", None)
    with world.monitor.open_read_connection() as conn:
        earlier = list_deep_verdicts_for_deep_audit(conn, first["id"])
        standing = list_deep_verdicts_for_definition_hash(conn, "hash-alpha", None)
    assert len(earlier) == len(SCOPES)
    assert [verdict["scope"] for verdict in standing] == list(SCOPES)
    assert {verdict["deep_audit_id"] for verdict in standing} == {second["id"]}
    assert {verdict["reason"] for verdict in standing} == {"Judged again."}


async def test_a_node_left_unauditable_is_judged_by_the_next_deep_audit(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    auditor.verdict_factory = lambda item: fenced({"item_id": item["item_id"], "verdicts": "no"})
    await _judge_alpha(world, auditor)
    auditor.verdict_factory = pass_verdict

    second = await _judge_alpha(world, auditor)

    assert (second["status"], second["status_reason"]) == ("completed", None)
    assert len(_plan(world, nodes=[ALPHA])["plan"]["already_judged"]) == 1


@pytest.mark.parametrize("ending", ["completed", "failed"])
async def test_a_node_a_running_deep_audit_judges_is_not_paid_for_twice(
    world: World, auditor: Auditor, ending: str
) -> None:
    _history(world)
    first, second = _plan(world), _plan(world)
    auditor.run_status = None
    auditor.covered = 1 if ending == "completed" else 0
    service = _service(world, auditor)
    running = await service.approve(first["id"], drop=[BETA])

    outcome = await service.approve(second["id"])

    assert outcome.status == "superseded"
    assert len(auditor.calls) == 1
    (in_progress,) = outcome.plan["plan"]["already_judged"]
    assert in_progress["node_identity"] == ALPHA
    assert in_progress["verdict_ids"] == []
    assert in_progress["in_progress_deep_audit_ids"] == [first["id"]]
    # the first approval dropped BETA, so no session judges it
    assert [node["node_identity"] for node in outcome.plan["plan"]["nodes"]] == [BETA]
    (asked,) = _plan(world, nodes=[ALPHA], rejudge=[ALPHA])["plan"]["nodes"]
    assert asked["node_identity"] == ALPHA

    world.monitor.transition_run(running.plan["audit_run_id"], ending)
    await service.wait_idle()

    after = _plan(world, nodes=[ALPHA])["plan"]
    if ending == "completed":
        (judged,) = after["already_judged"]
        assert len(judged["verdict_ids"]) == len(SCOPES)
        assert judged["in_progress_deep_audit_ids"] == []
    else:
        assert [node["node_identity"] for node in after["nodes"]] == [ALPHA]


async def test_a_scope_no_running_deep_audit_judges_is_still_planned(
    world: World, auditor: Auditor
) -> None:
    """Efficiency lacked history when the running audit was approved, and has it now."""
    _history(world, runs=1)
    auditor.run_status = None
    service = _service(world, auditor)
    running = await service.approve(_plan(world, nodes=[ALPHA])["id"])
    _history(world, runs=1)

    (node,) = _plan(world, nodes=[ALPHA])["plan"]["nodes"]

    assert node["scopes"] == ["efficiency"]
    world.monitor.transition_run(running.plan["audit_run_id"], "completed")
    await service.wait_idle()


def _verdicts_of(world: World, deep_audit_id: str) -> dict[str, dict]:
    with world.monitor.open_read_connection() as conn:
        verdicts = list_deep_verdicts_for_deep_audit(conn, deep_audit_id)
    return {verdict["scope"]: verdict for verdict in verdicts}


async def test_efficiency_waits_for_the_minimum_history_without_replanning_the_node(
    world: World, auditor: Auditor
) -> None:
    """The minimum is 2 executions here; the node has 1, then 2."""
    others = [scope for scope in SCOPES if scope != "efficiency"]
    _history(world, runs=1)

    first = await _judge_alpha(world, auditor)

    (planned,) = first["plan"]["nodes"]
    (withheld,) = planned["withheld_scopes"]
    assert planned["scopes"] == others
    assert withheld["scope"] == "efficiency"
    assert withheld["reason"].startswith("insufficient history: 1 of the 2 executions")
    (item,) = auditor.calls[0]["items"]
    assert [entry["scope"] for entry in item["scopes"]] == others
    assert item["baseline"] is None
    verdicts = _verdicts_of(world, first["id"])
    assert set(verdicts) == set(SCOPES)
    efficiency = verdicts["efficiency"]
    assert (efficiency["verdict"], efficiency["reason"]) == ("unauditable", withheld["reason"])

    again = _plan(world, nodes=[ALPHA])
    assert (again["plan"]["nodes"], again["cap_tokens"]) == ([], 0)
    (judged,) = again["plan"]["already_judged"]
    assert judged["withheld_scopes"] == [withheld]

    _history(world, runs=1)
    second = await _judge_alpha(world, auditor)

    (item,) = auditor.calls[1]["items"]
    assert [entry["scope"] for entry in item["scopes"]] == ["efficiency"]
    assert item["baseline"]["execution_count"] == 2
    assert {s: v["verdict"] for s, v in _verdicts_of(world, second["id"]).items()} == {
        "efficiency": "pass"
    }
    with world.monitor.open_read_connection() as conn:
        standing = list_deep_verdicts_for_definition_hash(conn, "hash-alpha", None)
    assert {verdict["scope"]: verdict["deep_audit_id"] for verdict in standing} == {
        **dict.fromkeys(others, first["id"]),
        "efficiency": second["id"],
    }
    (judged,) = _plan(world, nodes=[ALPHA])["plan"]["already_judged"]
    assert judged["withheld_scopes"] == []


async def test_a_rejudge_below_the_minimum_history_leaves_efficiency_out(
    world: World, auditor: Auditor
) -> None:
    _history(world, runs=1)
    await _judge_alpha(world, auditor)

    (node,) = _plan(world, nodes=[ALPHA], rejudge=[ALPHA])["plan"]["nodes"]

    assert node["scopes"] == [scope for scope in SCOPES if scope != "efficiency"]
    assert [entry["scope"] for entry in node["withheld_scopes"]] == ["efficiency"]


async def test_a_historic_per_run_verdict_neither_blocks_nor_mixes_with_a_deep_one(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    execution = _plan(world, nodes=[ALPHA])["plan"]["nodes"][0]["executions"][0]
    insert_audit_verdict(
        world.monitor,
        execution["run_id"],
        execution["node_run_id"],
        "intent",
        1,
        "pass",
        reason="Historic.",
    )

    ended = await _judge_alpha(world, auditor)

    assert (ended["status"], ended["status_reason"]) == ("completed", None)
    with world.monitor.open_read_connection() as conn:
        assert len(list_deep_verdicts_for_deep_audit(conn, ended["id"])) == len(SCOPES)
        historic = list_verdicts_for_run(conn, execution["run_id"])
    assert [verdict["reason"] for verdict in historic] == ["Historic."]


async def test_item_carries_the_five_scopes_the_sources_and_every_execution(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world)
    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    item = auditor.calls[0]["items"][0]
    assert [entry["scope"] for entry in item["scopes"]] == list(SCOPES)
    assert item["deep_audit_id"] == record["id"]
    assert item["estimate_tokens"] > 0
    assert len(item["executions"]) >= 1
    assert all("evidence" in execution for execution in item["executions"])


async def test_the_auditor_reads_the_evidence_the_plan_measured(
    world: World, auditor: Auditor
) -> None:
    """A large transcript lives in the blob store: the auditor gets its text, clipped and marked."""
    run_id = world.make_run()
    node_run_id = world.agent_node(run_id, "alpha", "hash-alpha")
    world.ledger(run_id, node_run_id, "alpha", "agent_node", 10)
    (usage,) = _rows(world, "SELECT id FROM node_run_usage WHERE node_run_id = ?", (node_run_id,))
    transcript = "a long session " * 6000
    world.identity.record_invocation_transcript(usage["id"], ["claude"], transcript, "")
    (stored,) = _rows(world, "SELECT transcript FROM node_run_transcripts")
    assert stored["transcript"].startswith("blob:sha256:")
    record = _plan(world, nodes=[ALPHA])

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    (planned,) = record["plan"]["nodes"][0]["executions"]
    evidence = auditor.calls[0]["items"][0]["executions"][0]["evidence"]
    assert evidence["transcript"].startswith("a long session a long session")
    assert evidence["transcript"].endswith(
        f"...[truncated {len(transcript) - EVIDENCE_TEXT_LIMIT} characters]"
    )
    assert planned["transcript_size"] == len(evidence["transcript"])
    assert planned["evidence_size"] == len(json.dumps(evidence))


async def test_invalid_verdict_is_unauditable_and_leaves_the_node_unjudged(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world, nodes=[ALPHA])
    auditor.verdict_factory = lambda item: fenced({"item_id": item["item_id"], "verdicts": "no"})

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    with world.monitor.open_read_connection() as conn:
        verdicts = list_deep_verdicts_for_deep_audit(conn, record["id"])
    assert {verdict["verdict"] for verdict in verdicts} == {"unauditable"}
    assert all("invalid verdict" in verdict["reason"] for verdict in verdicts)
    assert _plan(world, nodes=[ALPHA])["plan"]["already_judged"] == []


async def test_valid_verdicts_pass_the_per_run_validators_and_are_stored(
    world: World, auditor: Auditor
) -> None:
    _history(world)
    record = _plan(world, nodes=[ALPHA])
    auditor.verdict_factory = lambda item: answer(item, verdict="pass", reason="Fine.")

    await (service := _service(world, auditor)).approve(record["id"])
    await service.wait_idle()

    with world.monitor.open_read_connection() as conn:
        verdicts = list_deep_verdicts_for_deep_audit(conn, record["id"])
    assert {verdict["verdict"] for verdict in verdicts} == {"pass"}
    assert {verdict["reason"] for verdict in verdicts} == {"Fine."}

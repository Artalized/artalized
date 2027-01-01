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

"""REQ-PIPELINE-109: approval, ingest, replay, judging, the cap, integration and the listing."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.audit_model import SPEND_CAP_SKIP_REASON
from artalized_pipeline.history_config import HistorySettings
from artalized_pipeline.patched_assets import patched_copy_directory
from artalized_server.audit_patch_service import AuditPatchApprovalError, AuditPatchService
from artalized_server.capped_pack_run import PackRunUnavailableError
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.repair_integration import RepairFinding, RepairIntegrationService
from artalized_server.run_start_gate import RunStartGate, UpgradeInProgressError
from tests import audit_patch_stand_ins as replay_stand_ins
from tests.audit_patch_stand_ins import (
    Author,
    Judge,
    Replays,
    report_usage,
    started_run,
    usable,
)
from tests.audit_patch_world import CHECK, PUBLISH, REPORT, SCOPE_CATALOG, AuditPatchWorld
from tests.run_audit_world import REPO_PACKS

SERVER_PACKAGE = Path(__file__).resolve().parents[1] / "artalized_server"
FIXED = "#!/bin/sh\necho right\n"
FAILS_THEN_PASSES = {"installed": {"passed": False}, "patched": {"passed": True}}


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AuditPatchWorld:
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(REPO_PACKS))
    monkeypatch.setattr(
        "artalized_server.audit_patch.load_scope_catalog", lambda _workspace: SCOPE_CATALOG
    )
    return AuditPatchWorld(tmp_path)


@pytest.fixture
def author(world: AuditPatchWorld) -> Author:
    return Author(world)


@pytest.fixture
def replays(world: AuditPatchWorld) -> Replays:
    return Replays(world)


@pytest.fixture
def judge(world: AuditPatchWorld) -> Judge:
    return Judge(world)


def _service(
    world: AuditPatchWorld, author=None, runner=None, judge=None, offer=lambda _finding: None
) -> AuditPatchService:
    return AuditPatchService(
        world.store,
        world.registry,
        runner or Replays(world),
        world.db_path,
        author_launcher=author,
        judge_launcher=judge or Judge(world),
        offer_finding=offer,
        start_gate=RunStartGate(),
        poll_seconds=0.01,
    )


def _digest(world: AuditPatchWorld) -> dict[str, object]:
    """The installed files and the audited run's rows; a patched copy lies outside both."""
    runs = world.workspace / ".artalized" / "runs"
    files = {
        str(path.relative_to(world.workspace)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(world.workspace.rglob("*"))
        if path.is_file() and not path.is_relative_to(runs)
    }
    rows = [
        tuple(row)
        for table, column in (("runs", "id"), ("node_runs", "run_id"))
        for row in world.rows(f"SELECT * FROM {table} WHERE {column} = ?", (world.run_id,))
    ]
    return {"files": files, "rows": rows}


def _stored(world: AuditPatchWorld, plan_id: str) -> dict:
    """The plan and its patches as they are stored, with what clients do not see."""
    plan = world.store.get_audit_patch_plan(plan_id)
    return {**plan, "patches": world.store.list_audit_patches(plan_id=plan_id)}


async def _approved(
    world: AuditPatchWorld,
    author: Author,
    verdict_ids: list[str],
    runner=None,
    judge=None,
    **arguments,
) -> dict:
    """Plan and approve the verdicts, wait until each patch is settled, return the stored plan."""
    service = _service(world, author, runner, judge)
    record = await service.plan(world.project_id, world.deep_audit_id, verdict_ids)
    await service.approve(record["id"], **arguments)
    await service.wait_idle()
    return _stored(world, record["id"])


def _by_verdict(stored: dict) -> dict[str, dict]:
    return {patch["verdict_id"]: patch for patch in stored["patches"]}


# -- Approval -----------------------------------------------------------------------------------


async def test_only_an_approval_starts_one_author_run_under_the_approved_cap(
    world: AuditPatchWorld, author: Author
) -> None:
    runs = [world.execution(CHECK) for _ in range(2)]
    kept = world.finding(runs, "correctness")
    dropped = world.finding(runs, "robustness")
    service = _service(world, author)
    record = await service.plan(world.project_id, world.deep_audit_id, [kept, dropped])
    await service.wait_idle()
    assert author.calls == []
    lowered = record["cap_tokens"] - 1

    await service.approve(record["id"], drop=[dropped], cap_tokens=lowered)
    await service.wait_idle()

    (call,) = author.calls
    assert call["cap"] == lowered
    assert call["profile"] == "default"
    stored = _stored(world, record["id"])
    assert stored["approved_cap_tokens"] == lowered
    assert stored["dropped"] == [dropped]
    assert stored["author_run_id"] == author.run_id
    (patch,) = stored["patches"]
    assert (patch["verdict_id"], patch["author_run_id"]) == (kept, author.run_id)
    assert [item["patch_id"] for item in call["items"]] == [patch["id"]]


async def test_an_approval_hands_the_author_the_files_and_the_recorded_executions(
    world: AuditPatchWorld, author: Author
) -> None:
    run_id = world.execution(CHECK)
    world.record_inputs("check", {"amount": "12", "api_token": "hush"})
    script = world.finding([run_id], "correctness")
    prompt = world.finding([world.execution(REPORT)], "intent")
    external = world.finding([world.execution(PUBLISH)], "robustness")

    stored = await _approved(world, author, [script, prompt, external])

    items = {item["scope"]: item for item in author.calls[0]["items"]}
    item = items["correctness"]
    assert (item["node_identity"], item["node_type"]) == (CHECK, "script")
    assert (item["side_effects"], items["robustness"]["side_effects"]) == ("none", "external")
    assert item["definition"]["id"] == "check"
    assert item["finding"]["reason"] == "it is wrong"
    assert item["allowed_files"] == ["check.sh"]
    (file,) = item["files"]
    assert (file["name"], file["kind"]) == ("check.sh", "script")
    assert file["content"] == "#!/bin/sh\necho wrong\n"
    assert items["intent"]["files"][0]["kind"] == "brief"
    (execution,) = item["executions"]
    assert (execution["node_run_id"], execution["output"]) == (run_id, "out")
    # A secret never reaches the author's session or the rendered regression test.
    assert execution["resolved_inputs"] == {"amount": "12", "api_token": "***"}
    assert execution["stdin"] == "12"
    planned = {entry["scope"]: entry for entry in stored["plan"]["findings"]}
    assert item["estimate_tokens"] == planned["correctness"]["estimate"]["authoring_tokens"]


async def test_an_approval_spends_nothing_on_a_definition_that_changed_since_the_plan(
    world: AuditPatchWorld, author: Author
) -> None:
    script = world.finding([world.execution(CHECK)], "correctness")
    prompt = world.finding([world.execution(REPORT)], "intent")
    service = _service(world, author)
    record = await service.plan(world.project_id, world.deep_audit_id, [script, prompt])
    alone = await service.plan(world.project_id, world.deep_audit_id, [prompt])
    world.write("prompts/report.md", "Summarise it better.\n")

    with pytest.raises(AuditPatchApprovalError, match="changed since"):
        await service.approve(alone["id"])
    assert author.calls == []
    assert _stored(world, alone["id"])["status"] == "proposed"
    await service.approve(record["id"])
    await service.wait_idle()

    (call,) = author.calls
    assert [item["scope"] for item in call["items"]] == ["correctness"]
    estimates = {entry["verdict_id"]: entry for entry in record["plan"]["findings"]}
    assert call["cap"] == estimates[script]["estimate_tokens"]
    patch = _by_verdict(_stored(world, record["id"]))[prompt]
    assert patch["status"] == "not_patched"
    assert "changed since" in patch["reason"]


async def test_an_invalid_approval_is_refused_naming_the_field(
    world: AuditPatchWorld, author: Author
) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    service = _service(world, author)
    record = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
    twin = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
    for plan_id, arguments, field in (
        ("unknown", {}, "plan_id"),
        (record["id"], {"drop": ["other"]}, "drop"),
        (record["id"], {"drop": "text"}, "drop"),
        (record["id"], {"drop": [verdict_id]}, "drop"),
        (record["id"], {"cap_tokens": -1}, "cap_tokens"),
        (record["id"], {"cap_tokens": True}, "cap_tokens"),
        (record["id"], {"cap_tokens": record["cap_tokens"] + 1}, "cap_tokens"),
    ):
        with pytest.raises(AuditPatchApprovalError) as refusal:
            await service.approve(plan_id, **arguments)
        assert refusal.value.field == field
    with pytest.raises(AuditPatchApprovalError, match="a list of verdict ids"):
        await service.approve(record["id"], drop=[""])
    assert author.calls == []

    author.answers["correctness"] = lambda item: usable(
        item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
    )
    await service.approve(record["id"])
    await service.wait_idle()
    with pytest.raises(AuditPatchApprovalError, match="not proposed"):
        await service.approve(record["id"])
    # The twin plan names the same finding, whose patch is now proven.
    with pytest.raises(AuditPatchApprovalError, match="already has patch"):
        await service.approve(twin["id"])
    assert len(author.calls) == 1


async def test_an_approval_whose_author_run_does_not_start_fails_the_plan(
    world: AuditPatchWorld,
) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")

    async def full_disk(*_arguments) -> str:
        raise OSError("no space left on device")

    # Without a launcher the service looks up the author pipeline, which is not registered.
    for launcher, reason in ((full_disk, "no space left"), (None, "not registered")):
        service = _service(world, launcher)
        record = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
        with pytest.raises(PackRunUnavailableError, match=reason):
            await service.approve(record["id"])
        stored = _stored(world, record["id"])
        assert stored["status"] == "failed"
        assert reason in stored["status_reason"]
        (patch,) = stored["patches"]
        assert patch["status"] == "not_patched"
        assert reason in patch["reason"]


async def test_an_approval_starts_the_registered_author_pipeline_capped_and_without_retries(
    world: AuditPatchWorld,
) -> None:
    pipelines = world.workspace / ".artalized" / "packs" / "artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    name = "audit-patch-author.yaml"
    (pipelines / name).write_text((REPO_PACKS / "artalized" / "pipelines" / name).read_text())
    pipeline = world.registry.register(str(world.workspace), f"artalized:pipelines/{name}")
    started: list[dict] = []

    class Runner:
        async def run(self, pipeline_id: str, *, run_id: str, **options) -> None:
            (row,) = world.rows("SELECT * FROM runs WHERE id = ?", (run_id,))
            inputs = json.loads(row["trigger_metadata"])
            work_list = Path(inputs["patch_items_file"])
            started.append(
                {
                    "pipeline_id": pipeline_id,
                    "cap": row["spend_cap_tokens"],
                    "retries": (row["max_retries"], options["max_retries"]),
                    "file": work_list,
                    "items": json.loads(work_list.read_text()),
                }
            )
            world.store.transition_run(run_id, "failed")

        def is_driving(self, run_id: str) -> bool:
            return not started

    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    service = _service(world, runner=Runner())
    record = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
    await service.approve(record["id"])
    await service.wait_idle()

    (call,) = started
    assert call["pipeline_id"] == pipeline.id
    assert (call["cap"], call["retries"]) == (record["cap_tokens"], (0, 0))
    assert [item["scope"] for item in call["items"]] == ["correctness"]
    assert call["file"].name == f"{record['id']}.items.json"
    assert not call["file"].exists()
    stored = _stored(world, record["id"])
    assert stored["status"] == "failed"
    assert "ended failed" in stored["patches"][0]["reason"]


def test_the_approval_is_the_only_caller_of_the_paid_dispatch() -> None:
    mentions = {
        path.name: count
        for path in SERVER_PACKAGE.glob("audit_patch*.py")
        if (count := path.read_text().count("_dispatch_authoring("))
    }
    assert mentions == {"audit_patch_service.py": 2}
    source = (SERVER_PACKAGE / "audit_patch_service.py").read_text()
    approve_body = source.split("async def approve(")[1].split("\n    async def ")[0]
    assert "await self._dispatch_authoring(" in approve_body


# -- Ingest -------------------------------------------------------------------------------------


async def test_ingest_writes_allowed_files_only_and_leaves_the_audited_node_alone(
    world: AuditPatchWorld, author: Author
) -> None:
    runs = [world.execution(CHECK)]
    verdicts = {
        scope: world.finding(runs, scope)
        for scope in ("correctness", "robustness", "intent", "efficiency")
    }
    author.answers = {
        "correctness": lambda item: usable(
            item, {"check.sh": FIXED}, regression_test="test", results=FAILS_THEN_PASSES
        ),
        "robustness": lambda item: usable(item, {"check.sh": FIXED, "scripts/inner.sh": "x"}),
        "intent": lambda item: {**usable(item, {}), "usable": False, "reason": "no edit: unsure"},
        "efficiency": "spend cap reached",
    }
    before = _digest(world)

    stored = await _approved(world, author, list(verdicts.values()))

    assert _digest(world) == before
    patches = _by_verdict(stored)
    ingested = patches[verdicts["correctness"]]
    assert ingested["status"] == "proven"
    assert ingested["patch"]["assets"] == {"check.sh": FIXED}
    assert ingested["patch"]["regression_test"] == "test"
    assert ingested["patch"]["results"] == FAILS_THEN_PASSES
    copy = patched_copy_directory(world.workspace, author.run_id, "check", ingested["id"])
    assert {path.name: path.read_text() for path in copy.iterdir()} == {"check.sh": FIXED}
    assert copy.joinpath("check.sh").stat().st_mode & 0o100
    refusals = {
        scope: (patches[verdicts[scope]]["status"], patches[verdicts[scope]]["reason"])
        for scope in ("robustness", "intent", "efficiency")
    }
    assert {status for status, _ in refusals.values()} == {"not_patched"}
    assert "scripts/inner.sh" in refusals["robustness"][1]
    assert refusals["intent"][1] == "no edit: unsure"
    assert refusals["efficiency"][1] == "spend cap reached"
    # Besides the one patched copy only the proven patch's finding and its test are written.
    written = {
        path for path in (world.workspace / ".artalized" / "runs").rglob("*.*") if path.is_file()
    }
    assert ingested["finding_path"] is not None
    finding = Path(ingested["finding_path"])
    test = Path(json.loads(finding.read_text())["regression_test"]["absolute_path"])
    assert written == {copy / "check.sh", finding, test}


async def test_ingest_refuses_a_patch_of_a_file_that_changed_while_it_was_written(
    world: AuditPatchWorld, author: Author
) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    author.answers["correctness"] = lambda item: usable(item, {"check.sh": FIXED})
    author.before_end = lambda: world.write("scripts/check.sh", "#!/bin/sh\necho other\n")

    stored = await _approved(world, author, [verdict_id])

    (patch,) = stored["patches"]
    assert patch["status"] == "not_patched"
    assert "changed" in patch["reason"]
    assert stored["status"] == "completed"


async def test_ingest_keeps_the_patches_of_an_author_run_that_failed_halfway(
    world: AuditPatchWorld, author: Author
) -> None:
    runs = [world.execution(CHECK)]
    reached = world.finding(runs, "correctness")
    missed = world.finding(runs, "robustness")
    author.answers["correctness"] = lambda item: usable(item, {"check.sh": FIXED})
    author.run_status = "failed"

    patches = _by_verdict(await _approved(world, author, [reached, missed]))

    assert patches[reached]["patch"]["assets"] == {"check.sh": FIXED}
    assert patches[missed]["status"] == "not_patched"
    assert "ended failed" in patches[missed]["reason"]


# -- Replay, judging and decision ---------------------------------------------------------------


def _summary(patch: dict) -> dict:
    """What a patch's steps cost, by kind."""
    steps: dict[str, list] = {}
    for step in patch["steps"]:
        assert step["state"] == "done"
        steps.setdefault(step["kind"], []).append((step["measured_tokens"], step["charged_tokens"]))
    return steps


async def test_a_tested_script_is_proven_when_the_auditor_passes_its_patched_output(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    runs = [world.execution(CHECK) for _ in range(2)]
    verdict_id = world.finding(runs, "correctness")
    author.answers["correctness"] = lambda item: usable(
        item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
    )
    audit_rows = [
        world.rows(f"SELECT COUNT(*) FROM {table}")[0][0]
        for table in ("node_run_audit_verdicts", "node_audit_cache")
    ]

    stored = await _approved(world, author, [verdict_id], replays, judge)

    (patch,) = stored["patches"]
    assert (patch["status"], patch["reason"]) == ("proven", None)
    assert stored["status"] == "completed"
    assert sorted(replays.sources) == sorted(runs)
    assert patch["decision"]["comparison_ids"] == patch["comparison_ids"]
    assert len(patch["comparison_ids"]) == 2
    (call,) = judge.calls
    assert call["profile"] == "default"
    # The test decides, so only the patched side is judged: one item per execution.
    assert len(call["items"]) == 2
    for item in call["items"]:
        assert [scope["scope"] for scope in item["scopes"]] == ["correctness"]
        assert [source["text"] for source in item["sources"]] == [FIXED]
        assert [execution["evidence"]["outputs"] for execution in item["executions"]] == ["sampled"]
        assert "it is wrong" not in json.dumps(item)
    assert _summary(patch)["judge"] == [(7, 7), (7, 7)]
    assert [
        world.rows(f"SELECT COUNT(*) FROM {table}")[0][0]
        for table in ("node_run_audit_verdicts", "node_audit_cache")
    ] == audit_rows


async def test_a_brief_is_judged_on_both_sides_and_proven_when_only_the_original_is_faulty(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    verdict_id = world.finding([world.execution(REPORT, tokens=100)], "intent")
    author.answers["intent"] = lambda item: usable(item, {"report.md": "Say what it is for.\n"})
    judge.faulty_text = "Summarise the thing."

    stored = await _approved(world, author, [verdict_id], replays, judge)

    (patch,) = stored["patches"]
    assert patch["status"] == "proven", patch["reason"]
    (compared,) = patch["decision"]["executions"]
    assert compared["original"]["verdict"]["verdict"] == "finding"
    assert compared["patched"]["verdict"]["verdict"] == "pass"


async def test_a_refused_replay_leaves_its_patch_unproven_and_the_others_go_on(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    complete, bare = world.execution(CHECK), world.execution(CHECK, snapshot=False)
    refused = world.finding([complete, bare], "correctness")
    proven = world.finding([complete], "intent")
    for scope in ("correctness", "intent"):
        author.answers[scope] = lambda item: usable(
            item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
        )

    patches = _by_verdict(await _approved(world, author, [refused, proven], replays, judge))

    assert patches[refused]["status"] == "unproven"
    assert "no_replay_snapshot" in patches[refused]["reason"]
    assert len(patches[refused]["comparison_ids"]) == 1
    assert patches[refused]["decision"]["comparison_ids"] == patches[refused]["comparison_ids"]
    assert patches[proven]["status"] == "proven"
    # Nothing is judged for a patch that cannot be proven any more.
    assert [call["patch"]["verdict_id"] for call in judge.calls] == [proven]


async def test_a_failing_replay_run_leaves_only_its_own_patch_unproven(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    broken = world.finding([world.execution(CHECK)], "correctness")
    proven = world.finding([world.execution(CHECK)], "intent")
    for scope in ("correctness", "intent"):
        author.answers[scope] = lambda item: usable(
            item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
        )
    complete = replays.run_replay

    async def first_one_dies(pipeline_id: str, run_id: str, command: list[str]) -> None:
        replays.run_replay = complete
        world.store.transition_run(run_id, "failed")

    replays.run_replay = first_one_dies

    patches = _by_verdict(await _approved(world, author, [broken, proven], replays, judge))

    assert patches[broken]["status"] == "unproven"
    assert "ended failed" in patches[broken]["reason"]
    assert patches[proven]["status"] == "proven"


@pytest.mark.parametrize(("profile", "status"), [("default", "unproven"), ("mock", "proven")])
async def test_a_mock_substitute_proves_only_a_source_that_ran_on_the_mock_binding(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    monkeypatch: pytest.MonkeyPatch,
    profile: str,
    status: str,
) -> None:
    config = world.workspace / ".artalized"
    pipeline = yaml.safe_load((config / "pipelines" / "ap.yaml").read_text())
    pipeline["pipeline"]["binding_profile"] = profile
    (config / "pipelines" / "ap.yaml").write_text(yaml.dump(pipeline))
    binding = {"pipeline": "ap", "profile": "mock", "ai_tool": "claude", "resolve": {}}
    (config / "bindings" / "ap.mock.binding.yaml").write_text(yaml.dump({"binding": binding}))
    prepare = world.store.prepare_node_replay

    def on_the_mock_route(*arguments):
        prepared = prepare(*arguments)
        prepared.fidelity["external_responses"] = {"status": "substituted", "detail": "mocked"}
        return prepared

    monkeypatch.setattr(world.store, "prepare_node_replay", on_the_mock_route)
    verdict_id = world.finding([world.execution(CHECK, profile=profile)], "correctness")
    author.answers["correctness"] = lambda item: usable(
        item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
    )

    (patch,) = (await _approved(world, author, [verdict_id], replays, judge))["patches"]

    assert patch["status"] == status, patch["reason"]
    assert ("mock substitute" in (patch["reason"] or "")) == (status == "unproven")
    assert len(patch["decision"]["comparison_ids"]) == 1


async def test_an_unmeasured_efficiency_replay_is_unproven_and_counts_with_its_estimate(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    verdict_id = world.finding([world.execution(REPORT, tokens=100)], "efficiency")
    author.answers["efficiency"] = lambda item: usable(item, {"report.md": "Be brief.\n"})
    replays.tokens = {"a": None, "b": None}

    stored = await _approved(world, author, [verdict_id], replays, judge)

    (patch,) = stored["patches"]
    assert patch["status"] == "unproven"
    assert "not measured" in patch["reason"]
    assert len(patch["comparison_ids"]) == 1
    assert judge.calls == []
    assert _summary(patch)["replay"] == [
        (None, stored["plan"]["findings"][0]["estimate"]["replay_tokens"])
    ]


@pytest.mark.parametrize("step", ["replay", "judge"])
async def test_a_step_refused_by_a_server_upgrade_is_started_once_the_upgrade_ended(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    monkeypatch: pytest.MonkeyPatch,
    step: str,
) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    author.answers["correctness"] = lambda item: usable(
        item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES
    )
    refusals = []

    def refuse_once() -> None:
        if not refusals:
            refusals.append(step)
            raise UpgradeInProgressError("an upgrade is in progress")

    start = world.store.start_node_replay

    def start_replay(prepared):
        refuse_once()
        return start(prepared)

    async def start_judging(*arguments) -> str:
        refuse_once()
        return await judge(*arguments)

    if step == "replay":
        monkeypatch.setattr(world.store, "start_node_replay", start_replay)

    stored = await _approved(
        world, author, [verdict_id], replays, start_judging if step == "judge" else judge
    )

    assert refusals == [step]
    (patch,) = stored["patches"]
    assert (patch["status"], patch["reason"]) == ("proven", None)
    # The refused start left no step behind that counts toward the cap.
    assert [entry["kind"] for entry in patch["steps"]] == ["author", "replay", "judge"]
    assert {entry["state"] for entry in patch["steps"]} == {"done"}
    assert (len(author.calls), len(replays.sources), len(judge.calls)) == (1, 1, 1)


# -- Cap ----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sample_tokens", "replays_covered", "short_by", "replays_started"),
    [
        pytest.param(100, 2, 1, 1, id="as-estimated"),
        pytest.param(130, 2, 0, 1, id="excess"),
        # The judging figure is divided over 4 sessions and rounded down, which loses up to 3 tokens.
        pytest.param(100, "judging", 4, 2, id="before-judging"),
    ],
)
async def test_the_cap_stops_the_step_that_does_not_fit_and_every_later_one(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    sample_tokens: int,
    replays_covered: int | str,
    short_by: int,
    replays_started: int,
) -> None:
    runs = [world.execution(REPORT, tokens=100) for _ in range(2)]
    stopped = world.finding(runs, "intent")
    later = world.finding([world.execution(CHECK)], "correctness")
    skipped = world.finding([world.execution(CHECK)], "robustness")
    author.measured = True
    author.answers = {
        "intent": lambda item: usable(item, {"report.md": "Say what it is for.\n"}),
        "correctness": lambda item: usable(item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES),
        "robustness": SPEND_CAP_SKIP_REASON,
    }
    replays.tokens = {"a": sample_tokens, "b": sample_tokens}
    service = _service(world, author, replays, judge)
    record = await service.plan(world.project_id, world.deep_audit_id, [stopped, later, skipped])
    estimates = {entry["verdict_id"]: entry["estimate"] for entry in record["plan"]["findings"]}
    one_replay = estimates[stopped]["replay_tokens"] // 2
    cap = (
        estimates[stopped]["authoring_tokens"]
        + estimates[later]["authoring_tokens"]
        + 2 * one_replay
        + (estimates[stopped]["judging_tokens"] if replays_covered == "judging" else 0)
        - short_by
    )

    await service.approve(record["id"], cap_tokens=cap)
    await service.wait_idle()

    stored = _stored(world, record["id"])
    assert stored["status"] == "completed"
    patches = _by_verdict(stored)
    assert replays.sources == runs[:replays_started]
    assert judge.calls == []
    assert patches[stopped]["status"] == patches[later]["status"] == "unproven"
    assert "spend cap reached" in patches[stopped]["reason"]
    assert "spend cap reached" in patches[later]["reason"]
    assert (patches[skipped]["status"], patches[skipped]["reason"]) == (
        "not_patched",
        SPEND_CAP_SKIP_REASON,
    )
    # The excess of a replay that had started stays in the measured spend.
    samples = 2 * record["plan"]["findings"][0]["samples_per_side"]
    assert (
        _summary(patches[stopped])["replay"]
        == [(samples * sample_tokens, samples * sample_tokens)] * replays_started
    )
    assert len(patches[stopped]["decision"]["comparison_ids"]) == replays_started
    assert [step["kind"] for step in patches[later]["steps"]] == ["author"]


async def test_the_judging_run_carries_what_is_left_of_the_cap(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    verdict_id = world.finding([world.execution(REPORT, tokens=100)], "intent")
    author.measured = True
    author.answers["intent"] = lambda item: usable(item, {"report.md": "Say what it is for.\n"})

    stored = await _approved(world, author, [verdict_id], replays, judge)

    (patch,) = stored["patches"]
    spent = [charged for kind in ("author", "replay") for _, charged in _summary(patch)[kind]]
    assert judge.calls[0]["cap"] == stored["approved_cap_tokens"] - sum(spent)


async def test_a_finding_whose_authoring_exceeds_the_cap_is_never_handed_to_the_author(
    world: AuditPatchWorld, author: Author
) -> None:
    verdicts = [
        world.finding([world.execution(CHECK)], "robustness"),
        world.finding([world.execution(CHECK) for _ in range(4)], "correctness"),
    ]
    service = _service(world, author)
    record = await service.plan(world.project_id, world.deep_audit_id, verdicts)
    small, large = (entry["estimate"]["authoring_tokens"] for entry in record["plan"]["findings"])
    assert small < large

    await service.approve(record["id"], cap_tokens=small)
    await service.wait_idle()

    assert [item["scope"] for item in author.calls[0]["items"]] == ["robustness"]
    patch = _by_verdict(_stored(world, record["id"]))[verdicts[1]]
    assert patch["status"] == "not_patched"
    assert "spend cap reached" in patch["reason"]
    assert patch["steps"] == []


# -- Restart ------------------------------------------------------------------------------------


async def _server_stops(*_arguments, **_options) -> None:
    raise asyncio.CancelledError


def _stops_now(*_arguments, **_options) -> None:
    raise asyncio.CancelledError


async def _stopped(service: AuditPatchService, world: AuditPatchWorld, verdicts: list[str]) -> str:
    """Approve a plan with a service that stops at the point the test prepared; return the plan."""
    record = await service.plan(world.project_id, world.deep_audit_id, verdicts)
    with contextlib.suppress(asyncio.CancelledError):
        await service.approve(record["id"])
    await service.wait_idle()
    assert _stored(world, record["id"])["status"] in ("approved", "running")
    return record["id"]


async def _restarted(
    world: AuditPatchWorld, plan_id: str, author: Author, replays: Replays, judge: Judge
) -> dict:
    """What a server start does to the plan; every patch of it has to be settled afterwards."""
    world.store.recover_orphaned_runs()
    service = _service(world, author, replays, judge)
    await service.resume()
    await service.wait_idle()
    stored = _stored(world, plan_id)
    assert stored["status"] in ("completed", "failed")
    assert {patch["status"] for patch in stored["patches"]} <= {
        "proven",
        "unproven",
        "not_patched",
    }
    return stored


def _tested_fix(item: dict) -> dict:
    return usable(item, {"check.sh": FIXED}, results=FAILS_THEN_PASSES)


@pytest.mark.parametrize("point", ["before_the_rows", "before_the_launch", "without_a_run_id"])
async def test_restart_settles_an_authoring_without_a_recorded_run_as_not_patched(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge, point: str
) -> None:
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    first = _service(world, _server_stops if point == "without_a_run_id" else author)
    if point == "before_the_rows":
        first._create_patches = _stops_now  # type: ignore[method-assign]
    elif point == "before_the_launch":
        first._build_items = _stops_now  # type: ignore[method-assign]
    plan_id = await _stopped(first, world, [verdict_id])

    stored = await _restarted(world, plan_id, author, replays, judge)

    (patch,) = stored["patches"]
    assert (patch["verdict_id"], patch["status"]) == (verdict_id, "not_patched")
    assert "server stopped" in patch["reason"]
    assert stored["status"] == "failed"
    assert author.calls == replays.sources == judge.calls == []
    # The finding can be planned again.
    assert world.store.get_blocking_audit_patch(verdict_id) is None


@pytest.mark.parametrize("named_on_the_plan", [True, False])
async def test_restart_ingests_what_the_recorded_author_run_finished(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    monkeypatch: pytest.MonkeyPatch,
    named_on_the_plan: bool,
) -> None:
    runs = [world.execution(CHECK)]
    finished = world.finding(runs, "correctness")
    interrupted = world.finding(runs, "robustness")
    author.answers["correctness"] = _tested_fix
    # The run is still going when the server stops.
    author.run_status = "running"
    first = _service(world, author, replays, judge)
    if named_on_the_plan:
        first._complete = _server_stops  # type: ignore[method-assign]
        plan_id = await _stopped(first, world, [finished, interrupted])
    else:
        update = world.store.update_audit_patch_plan

        def stops_before_the_plan_names_the_run(plan_id: str, **fields: object) -> dict | None:
            if fields.get("status") == "running":
                raise asyncio.CancelledError
            return update(plan_id, **fields)

        with monkeypatch.context() as patched:
            patched.setattr(
                world.store, "update_audit_patch_plan", stops_before_the_plan_names_the_run
            )
            plan_id = await _stopped(first, world, [finished, interrupted])

    stored = await _restarted(world, plan_id, author, replays, judge)

    patches = _by_verdict(stored)
    assert len(author.calls) == 1
    assert stored["author_run_id"] == author.run_id
    assert patches[finished]["status"] == "proven", patches[finished]["reason"]
    assert patches[interrupted]["status"] == "not_patched"
    assert "ended failed" in patches[interrupted]["reason"]


@pytest.mark.parametrize("recorded", [True, False])
async def test_restart_leaves_the_patch_of_an_interrupted_replay_unproven(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    monkeypatch: pytest.MonkeyPatch,
    recorded: bool,
) -> None:
    interrupted = world.finding([world.execution(CHECK)], "correctness")
    waiting = world.finding([world.execution(CHECK)], "intent")
    author.answers = {"correctness": _tested_fix, "intent": _tested_fix}
    stopping = Replays(world)
    with monkeypatch.context() as patched:
        if recorded:
            stopping.run_replay = _server_stops  # type: ignore[method-assign]
        else:
            patched.setattr(world.store, "start_node_replay", _stops_now)
        first = _service(world, author, stopping, judge)
        plan_id = await _stopped(first, world, [interrupted, waiting])

    patches = _by_verdict(await _restarted(world, plan_id, author, replays, judge))

    assert patches[interrupted]["status"] == "unproven"
    assert ("server stopped" in patches[interrupted]["reason"]) != recorded
    assert ("ended failed" in patches[interrupted]["reason"]) == recorded
    assert len(patches[interrupted]["comparison_ids"]) == int(recorded)
    # A patch whose steps had not started is still proven.
    assert patches[waiting]["status"] == "proven"
    assert replays.sources == [patches[waiting]["steps"][1]["key"]]
    assert len(author.calls) == 1


async def test_restart_uses_a_finished_replay_and_starts_only_the_missing_one(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    runs = [world.execution(CHECK) for _ in range(2)]
    author.answers["correctness"] = _tested_fix
    stopping = Replays(world)
    finish = stopping.run_replay

    async def finishes_as_the_server_stops(*arguments) -> None:
        await finish(*arguments)
        raise asyncio.CancelledError

    stopping.run_replay = finishes_as_the_server_stops  # type: ignore[method-assign]
    first = _service(world, author, stopping, judge)
    plan_id = await _stopped(first, world, [world.finding(runs, "correctness")])

    (patch,) = (await _restarted(world, plan_id, author, replays, judge))["patches"]

    assert patch["status"] == "proven", patch["reason"]
    assert stopping.sources == runs[:1]
    assert replays.sources == runs[1:]
    assert len(patch["comparison_ids"]) == 2
    assert len(_summary(patch)["replay"]) == 2


@pytest.mark.parametrize("point", ["without_a_run_id", "halfway", "finished"])
async def test_restart_never_starts_a_second_judging_run(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge, point: str
) -> None:
    runs = [world.execution(CHECK) for _ in range(2)]
    author.answers["correctness"] = _tested_fix
    stopping = Judge(world)
    first = _service(
        world, author, replays, _server_stops if point == "without_a_run_id" else stopping
    )
    first._prover._take_verdicts = _stops_now  # type: ignore[method-assign]
    plan_id = await _stopped(first, world, [world.finding(runs, "correctness")])
    (patch,) = world.store.list_audit_patches(plan_id=plan_id)
    assert patch["status"] == "judging"
    if point == "halfway":
        (run_id,) = patch["judge_run_ids"]
        world.execute("UPDATE runs SET status = 'running' WHERE id = ?", (run_id,))
        world.execute(
            "UPDATE node_runs SET status = 'running', output = NULL "
            "WHERE run_id = ? AND item_key = 'items/1'",
            (run_id,),
        )

    (patch,) = (await _restarted(world, plan_id, author, replays, judge))["patches"]

    assert judge.calls == []
    assert len(replays.sources) == 2
    assert patch["status"] == ("proven" if point == "finished" else "unproven")
    if point == "without_a_run_id":
        assert "server stopped" in patch["reason"]
    elif point == "halfway":
        assert "server_restart" in patch["reason"]
    assert len(patch["decision"]["comparison_ids"]) == 2


async def test_restart_does_not_pay_for_judging_a_node_that_changed_meanwhile(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    author.answers["correctness"] = _tested_fix
    first = _service(world, author, replays, judge)
    first._prover._judge_if_needed = _server_stops  # type: ignore[method-assign]
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    plan_id = await _stopped(first, world, [verdict_id])
    world.write("scripts/check.sh", "#!/bin/sh\necho other\n")

    (patch,) = (await _restarted(world, plan_id, author, replays, judge))["patches"]

    assert judge.calls == []
    assert patch["status"] == "unproven"
    assert "changed since" in patch["reason"]


async def test_restart_counts_an_interrupted_session_without_usage_with_its_estimate(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    author.answers["intent"] = lambda item: usable(item, {"report.md": "Say what it is for.\n"})
    stopping = Replays(world)

    async def stops_in_the_second_sample(_pipeline_id: str, run_id: str, _command: list) -> None:
        for tokens in (100, None):
            sample = world.identity.create_node_run(run_id, "report", short_id="report")["id"]
            if tokens is not None:
                report_usage(world, run_id, sample, "report", tokens)
        raise asyncio.CancelledError

    stopping.run_replay = stops_in_the_second_sample  # type: ignore[method-assign]
    verdict_id = world.finding([world.execution(REPORT, tokens=100)], "intent")
    plan_id = await _stopped(_service(world, author, stopping, judge), world, [verdict_id])

    stored = await _restarted(world, plan_id, author, replays, judge)

    (patch,) = stored["patches"]
    estimate = stored["plan"]["findings"][0]["estimate"]["replay_tokens"]
    assert estimate > 100
    assert _summary(patch)["replay"] == [(100, estimate)]


async def test_resume_settles_each_plan_on_its_own_and_leaves_a_proposed_one_alone(
    world: AuditPatchWorld,
    author: Author,
    replays: Replays,
    judge: Judge,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs = [world.execution(CHECK)]
    verdicts = [world.finding(runs, scope) for scope in ("correctness", "robustness")]
    plans = [
        await _stopped(_service(world, _server_stops), world, [verdict_id])
        for verdict_id in verdicts
    ]
    proposed = world.plan([world.finding(runs, "intent")])["id"]
    listed = world.store.list_audit_patches

    def first_plan_is_unreadable(*, plan_id: str | None = None, **filters: str) -> list[dict]:
        if plan_id == plans[0]:
            raise sqlite3.OperationalError("disk I/O error")
        return listed(plan_id=plan_id, **filters)

    service = _service(world, author, replays, judge)
    with monkeypatch.context() as patched:
        patched.setattr(world.store, "list_audit_patches", first_plan_is_unreadable)
        await service.resume()
        await service.wait_idle()

    assert world.store.get_audit_patch_plan(plans[1])["status"] == "failed"
    assert [patch["status"] for patch in listed(plan_id=plans[1])] == ["not_patched"]
    assert world.store.get_audit_patch_plan(proposed)["status"] == "proposed"
    assert author.calls == []


# -- Finding and integration ---------------------------------------------------------------------

TESTED = {"regression_test": "print('a test')\n", "results": FAILS_THEN_PASSES}
INTEGRATE = "reference:example-watchdog-integrate"


def _bind_watchdog(world: AuditPatchWorld) -> None:
    """Let the audited pipeline name an integration pipeline of its own."""
    file = world.workspace / ".artalized" / "pipelines" / "ap.yaml"
    pipeline = yaml.safe_load(file.read_text())
    pipeline["pipeline"]["watchdog"] = {
        "pipeline": "reference:example-watchdog-finding-patch",
        "integration": INTEGRATE,
    }
    file.write_text(yaml.dump(pipeline))


async def _published(world: AuditPatchWorld, author: Author, offer, scope="correctness") -> dict:
    """The patch of one finding on the check script after its plan ended."""
    verdict_id = world.finding([world.execution(CHECK)], scope)
    author.answers.setdefault(scope, lambda item: usable(item, {"check.sh": FIXED}, **TESTED))
    service = _service(world, author, offer=offer)
    plan = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
    await service.approve(plan["id"])
    await service.wait_idle()
    (patch,) = _stored(world, plan["id"])["patches"]
    assert patch["status"] == "proven", patch["reason"]
    return patch


async def _resumed(world: AuditPatchWorld, patch: dict, offer) -> dict:
    service = _service(world, offer=offer)
    await service.resume()
    await service.wait_idle()
    return world.store.get_audit_patch(patch["id"])


async def test_a_proven_patch_is_offered_to_integration_with_its_replay_as_the_source(
    world: AuditPatchWorld, author: Author
) -> None:
    _bind_watchdog(world)
    offered: list[RepairFinding] = []

    patch = await _published(world, author, offered.append)

    assert len(offered) == 1
    (finding,) = offered
    comparison = world.store.get_replay_comparison(world.project_id, patch["comparison_ids"][0])
    assert finding.run_id == comparison["replay_run_id"] != world.run_id
    assert finding.node_run_id in [
        sample["node_run_id"] for sample in comparison["samples"] if sample["side"] == "b"
    ]
    assert finding.finding_path == patch["finding_path"]
    assert Path(finding.finding_path).is_file()
    assert finding.binding_profile == "default"
    assert finding.integration_pipeline == INTEGRATE
    assert patch["integration_reason"] is None


async def test_a_proven_patch_is_not_offered_when_its_pipeline_names_no_integration(
    world: AuditPatchWorld, author: Author
) -> None:
    offered: list[RepairFinding] = []

    patch = await _published(world, author, offered.append)

    assert offered == []
    assert Path(patch["finding_path"]).is_file()
    assert "names no integration pipeline" in patch["integration_reason"]


async def test_an_integration_is_started_once_also_after_a_restart(
    world: AuditPatchWorld, author: Author
) -> None:
    _bind_watchdog(world)
    world.registry.register(
        str(world.workspace), "reference:pipelines/example-watchdog-integrate.yaml"
    )
    launched = []

    async def launch(request) -> str:
        launched.append(request)
        return started_run(world, request.pipeline_id)

    integration = RepairIntegrationService(
        world.store,
        world.registry,
        None,
        world.db_path,
        enabled=True,
        launcher=launch,
        start_gate=RunStartGate(),
    )

    patch = await _published(world, author, integration.offer)
    await integration.wait_idle()
    await _resumed(world, patch, integration.offer)
    await integration.wait_idle()

    assert [request.finding_path for request in launched] == [patch["finding_path"]]
    assert launched[0].binding_profile == "default"
    row = world.store.get_repair_integration(patch["finding_path"])
    assert row["status"] == "started"


@pytest.mark.parametrize("gate", ["no_test", "generated_store", "imported_module"])
async def test_a_proven_patch_that_integration_would_refuse_is_not_offered_and_says_why(
    world: AuditPatchWorld, author: Author, monkeypatch: pytest.MonkeyPatch, gate: str
) -> None:
    offered: list[RepairFinding] = []
    scope, edits, outputs = "correctness", {"check.sh": FIXED}, TESTED
    if gate == "no_test":
        passes_before = {**FAILS_THEN_PASSES, "installed": {"passed": True}}
        scope, outputs = "robustness", {**TESTED, "results": passes_before}
        reason = "passes on the installed files too"
        _original_fails_sometimes(monkeypatch)
    elif gate == "generated_store":
        monkeypatch.setattr(
            "artalized_server.repair_integration.generated_pack_store",
            lambda workspace: workspace / "scripts",
        )
        monkeypatch.setattr(
            "artalized_server.repair_integration.generated_pack_refusal",
            lambda _workspace, pack, _action: f"{pack} is generated",
        )
        reason = "generated"
    else:
        _import_a_library_module(world)
        edits, reason = {"rates.py": "TOTAL = 2\n"}, "lib/rates.py"
    author.answers[scope] = lambda item: usable(item, edits, **outputs)

    patch = await _published(world, author, offered.append, scope)
    again = await _resumed(world, patch, offered.append)

    assert offered == []
    assert patch["finding_path"] is not None
    assert Path(patch["finding_path"]).is_file()
    assert reason in patch["integration_reason"]
    assert (again["status"], again["integration_reason"]) == ("proven", patch["integration_reason"])


def _original_fails_sometimes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let the stored decision stand on a robustness finding the original side reproduced."""
    record = replay_stand_ins.record_sample

    def one_failure(conn: sqlite3.Connection, **sample: object) -> None:
        if sample["side"] == "a":
            sample["outcome"] = "failed"
        record(conn, **sample)

    monkeypatch.setattr(replay_stand_ins, "record_sample", one_failure)


def _import_a_library_module(world: AuditPatchWorld) -> None:
    """Make the check node a pack script that imports a module outside `scripts/`."""
    pack = ".artalized/packs/kit"
    manifest = {"name": "kit", "version": "0.1.0", "supported_artalized_version": ">=0.1.0"}
    world.write(f"{pack}/manifest.json", json.dumps(manifest))
    world.write(
        f"{pack}/scripts/check.py",
        "#!/usr/bin/env python3\nimport sys\nfrom pathlib import Path\n"
        'sys.path.append(str(Path(__file__).resolve().parents[1] / "lib"))\n'
        "import rates\nprint(rates.TOTAL)\n",
    )
    world.write(f"{pack}/lib/rates.py", "TOTAL = 1\n")
    file = world.workspace / ".artalized" / "pipelines" / "ap.yaml"
    pipeline = yaml.safe_load(file.read_text())
    pipeline["pipeline"]["nodes"]["check"]["script"] = "kit:scripts/check.py"
    file.write_text(yaml.dump(pipeline))


async def test_every_finding_of_a_plan_is_written_before_the_first_integration_is_offered(
    world: AuditPatchWorld, author: Author
) -> None:
    # A merge can change the installed files, and a finding is only written against the judged ones.
    _bind_watchdog(world)
    runs = [world.execution(CHECK)]
    verdicts = [world.finding(runs, scope) for scope in ("correctness", "intent")]
    author.answers = {
        scope: lambda item: usable(item, {"check.sh": FIXED}, **TESTED)
        for scope in ("correctness", "intent")
    }
    written: list[int] = []

    def offer(_finding: RepairFinding) -> None:
        patches = world.store.list_audit_patches(status="proven")
        written.append(sum(patch["finding_path"] is not None for patch in patches))

    service = _service(world, author, offer=offer)
    plan = await service.plan(world.project_id, world.deep_audit_id, verdicts)
    await service.approve(plan["id"])
    await service.wait_idle()

    assert written == [2, 2]


async def test_a_failed_emission_or_offer_leaves_the_patch_proven_and_restart_tries_it_again(
    world: AuditPatchWorld, author: Author, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bind_watchdog(world)
    offered: list[RepairFinding] = []

    def full_disk(*_arguments) -> None:
        raise OSError("no space left on device")

    with monkeypatch.context() as patched:
        patched.setattr("artalized_server.audit_patch_finding._write_atomically", full_disk)
        patch = await _published(world, author, offered.append)
    assert world.store.get_audit_patch_plan(patch["plan_id"])["status"] == "completed"
    assert (patch["finding_path"], offered) == (None, [])
    assert "no space left" in (patch["integration_reason"] or "")

    def refuses(_finding: RepairFinding) -> None:
        raise RuntimeError("no running loop")

    emitted = await _resumed(world, patch, refuses)
    assert (emitted["status"], emitted["integration_reason"]) == ("proven", None)
    await _resumed(world, patch, offered.append)

    assert [finding.finding_path for finding in offered] == [emitted["finding_path"]]


async def test_restart_writes_the_finding_of_a_patch_proven_just_before_the_stop(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    author.answers["correctness"] = lambda item: usable(item, {"check.sh": FIXED}, **TESTED)
    first = _service(world, author, replays, judge)
    first._publisher.publish = _server_stops  # type: ignore[method-assign]
    verdict_id = world.finding([world.execution(CHECK)], "correctness")
    plan_id = await _stopped(first, world, [verdict_id])
    (patch,) = world.store.list_audit_patches(plan_id=plan_id)
    assert (patch["status"], patch["finding_path"]) == ("proven", None)

    (settled,) = (await _restarted(world, plan_id, author, replays, judge))["patches"]

    findings = (world.workspace / ".artalized" / "runs").rglob("repair-findings/**/*.json")
    assert [str(path) for path in findings] == [settled["finding_path"]]
    assert (len(author.calls), len(replays.sources), len(judge.calls)) == (1, 1, 1)


# -- Listing -------------------------------------------------------------------------------------

MERGED_HASH = "f" * 64
COMMIT = "c0ffee" * 6 + "abcd"


def _later_run(world: AuditPatchWorld, trigger_metadata: str | None = None) -> str:
    branch = world.store.get_or_create_branch(world.pipeline_id, "main")
    return world.store.create_run(
        world.pipeline_id, branch["id"], "api", "snap", trigger_metadata=trigger_metadata
    )["id"]


def _integration_run(world: AuditPatchWorld, finding_path: str, merge_status: str) -> str:
    """A patch-integration run on a finding whose merge node ended with the given status."""
    run_id = _later_run(world, json.dumps({"size_cap": 80, "finding_path": finding_path}))
    merge = world.identity.create_node_run(run_id, "merge-uuid", short_id="merge")
    output = json.dumps({"status": "merged", "commit": COMMIT})
    world.identity.transition_node_run(
        merge["id"], merge_status, output=output if merge_status == "completed" else None
    )
    world.store.transition_run(run_id, merge_status)
    return run_id


def _claim(world: AuditPatchWorld, patch: dict, status: str, run_id: str | None = None) -> None:
    comparison = world.store.get_replay_comparison(world.project_id, patch["comparison_ids"][0])
    world.store.claim_repair_integration(
        finding_path=patch["finding_path"],
        source_run_id=comparison["replay_run_id"],
        source_node_run_id=comparison["samples"][0]["node_run_id"],
        integration_pipeline=INTEGRATE,
    )
    reason = "the opt-in is off" if status == "not_started" else None
    world.store.mark_repair_integration(patch["finding_path"], status, reason, run_id)


async def _listed(world: AuditPatchWorld, patch: dict) -> dict:
    entries = await _service(world).list_patches(
        world.project_id, deep_audit_id=world.deep_audit_id
    )
    assert [entry["patch_id"] for entry in entries] == [patch["id"]]
    return entries[0]


async def test_patches_are_listed_by_deep_audit_and_by_the_run_of_any_execution(
    world: AuditPatchWorld, author: Author, replays: Replays, judge: Judge
) -> None:
    first = world.execution(CHECK)
    first_run, world.run_id = world.run_id, _later_run(world)
    second = world.execution(CHECK)
    report = world.execution(REPORT, tokens=100)
    proven = world.finding([first, second], "correctness")
    unproven = world.finding([report], "efficiency")
    not_patched = world.finding([second], "fit")
    author.answers = {
        "correctness": _tested_fix,
        "efficiency": lambda item: usable(item, {"report.md": "Be brief.\n"}),
    }
    replays.tokens = {"a": 100, "b": 120}
    stored = await _approved(world, author, [proven, unproven, not_patched], replays, judge)
    service = _service(world)

    by_audit = await service.list_patches(world.project_id, deep_audit_id=world.deep_audit_id)

    entries = {entry["verdict_id"]: entry for entry in by_audit}
    assert {verdict_id: entry["status"] for verdict_id, entry in entries.items()} == {
        proven: "proven",
        unproven: "unproven",
        not_patched: "not_patched",
    }
    patches = _by_verdict(stored)
    assert entries[proven]["execution_node_run_ids"] == [first, second]
    assert entries[proven]["comparison_ids"] == patches[proven]["comparison_ids"]
    assert len(entries[proven]["comparison_ids"]) == 2
    (compared,) = entries[unproven]["decision"]["executions"]
    assert [compared[side]["median_tokens"] for side in ("original", "patched")] == [100, 120]
    assert "rose from 100 to 120" in entries[unproven]["reason"]
    assert entries[not_patched]["reason"]
    assert entries[not_patched]["decision"] is None

    # A patch belongs to every run that holds one of its executions, not only the first one's.
    for run_id, expected in (
        (first_run, {proven}),
        (world.run_id, {proven, unproven, not_patched}),
    ):
        listed = await service.list_patches(world.project_id, run_id=run_id)
        assert {entry["verdict_id"] for entry in listed} == expected
    assert await service.list_patches("other-project", deep_audit_id=world.deep_audit_id) == []
    assert await service.list_patches("other-project", run_id=world.run_id) == []


@pytest.mark.parametrize("started", ["by_claim", "by_hand", "by_hand_after_refused_claim", "retry"])
async def test_a_merged_patch_names_its_integration_run_and_commit(
    world: AuditPatchWorld, author: Author, started: str
) -> None:
    patch = await _published(world, author, lambda _finding: None)
    path = patch["finding_path"]
    _integration_run(world, "/another/finding.json", "completed")
    if started == "by_claim":
        run_id = _integration_run(world, path, "completed")
        _claim(world, patch, "started", run_id)
    elif started == "retry":
        # The engine retries a failed run as a new run with the same inputs; the claim keeps the first.
        _claim(world, patch, "started", _integration_run(world, path, "failed"))
        run_id = _integration_run(world, path, "completed")
    else:
        if started == "by_hand_after_refused_claim":
            _claim(world, patch, "not_started")
        _integration_run(world, path, "failed")
        run_id = _integration_run(world, path, "completed")

    integration = (await _listed(world, patch))["integration"]

    assert integration["status"] == "merged"
    assert (integration["run_id"], integration["commit"]) == (run_id, COMMIT)
    assert integration["reason"] is None


async def test_a_patch_that_is_not_merged_says_how_far_its_integration_got(
    world: AuditPatchWorld, author: Author
) -> None:
    _bind_watchdog(world)
    patch = await _published(world, author, lambda _finding: None)
    assert (await _listed(world, patch))["integration"] is None

    _claim(world, patch, "not_started")
    refused = await _listed(world, patch)
    assert refused["integration"]["status"] == "not_started"
    assert refused["integration"]["reason"] == "the opt-in is off"

    run_id = _integration_run(world, patch["finding_path"], "failed")
    world.store.mark_repair_integration(patch["finding_path"], "started", None, run_id)
    failed = await _listed(world, patch)
    assert failed["integration"]["status"] == "started"
    assert (failed["integration"]["run_id"], failed["integration"]["run_status"]) == (
        run_id,
        "failed",
    )
    assert failed["integration"]["commit"] is None
    assert failed["definitions"] is None

    world.store.update_audit_patch(patch["id"], integration_reason="it has no regression test")
    world.execute("DELETE FROM repair_integrations")
    gated = await _listed(world, patch)
    assert gated["integration"]["status"] == "not_started"
    assert gated["integration"]["reason"] == "it has no regression test"


async def test_the_delta_of_a_merged_patch_is_pending_until_both_definitions_have_enough_runs(
    world: AuditPatchWorld, author: Author, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "artalized_server.audit_patch_listing.load_history_settings_or_defaults",
        lambda: HistorySettings(analytics_min_sample=2),
    )
    patch = await _published(world, author, lambda _finding: None)
    judged = patch["judged_definition_hash"]
    world.execution(CHECK, definition_hash=judged)
    _integration_run(world, patch["finding_path"], "completed")
    # Neither a run that started before the merge nor a replay shows what was installed after it.
    world.execution(CHECK, definition_hash="e" * 64)
    world.run_id = _later_run(world)
    replayed = world.execution(CHECK, definition_hash="d" * 64)
    world.execute(
        "UPDATE runs SET replay_of_node_run_id = ? WHERE id = ?", (replayed, world.run_id)
    )
    world.run_id = _later_run(world)
    world.execution(CHECK, definition_hash=judged)

    waiting = (await _listed(world, patch))["definitions"]
    assert (waiting["before_hash"], waiting["after_hash"]) == (judged, None)
    assert waiting["delta"] is None
    assert waiting["reason"]

    world.run_id = _later_run(world)
    world.execution(CHECK, definition_hash=MERGED_HASH)
    below = (await _listed(world, patch))["definitions"]
    assert (below["before_hash"], below["after_hash"]) == (judged, MERGED_HASH)
    assert below["delta"] is None
    assert "below the minimum sample of 2" in below["reason"]

    world.execution(CHECK, definition_hash=MERGED_HASH)
    measured = (await _listed(world, patch))["definitions"]
    assert measured["reason"] is None
    assert measured["delta"]["failure_rate"] == {"absolute": 0.0, "relative": None}
    assert (measured["before"]["execution_count"], measured["after"]["execution_count"]) == (3, 2)

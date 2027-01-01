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

"""REQ-PIPELINE-109 AC-3: a proven patch is written as a version 3 repair finding."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import jsonschema
import pytest
import yaml

from artalized_server.audit_patch_finding import AuditPatchFindingError, AuditPatchFindings
from artalized_server.audit_patch_nodes import InstalledNodeLocator
from artalized_server.audit_patch_service import AuditPatchService
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.run_start_gate import RunStartGate
from tests.audit_patch_stand_ins import Author, Judge, Replays, usable
from tests.audit_patch_world import CHECK, REPORT, SCOPE_CATALOG, AuditPatchWorld
from tests.run_audit_world import REPO_PACKS

REPO_ROOT = REPO_PACKS.parent
OPS_CHECKOUT_VARIABLE = "ARTALIZED_ACME_OPS_CHECKOUT"
FINDING_SCHEMA_PATH = Path("schemas") / "repair-finding.schema.json"
EXAMPLE_INTEGRATION = REPO_PACKS / "reference" / "pipelines" / "example-watchdog-integrate.yaml"
WRONG = "#!/bin/sh\necho wrong\n"
# No newline at the end: the diff has to say so, or the patched file is not reproduced.
FIXED = "#!/bin/sh\necho right"
RESULTS = {
    "installed": {"exit_code": 1, "passed": False, "output_tail": "case 1 failed"},
    "patched": {"exit_code": 0, "passed": True, "output_tail": ""},
}
TESTED = {"regression_test": "print('a test')\n", "results": RESULTS}


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AuditPatchWorld:
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(REPO_PACKS))
    monkeypatch.setattr(
        "artalized_server.audit_patch.load_scope_catalog", lambda _workspace: SCOPE_CATALOG
    )
    return AuditPatchWorld(tmp_path)


def ops_checkout_reading_3() -> Path | None:
    """The acme-ops checkout when its finding schema has version 3, else None.

    The public repository does not declare that pack, so without the variable there is none.
    """
    declared = json.loads((REPO_ROOT / ".artalized" / "dependencies.json").read_text())["packs"]
    checkout = os.environ.get(OPS_CHECKOUT_VARIABLE) or next(
        (REPO_ROOT / pack["checkout"] for pack in declared if pack["name"] == "acme-ops"),
        None,
    )
    if checkout is None:
        return None
    file = Path(checkout) / FINDING_SCHEMA_PATH
    schema = json.loads(file.read_text()) if file.is_file() else {}
    versions = schema.get("properties", {}).get("schema_version", {}).get("enum", [])
    return Path(checkout) if 3 in versions else None


def _version_3_schema() -> dict | None:
    """The finding schema of the acme-ops checkout, or None when it has no version 3."""
    checkout = ops_checkout_reading_3()
    return json.loads((checkout / FINDING_SCHEMA_PATH).read_text()) if checkout else None


def _replace_node_field(world: AuditPatchWorld, node_id: str, old: str, new: dict) -> None:
    file = world.workspace / ".artalized" / "pipelines" / "ap.yaml"
    pipeline = yaml.safe_load(file.read_text())
    node = pipeline["pipeline"]["nodes"][node_id]
    del node[old]
    node.update(new)
    file.write_text(yaml.dump(pipeline))


async def _settled(
    world: AuditPatchWorld,
    executions: list[str],
    scope: str,
    edits: dict[str, str],
    faulty_text: str = "echo wrong",
    **outputs: object,
) -> dict:
    """The patch of one finding after the service replayed, judged and decided it.

    The service publishes nothing here, so a test emits the finding itself.
    """

    async def publishes_nothing(_patches: list[dict]) -> None:
        return None

    author, judge = Author(world), Judge(world)
    author.answers[scope] = lambda item: usable(item, edits, **outputs)
    judge.faulty_text = faulty_text
    service = AuditPatchService(
        world.store,
        world.registry,
        Replays(world),
        world.db_path,
        author_launcher=author,
        judge_launcher=judge,
        offer_finding=lambda _finding: None,
        start_gate=RunStartGate(),
        poll_seconds=0.01,
    )
    service._publisher.publish = publishes_nothing  # type: ignore[method-assign]
    verdict_id = world.finding(executions, scope)
    plan = await service.plan(world.project_id, world.deep_audit_id, [verdict_id])
    await service.approve(plan["id"])
    await service.wait_idle()
    (patch,) = world.store.list_audit_patches(plan_id=plan["id"])
    return patch


def _emit(world: AuditPatchWorld, patch: dict) -> dict:
    nodes = InstalledNodeLocator(world.store)
    return AuditPatchFindings(world.store, nodes, world.db_path).emit(patch["id"])


def _finding_files(world: AuditPatchWorld) -> list[Path]:
    runs = world.workspace / ".artalized" / "runs"
    return [path for path in runs.rglob("repair-findings/**/*") if path.is_file()]


def _patched_by(diff: str, name: str, installed: str, directory: Path) -> str:
    """The text git makes of the installed one with the diff."""
    directory.mkdir()
    (directory / name).write_text(installed)
    subprocess.run(
        ["git", "apply", "-p0", "-"], input=diff, text=True, cwd=directory, check=True, timeout=30
    )
    return (directory / name).read_text()


def _checked_finding(world: AuditPatchWorld, patch: dict) -> dict:
    """Emit the finding of a proven patch and check what holds for every one of them."""
    assert patch["status"] == "proven", patch["reason"]
    _name_the_integration_pipeline(world)
    emitted = _emit(world, patch)
    assert emitted["finding_path"] is not None
    file = Path(emitted["finding_path"])
    assert _finding_files(world) == [file]
    assert emitted["finding_digest"] == hashlib.sha256(file.read_bytes()).hexdigest()
    assert emitted["status"] == "proven"
    assert "recovered_by_watchdog" not in file.read_text()

    finding = json.loads(file.read_text())
    assert finding["schema_version"] == 3
    comparisons = [
        world.store.get_replay_comparison(world.project_id, comparison_id)
        for comparison_id in patch["comparison_ids"]
    ]
    assert finding["rerun_proof"]["replay"] == {
        "patch_id": patch["id"],
        "comparison_ids": patch["comparison_ids"],
        "definition_hash_a": patch["judged_definition_hash"],
        "definition_hash_b": comparisons[0]["definition_hash_b"],
        "scope": patch["scope"],
    }
    rerun = finding["rerun_proof"]["engine_patched_rerun"]
    assert rerun["run_id"] == comparisons[0]["replay_run_id"]
    assert rerun["node_run_id"] in [
        sample["node_run_id"] for sample in comparisons[0]["samples"] if sample["side"] == "b"
    ]
    assert finding["failure"]["reason"] == "it is wrong"
    assert finding["attempt"] == {"number": 1, "max": 1}
    return finding


def _name_the_integration_pipeline(world: AuditPatchWorld) -> None:
    """Let the pipeline under test name the pack whose finding schema the document follows."""
    pipeline_file = world.workspace / ".artalized" / "pipelines" / "ap.yaml"
    pipeline = yaml.safe_load(pipeline_file.read_text())
    pipeline["pipeline"]["watchdog"] = {
        "pipeline": "reference:example-watchdog-finding-patch",
        "integration": "acme-ops:patch-integration",
    }
    pipeline_file.write_text(yaml.dump(pipeline))
    integration = yaml.safe_load(EXAMPLE_INTEGRATION.read_text())
    integration["pipeline"] |= {"id": "patch-integration", "pack": "artalized/acme-ops"}
    world.write(
        ".artalized/packs/acme-ops/pipelines/patch-integration.yaml", yaml.dump(integration)
    )


def _require_valid(finding: dict) -> None:
    schema = _version_3_schema()
    if schema is None:
        reason = "no acme-ops checkout with schema version 3"
        pytest.skip(f"{reason}; set {OPS_CHECKOUT_VARIABLE}")
    jsonschema.Draft202012Validator(schema).validate(finding)


async def test_a_script_patch_carries_its_diff_and_its_regression_test(
    world: AuditPatchWorld, tmp_path: Path
) -> None:
    execution = world.execution(CHECK)
    world.record_inputs("check", {"amount": "12"})
    # The source execution's own recovery is no claim about the patch.
    recovered = {"kind": "script", "exit_code": 0, "recovered_by_watchdog": True}
    world.execute(
        "UPDATE node_runs SET output_detail = ?, pack_revision = 'rev-1' WHERE id = ?",
        (json.dumps(recovered), execution),
    )
    patch = await _settled(world, [execution], "correctness", {"check.sh": FIXED}, **TESTED)

    finding = _checked_finding(world, patch)

    (entry,) = finding["compiled_node_diff"]
    assert (entry["file"], entry["kind"]) == ("check.sh", "script")
    assert entry["installed_path"] == str(world.workspace / "scripts" / "check.sh")
    assert entry["diff"].splitlines()[:2] == ["--- check.sh", "+++ check.sh"]
    assert _patched_by(entry["diff"], "check.sh", WRONG, tmp_path / "apply") == FIXED
    assert finding["node"] == {
        "pipeline_id": "ap",
        "node_id": "check",
        "node_type": "script",
        "run_id": world.run_id,
        "pack": None,
    }
    inputs = finding["failing_inputs"]
    assert (inputs["resolved_inputs"], inputs["stdin"]) == ({"amount": "12"}, "12")
    assert inputs["output"] == "out"
    assert json.loads(inputs["output_detail"]) == {"kind": "script", "exit_code": 0}
    assert finding["pinned_revisions"]["pack_revision"] == "rev-1"
    assert finding["pinned_revisions"]["acme_ops"] is None
    test = finding["regression_test"]
    assert test["content"] == TESTED["regression_test"]
    assert Path(test["absolute_path"]).read_text() == TESTED["regression_test"]
    assert Path(finding["repair_worktree"]) / test["path"] == Path(test["absolute_path"])
    assert finding["regression_test_absent_reason"] is None
    assert finding["rerun_proof"]["regression_test_results"] == RESULTS
    copy = Path(finding["patched_copy"]["path"])
    assert finding["patched_copy"]["replaced_files"] == ["check.sh"]
    assert {path.name: path.read_text() for path in copy.iterdir()} == {"check.sh": FIXED}
    assert "helper_replay" not in finding
    _require_valid(finding)


async def test_a_patch_of_an_imported_module_carries_the_script_and_its_helpers_as_installed(
    world: AuditPatchWorld,
) -> None:
    pack = ".artalized/packs/kit"
    script = (
        "#!/usr/bin/env python3\nimport sys\nfrom pathlib import Path\n"
        'sys.path.append(str(Path(__file__).resolve().parents[1] / "lib"))\n'
        "import rates\nprint(rates.TOTAL)\n"
    )
    manifest = {"name": "kit", "version": "0.1.0", "supported_artalized_version": ">=0.1.0"}
    world.write(f"{pack}/manifest.json", json.dumps(manifest))
    world.write(f"{pack}/scripts/check.py", script)
    world.write(f"{pack}/lib/rates.py", "import base\nTOTAL = base.ONE\n")
    world.write(f"{pack}/lib/base.py", "ONE = 1\n")
    _replace_node_field(world, "check", "script", {"script": "kit:scripts/check.py"})
    patch = await _settled(
        world,
        [world.execution(CHECK)],
        "correctness",
        {"rates.py": "import base\nTOTAL = base.ONE + 1\n"},
        **TESTED,
    )

    finding = _checked_finding(world, patch)

    (entry,) = finding["compiled_node_diff"]
    assert (entry["file"], entry["kind"]) == ("rates.py", "helper")
    assert entry["pack_path"] == "lib/rates.py"
    replay = finding["helper_replay"]
    assert (replay["wrapper"]["file"], replay["wrapper"]["content"]) == ("check.py", script)
    assert {row["pack_path"]: row["content"] for row in replay["helpers"]} == {
        "lib/base.py": "ONE = 1\n",
        "lib/rates.py": "import base\nTOTAL = base.ONE\n",
    }
    _require_valid(finding)


async def test_a_brief_patch_has_no_regression_test_and_says_why(world: AuditPatchWorld) -> None:
    contract = json.dumps({"name": "brief", "description": "A summary."})
    world.write(".artalized/nodes/brief/context.md", "Summarise the thing.\n")
    world.write(".artalized/nodes/brief/contract.json", contract)
    world.write(".artalized/contracts/brief.json", contract)
    binding = {"pipeline": "ap", "profile": "default", "ai_tool": "claude"}
    world.write(
        ".artalized/bindings/ap.default.binding.yaml",
        yaml.dump({"binding": {**binding, "resolve": {"brief": "brief"}}}),
    )
    _replace_node_field(world, "report", "prompt_file", {"contract": "brief"})
    patch = await _settled(
        world,
        [world.execution(REPORT, tokens=100)],
        "intent",
        {"context.md": "Say what it is for.\n"},
        faulty_text="Summarise the thing.",
        absent_reason="a brief has no deterministic result",
    )

    finding = _checked_finding(world, patch)

    (entry,) = finding["compiled_node_diff"]
    assert (entry["file"], entry["kind"]) == ("context.md", "brief")
    assert finding["regression_test"] is None
    assert finding["regression_test_absent_reason"] == "a brief has no deterministic result"
    assert finding["rerun_proof"]["regression_test_results"] is None
    _require_valid(finding)


async def test_a_test_that_passes_before_the_patch_is_left_out_with_that_reason(
    world: AuditPatchWorld,
) -> None:
    patch = await _settled(
        world, [world.execution(CHECK)], "correctness", {"check.sh": FIXED}, **TESTED
    )
    # The criteria of efficiency and robustness accept such a test.
    passing = {**patch["patch"], "results": {**RESULTS, "installed": RESULTS["patched"]}}
    patch = world.store.update_audit_patch(patch["id"], patch=passing)

    finding = _checked_finding(world, patch)

    assert finding["regression_test"] is None
    assert "passes on the installed" in finding["regression_test_absent_reason"]
    assert finding["rerun_proof"]["regression_test_results"] is None
    _require_valid(finding)


async def test_a_repeated_emission_writes_the_same_bytes(world: AuditPatchWorld) -> None:
    patch = await _settled(
        world, [world.execution(CHECK)], "correctness", {"check.sh": FIXED}, **TESTED
    )
    first = _emit(world, patch)
    assert first["finding_digest"] is not None
    world.store.update_audit_patch(
        patch["id"], finding_path=None, finding_digest=None, integration_reason="disk full"
    )

    again = _emit(world, patch)

    assert (again["finding_path"], again["finding_digest"]) == (
        first["finding_path"],
        first["finding_digest"],
    )


async def test_no_finding_is_written_without_a_proof_for_the_installed_files(
    world: AuditPatchWorld,
) -> None:
    runs = [world.execution(CHECK)]
    passes_before = {**TESTED, "results": {**RESULTS, "installed": RESULTS["patched"]}}
    unproven = await _settled(world, runs, "intent", {"check.sh": FIXED}, **passes_before)
    assert unproven["status"] == "unproven"
    proven = await _settled(world, runs, "correctness", {"check.sh": FIXED}, **TESTED)
    world.write("scripts/check.sh", "#!/bin/sh\necho other\n")

    for patch, reason in ((unproven, "unproven"), (proven, "changed since")):
        with pytest.raises(AuditPatchFindingError, match=reason):
            _emit(world, patch)
        assert world.store.get_audit_patch(patch["id"])["finding_path"] is None
    assert _finding_files(world) == []


async def test_only_a_node_of_the_integrating_pack_names_its_pinned_revision(
    world: AuditPatchWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    patch = await _settled(
        world, [world.execution(CHECK)], "correctness", {"check.sh": FIXED}, **TESTED
    )
    module = "artalized_server.audit_patch_finding"
    monkeypatch.setattr(f"{module}.pack_of_pipeline_path", lambda *_arguments: "acme-ops")
    pinned = SimpleNamespace(name="acme-ops", ref="a" * 40)
    monkeypatch.setattr(f"{module}.referenced_packs", lambda _workspace: [pinned])

    finding = _checked_finding(world, patch)

    assert finding["node"]["pack"] == "acme-ops"
    # The test workspace is no git repository, so there is no commit to name.
    assert finding["pinned_revisions"]["acme_ops"] == {"commit": None, "pinned_ref": "a" * 40}
    _require_valid(finding)

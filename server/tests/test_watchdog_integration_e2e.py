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

"""REQ-PIPELINE-123 across the real engine/server seam: a proven repair starts an integration run.

Starts a real ``artalized_server`` process -- real runner, real engine subprocess, the scripted
mock binding -- registers the reference pack's watchdog integration pipelines and drives them over
the WebSocket API. The engine and the server meet only through the shared state db and the
``repair_finding`` marker in a node run's ``output_detail``, so nothing between the trigger, the
repair, the marker, the claim and the integration run is a test double.

* AC-002: a proven repair starts a run of the integration pipeline of its own, after the
  recovering run has ended; the recovering run's status and end timestamp never change, whether
  the integration succeeds or fails.
* AC-003: a replayed terminal notification (a server restart over the same state) and a failing
  integration (``max_retries=0``) leave exactly one ``watchdog_integration`` run per finding.
* AC-004: a failed patched re-run, a refused patched copy, a repair that publishes no patch and a
  watchdog without an ``integration`` field start nothing and leave ``integration`` null.
* AC-005: with the operator setting absent or false nothing starts; the node run says why and the
  finding stays on disk, byte-identical.
* AC-006 (escalation): a finding the integration refuses fails the integration run with the
  ``patch-integration refused:`` marker, which the shipped incident escalation classifies as a
  ``patch-integration-refusal``, unchanged.
* AC-007: the same pipeline triggered by a plain WebSocket client, by the server itself
  (``auto_start`` on boot) and by an authenticated add-on each yields one integration run, with
  no UI client attached in any of them.
* Open Question 3: the integration run spends no agent tokens (no invocations) and the recovering
  run's watchdog budget fields are unaffected.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import websockets
import yaml

from artalized_pipeline.drained_process import DrainedProcess
from artalized_server.capabilities import GLOBAL_SCOPE, Capability
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore

_REPO_ROOT = Path(__file__).resolve().parents[2]
_REFERENCE = "reference:pipelines/"
_INTEGRATION_PIPELINE = f"{_REFERENCE}example-watchdog-integration.yaml"
_INTEGRATE_PIPELINE = f"{_REFERENCE}example-watchdog-integrate.yaml"
_FINDING_PATCH_PIPELINE = f"{_REFERENCE}example-watchdog-finding-patch.yaml"
_REPAIR_PIPELINE = f"{_REFERENCE}example-watchdog-repair.yaml"
_INTEGRATE_REFERENCE = "reference:example-watchdog-integrate"
_REFUSAL_MARKER = "patch-integration refused:"
_ADDON_EMAIL = "atlas@addons.example"
_ADDON_TOKEN = "e2e-addon-token"
_OWNER_TOKEN = "e2e-owner-token"
_TERMINAL = ("completed", "failed", "cancelled")

# The patched script every proven repair publishes: it succeeds where the installed one fails.
_PATCHED_SCRIPT = "#!/bin/sh\necho 'patched deploy output'\n"
_STILL_BROKEN_SCRIPT = "#!/bin/sh\necho 'still broken' >&2\nexit 3\n"
_INSTALLED_SCRIPT = "#!/bin/sh\necho 'deploy failed: the installed script is broken' >&2\nexit 2\n"
_FINDING_WITH_SCHEMA = (
    '{"schema_version": 2, "node_id": "%s", "run_id": "%s", "summary": "e2e stand-in finding"}'
)
_FINDING_WITHOUT_SCHEMA = '{"node_id": "%s", "run_id": "%s", "summary": "no schema_version"}'


def _poll(predicate, timeout: float, description: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for: {description}")


def _repair_pipeline_yaml(pipeline_id: str, patch_script: str) -> dict:
    """The reference finding-patch repair pipeline with its one script node's body replaced."""
    source = yaml.safe_load(
        (_REPO_ROOT / "packs/reference/pipelines/example-watchdog-finding-patch.yaml").read_text()
    )
    pipeline = source["pipeline"]
    pipeline["id"] = pipeline_id
    pipeline.pop("pack", None)
    for node in pipeline["nodes"].values():
        node.pop("uuid", None)
    pipeline["nodes"]["patch"]["script"] = patch_script
    return source


def _patch_script(
    *, patched_file: str | None, patched_body: str, finding_template: str | None
) -> str:
    """A repair script publishing an optional patched copy and an optional finding."""
    lines = ["set -eu"]
    if patched_file is not None:
        lines += [
            'mkdir -p "$ARTALIZED_INPUT_patched_copy_dir"',
            f"printf '%s' '{patched_body}' > \"$ARTALIZED_INPUT_patched_copy_dir/{patched_file}\"",
            f'chmod +x "$ARTALIZED_INPUT_patched_copy_dir/{patched_file}"',
        ]
    if finding_template is not None:
        lines += [
            'mkdir -p "$(dirname "$ARTALIZED_INPUT_finding_path")"',
            f"printf '{finding_template}\\n' \"$ARTALIZED_INPUT_node_id\" "
            '"$ARTALIZED_INPUT_run_id" > "$ARTALIZED_INPUT_finding_path"',
        ]
    lines.append('echo "repair attempt $ARTALIZED_INPUT_attempt_number done"')
    return "\n".join(lines) + "\n"


# name -> (patched file, patched script body, finding template)
_REPAIR_VARIANTS: dict[str, tuple[str | None, str, str | None]] = {
    "proven": ("flaky-deploy.sh", _PATCHED_SCRIPT, _FINDING_WITH_SCHEMA),
    "schemaless": ("flaky-deploy.sh", _PATCHED_SCRIPT, _FINDING_WITHOUT_SCHEMA),
    "still-broken": ("flaky-deploy.sh", _STILL_BROKEN_SCRIPT, _FINDING_WITH_SCHEMA),
    "refused": ("unrelated.sh", _PATCHED_SCRIPT, _FINDING_WITH_SCHEMA),
    "no-patch": (None, "", _FINDING_WITH_SCHEMA),
}


def _watchdog_pipeline_yaml(pipeline_id: str, repair_id: str, *, auto_start: bool) -> dict:
    """A workspace-local pipeline whose deploy script always fails and whose watchdog repairs it."""
    pipeline: dict = {
        "id": pipeline_id,
        "user_invocable": True,
        "binding_profile": "mock",
        "watchdog": {
            "pipeline": repair_id,
            "integration": _INTEGRATE_REFERENCE,
            "max_attempts": 1,
        },
        "nodes": {
            "main": {"type": "start", "run_lane": "main"},
            "deploy": {
                "type": "script",
                "script": "scripts/flaky-deploy.sh",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.main.output}"},
            },
            "announce": {
                "type": "script",
                "script": 'echo "announce reached"',
                "input": {"upstream_output": "${nodes.deploy.output}"},
            },
        },
    }
    if auto_start:
        pipeline["auto_start"] = True
    return {"pipeline": pipeline}


def _write_local_pipelines(workspace: Path, *, auto_start_pipeline: str | None) -> list[str]:
    """Write one watchdog pipeline per repair variant; return their registered configs."""
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    scripts = workspace / "scripts"
    scripts.mkdir(exist_ok=True)
    script = scripts / "flaky-deploy.sh"
    script.write_text(_INSTALLED_SCRIPT)
    script.chmod(0o755)
    configs: list[str] = []
    for variant, (patched_file, patched_body, finding_template) in _REPAIR_VARIANTS.items():
        repair_id = f"e2e-repair-{variant}"
        pipeline_id = f"e2e-watchdog-{variant}"
        (pipelines / f"{repair_id}.yaml").write_text(
            yaml.dump(
                _repair_pipeline_yaml(
                    repair_id,
                    _patch_script(
                        patched_file=patched_file,
                        patched_body=patched_body,
                        finding_template=finding_template,
                    ),
                )
            )
        )
        (pipelines / f"{pipeline_id}.yaml").write_text(
            yaml.dump(
                _watchdog_pipeline_yaml(
                    pipeline_id, repair_id, auto_start=pipeline_id == auto_start_pipeline
                )
            )
        )
        configs.append(f".artalized/pipelines/{pipeline_id}.yaml")
    return configs


class _Server:
    """A running ``artalized_server`` process over one workspace and state database."""

    def __init__(self, workspace: Path, home: Path, *, dev_identities: Path | None) -> None:
        self.workspace = workspace
        self.home = home
        self.db_path = workspace / ".artalized" / "state.db"
        self._dev_identities = dev_identities
        self._proc: DrainedProcess | None = None
        self._restarted: list[DrainedProcess] = []
        self.port = 0

    def start(self) -> None:
        environment = {
            key: value
            for key, value in os.environ.items()
            if key not in ("ARTALIZED_PACK_SOURCE", "PYTHONPATH")
        }
        # Trusted development (Open Question 4): the production integration runs unsandboxed.
        environment["ARTALIZED_SANDBOX"] = "disabled"
        environment["HOME"] = str(self.home)
        authentication = (
            ["--dev-identities", str(self._dev_identities)]
            if self._dev_identities is not None
            else ["--no-auth"]
        )
        self._proc = DrainedProcess(
            [
                sys.executable,
                "-u",
                "-m",
                "artalized_server",
                "--host",
                "127.0.0.1",
                *authentication,
                "--db",
                str(self.db_path),
                "--config-dir",
                str(self.workspace),
            ],
            cwd=_REPO_ROOT,
            env=environment,
        )
        line = self._proc.wait_for_line("Artalized server running on", timeout=60)
        self.port = int(line.strip().rsplit(":", 1)[-1])

    def stop(self) -> None:
        if self._proc is not None:
            self._proc.stop(timeout=15)
            self._proc = None
        # What earlier restarts left running is killed only now.
        for process in self._restarted:
            process.stop(timeout=15)
        self._restarted.clear()

    def restart(self) -> None:
        if self._proc is not None:
            self._proc.stop(timeout=15, kill_descendants=False)
            self._restarted.append(self._proc)
            self._proc = None
        self.start()

    def query(self, sql: str, parameters: tuple = ()) -> list[tuple]:
        connection = sqlite3.connect(str(self.db_path))
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def call(self, message: dict, *, auth: dict | None = None) -> dict:
        async def _round_trip() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as ws:
                if auth is not None:
                    await ws.send(json.dumps(auth))
                    reply = json.loads(await ws.recv())
                    assert reply["type"] == "auth_ok", reply
                await ws.send(json.dumps(message))
                return json.loads(await ws.recv())

        return asyncio.run(_round_trip())

    def project_id(self) -> str:
        return self.query("SELECT id FROM projects WHERE name != 'home' ORDER BY name LIMIT 1")[0][
            0
        ]

    def pipeline_id(self, config: str) -> str:
        return self.query("SELECT id FROM pipelines WHERE pipeline_config = ?", (config,))[0][0]

    def trigger(self, config: str, *, auth: dict | None = None) -> str:
        response = self.call(
            {"type": "trigger_pipeline", "pipeline_id": self.pipeline_id(config)}, auth=auth
        )
        assert response["type"] == "pipeline_triggered", response
        return response["run_id"]

    def run_row(self, run_id: str) -> dict:
        rows = self.query(
            "SELECT status, start_timestamp, end_timestamp, trigger_source, trigger_metadata, "
            "failure_reason, pipeline_id FROM runs WHERE id = ?",
            (run_id,),
        )
        keys = (
            "status",
            "start_timestamp",
            "end_timestamp",
            "trigger_source",
            "trigger_metadata",
            "failure_reason",
            "pipeline_id",
        )
        return dict(zip(keys, rows[0], strict=True)) if rows else {}

    def wait_terminal(self, run_id: str, description: str, timeout: float = 120) -> dict:
        return _poll(
            lambda: row if (row := self.run_row(run_id)).get("status") in _TERMINAL else None,
            timeout,
            description,
        )

    def get_run(self, run_id: str) -> dict:
        response = self.call(
            {"type": "runs.get", "project_id": self.project_id(), "run_id": run_id}
        )
        assert response["type"] == "run", response
        return response["run"]

    def deploy_node_run(self, run_id: str) -> dict:
        node_runs = [
            node_run
            for node_run in self.get_run(run_id)["node_runs"]
            if "deploy" in (node_run.get("short_id"), node_run.get("node_id"))
        ]
        assert len(node_runs) == 1, node_runs
        return node_runs[0]

    def integration_rows(self) -> list[tuple]:
        return self.query(
            "SELECT finding_path, status, reason, integration_run_id, source_run_id "
            "FROM repair_integrations ORDER BY created_at"
        )

    def integration_runs(self) -> list[str]:
        return [
            row[0]
            for row in self.query(
                "SELECT id FROM runs WHERE trigger_source = 'watchdog_integration' "
                "ORDER BY start_timestamp"
            )
        ]

    def wait_integration(self, run_id: str) -> dict:
        """The deploy node run's `integration` object once the server recorded a decision."""

        def decided() -> dict | None:
            integration = self.deploy_node_run(run_id).get("integration")
            return integration if integration and integration["status"] != "starting" else None

        return _poll(decided, 60, "the integration decision on the recovered node run")

    def wait_still_undecided(self, run_id: str, seconds: float = 3.0) -> None:
        """Give the server time to act, then check no integration decision exists for the run."""
        time.sleep(seconds)
        assert self.deploy_node_run(run_id).get("integration") is None


def _seed(workspace: Path, configs: tuple[str, ...], *, addon: bool) -> None:
    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("Integration E2E", str(workspace))
        registry = PipelineRegistry(store)
        for config in configs:
            registry.register(str(workspace), config)
        if addon:
            store.register_addon_identity(_ADDON_EMAIL, "E2E add-on")
            store.grant_addon_capability(_ADDON_EMAIL, Capability.TRIGGER, GLOBAL_SCOPE)
    finally:
        store.close()


def _start_server(
    root: Path,
    *,
    watchdog_integration: bool | None,
    auto_start_pipeline: str | None = None,
    addon: bool = False,
) -> Iterator[_Server]:
    """Start a server over a fresh workspace.

    `watchdog_integration` is written to `.artalized/server.json`; None leaves the key absent,
    so the production default (off) applies.
    """
    workspace = root / "workspace"
    workspace.mkdir()
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    subprocess.run(
        [str(Path(sys.executable).parent / "artalized-engine"), "deploy", str(workspace)],
        capture_output=True,
        check=True,
    )
    local_configs = _write_local_pipelines(workspace, auto_start_pipeline=auto_start_pipeline)
    if watchdog_integration is not None:
        (workspace / ".artalized" / "server.json").write_text(
            json.dumps({"watchdog_integration": watchdog_integration}), encoding="utf-8"
        )
    home = root / "home"
    (home / ".artalized").mkdir(parents=True)
    dev_identities = None
    if addon:
        dev_identities = root / "identities.json"
        dev_identities.write_text(
            json.dumps(
                {
                    "identities": [
                        {"token": _OWNER_TOKEN, "sub": "owner-sub", "email": "owner@example.com"},
                        {"token": _ADDON_TOKEN, "sub": "addon-sub", "email": _ADDON_EMAIL},
                    ]
                }
            ),
            encoding="utf-8",
        )
    _seed(
        workspace,
        (
            _INTEGRATION_PIPELINE,
            _INTEGRATE_PIPELINE,
            _FINDING_PATCH_PIPELINE,
            _REPAIR_PIPELINE,
            *local_configs,
        ),
        addon=addon,
    )
    server = _Server(workspace, home, dev_identities=dev_identities)
    server.start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture(scope="module")
def server(tmp_path_factory) -> Iterator[_Server]:
    yield from _start_server(
        tmp_path_factory.mktemp("wd-integration-on"), watchdog_integration=True
    )


@pytest.fixture(scope="module")
def proven_run(server: _Server) -> dict:
    """One run of the reference `example-watchdog-integration`, with its integration settled."""
    run_id = server.trigger(_INTEGRATION_PIPELINE)
    recovering = server.wait_terminal(run_id, "the recovering run to finish")
    integration = server.wait_integration(run_id)
    integration_run = server.wait_terminal(
        integration["integration_run_id"], "the integration run to finish"
    )
    return {
        "run_id": run_id,
        "recovering": recovering,
        "integration": integration,
        "integration_run": integration_run,
    }


class TestProvenRepairStartsAnIntegrationRun:
    """AC-002 and Open Question 3."""

    def test_the_recovering_run_completes_with_a_recovered_deploy(self, server, proven_run):
        assert proven_run["recovering"]["status"] == "completed"
        detail = json.loads(server.deploy_node_run(proven_run["run_id"])["output_detail"])
        assert detail["recovered_by_watchdog"] is True
        assert detail["repair_finding"]["integration_pipeline"] == _INTEGRATE_REFERENCE

    def test_a_separate_integration_run_starts_with_the_finding_path(self, server, proven_run):
        integration = proven_run["integration"]
        detail = json.loads(server.deploy_node_run(proven_run["run_id"])["output_detail"])
        integration_run_id = integration["integration_run_id"]

        assert integration["status"] == "started"
        assert integration_run_id != proven_run["run_id"]
        assert integration["finding_path"] == detail["repair_finding"]["path"]
        assert proven_run["integration_run"]["trigger_source"] == "watchdog_integration"
        assert json.loads(proven_run["integration_run"]["trigger_metadata"]) == {
            "finding_path": detail["repair_finding"]["path"]
        }
        assert proven_run["integration_run"]["status"] == "completed"
        assert (
            server.pipeline_id(_INTEGRATE_PIPELINE) == proven_run["integration_run"]["pipeline_id"]
        )

    def test_the_recovering_run_was_final_before_the_integration_run_started(
        self, server, proven_run
    ):
        recovering = proven_run["recovering"]
        integration_run = proven_run["integration_run"]

        assert recovering["end_timestamp"] is not None
        assert recovering["end_timestamp"] <= integration_run["start_timestamp"]
        assert server.run_row(proven_run["run_id"]) == recovering

    def test_the_integration_run_spends_no_tokens(self, server, proven_run):
        run = server.get_run(proven_run["integration"]["integration_run_id"])

        assert run["node_runs"]
        assert all(not node_run.get("invocation_count") for node_run in run["node_runs"]), run[
            "node_runs"
        ]
        deploy = server.deploy_node_run(proven_run["run_id"])
        detail = json.loads(deploy["output_detail"])
        assert "watchdog_confidence" not in detail
        assert detail["patched_copy"]["replaced_files"] == ["flaky-deploy.sh"]


class TestOneIntegrationRunPerFinding:
    """AC-003."""

    def test_a_restart_over_the_same_state_starts_no_second_run(self, server, proven_run):
        finding_path = proven_run["integration"]["finding_path"]
        runs_before = server.integration_runs()
        assert len(runs_before) >= 1

        server.restart()
        time.sleep(3)

        assert server.integration_runs() == runs_before
        rows = [row for row in server.integration_rows() if row[0] == finding_path]
        assert len(rows) == 1

    def test_a_failing_integration_run_is_not_retried(self, server):
        run_id = server.trigger(".artalized/pipelines/e2e-watchdog-schemaless.yaml")
        server.wait_terminal(run_id, "the recovering run to finish")
        integration = server.wait_integration(run_id)
        integration_run = server.wait_terminal(
            integration["integration_run_id"], "the refused integration run to finish"
        )

        time.sleep(3)

        assert integration_run["status"] == "failed"
        rows = [row for row in server.integration_rows() if row[0] == integration["finding_path"]]
        assert len(rows) == 1
        started = server.query(
            "SELECT COUNT(*) FROM runs WHERE trigger_source = 'watchdog_integration' "
            "AND trigger_metadata LIKE ?",
            (f"%{integration['finding_path']}%",),
        )
        assert started[0][0] == 1


# What the watchdog's incident says about each repair that is not proven, so a variant cannot pass
# by failing for an unrelated reason.
_UNPROVEN_DIAGNOSIS = {
    "still-broken": "patched re-run of node 'deploy' failed",
    "refused": "patched copy refused before re-run",
    "no-patch": "published no patched copy for node 'deploy'",
}


class TestUnprovenRecoveriesStartNothing:
    """AC-004."""

    @pytest.mark.parametrize("variant", sorted(_UNPROVEN_DIAGNOSIS))
    def test_an_unproven_repair_starts_no_integration_run(self, server, variant):
        rows_before = server.integration_rows()
        runs_before = server.integration_runs()

        run_id = server.trigger(f".artalized/pipelines/e2e-watchdog-{variant}.yaml")
        row = server.wait_terminal(run_id, f"the {variant} run to finish")
        server.wait_still_undecided(run_id)

        assert row["status"] == "failed"
        diagnosis = server.query(
            "SELECT suggested_fix FROM engine_incidents WHERE run_id = ?", (run_id,)
        )[0][0]
        assert _UNPROVEN_DIAGNOSIS[variant] in diagnosis
        assert server.integration_rows() == rows_before
        assert server.integration_runs() == runs_before

    def test_a_watchdog_without_an_integration_field_behaves_as_before(self, server):
        rows_before = server.integration_rows()
        runs_before = server.integration_runs()

        run_id = server.trigger(_REPAIR_PIPELINE)
        row = server.wait_terminal(run_id, "the repair-pipeline run to finish")
        server.wait_still_undecided(run_id)

        assert row["status"] == "completed"
        assert server.integration_rows() == rows_before
        assert server.integration_runs() == runs_before


class TestEscalationOfARefusedFinding:
    """AC-006: the refusal raises an incident, which is what an escalation consumer reads."""

    def test_a_refused_finding_fails_the_integration_run_and_raises_an_incident(self, server):
        run_id = server.trigger(".artalized/pipelines/e2e-watchdog-schemaless.yaml")
        recovering = server.wait_terminal(run_id, "the recovering run to finish")
        integration = server.wait_integration(run_id)
        integration_run = server.wait_terminal(
            integration["integration_run_id"], "the refused integration run to finish"
        )

        assert recovering["status"] == "completed"
        assert server.run_row(run_id) == recovering
        assert integration_run["status"] == "failed"
        incidents = server.query(
            "SELECT failure_reason, node_type, severity FROM engine_incidents WHERE run_id = ?",
            (integration["integration_run_id"],),
        )
        assert incidents, "the refused integration run raised no incident"
        failure_reason = incidents[0][0]
        assert _REFUSAL_MARKER in failure_reason


class TestOperatorOptIn:
    """AC-005."""

    @pytest.mark.parametrize("setting", [None, False], ids=["absent", "false"])
    def test_with_the_setting_off_nothing_starts_and_the_node_run_says_why(
        self, tmp_path_factory, setting
    ):
        servers = _start_server(
            tmp_path_factory.mktemp("wd-integration-off"), watchdog_integration=setting
        )
        off_server = next(servers)
        try:
            run_id = off_server.trigger(_INTEGRATION_PIPELINE)
            off_server.wait_terminal(run_id, "the recovering run to finish")
            integration = off_server.wait_integration(run_id)
            detail = json.loads(off_server.deploy_node_run(run_id)["output_detail"])
            finding = Path(detail["repair_finding"]["path"])

            assert integration["status"] == "not_started"
            assert integration["integration_run_id"] is None
            assert "watchdog_integration" in integration["reason"]
            assert integration["finding_path"] == str(finding)
            assert off_server.integration_runs() == []
            assert finding.is_file()
            before = finding.read_bytes()
            off_server.restart()
            time.sleep(3)
            assert finding.read_bytes() == before
            assert off_server.integration_runs() == []
        finally:
            servers.close()


class TestAnyRunOriginStartsTheIntegration:
    """AC-007: no UI client is attached in any of these."""

    def test_a_plain_websocket_client_acting_as_the_cli(self, server):
        before = set(server.integration_runs())

        run_id = server.trigger(_INTEGRATION_PIPELINE)
        server.wait_terminal(run_id, "the recovering run to finish")
        integration = server.wait_integration(run_id)

        assert integration["status"] == "started"
        assert set(server.integration_runs()) - before == {integration["integration_run_id"]}

    def test_a_server_originated_start(self, tmp_path_factory):
        servers = _start_server(
            tmp_path_factory.mktemp("wd-integration-autostart"),
            watchdog_integration=True,
            auto_start_pipeline="e2e-watchdog-proven",
        )
        auto_server = next(servers)
        try:
            config = ".artalized/pipelines/e2e-watchdog-proven.yaml"
            pipeline_id = auto_server.pipeline_id(config)
            run_id = _poll(
                lambda: (
                    rows[0][0]
                    if (
                        rows := auto_server.query(
                            "SELECT id FROM runs WHERE pipeline_id = ?", (pipeline_id,)
                        )
                    )
                    else None
                ),
                60,
                "the auto_start run the server created itself",
            )
            auto_server.wait_terminal(run_id, "the auto_start run to finish")
            integration = auto_server.wait_integration(run_id)

            assert integration["status"] == "started"
            assert auto_server.integration_runs() == [integration["integration_run_id"]]
        finally:
            servers.close()

    def test_an_add_on_authenticated_connection(self, tmp_path_factory):
        servers = _start_server(
            tmp_path_factory.mktemp("wd-integration-addon"),
            watchdog_integration=True,
            addon=True,
        )
        addon_server = next(servers)
        try:
            run_id = addon_server.trigger(
                _INTEGRATION_PIPELINE,
                auth={"type": "auth", "id_token": _ADDON_TOKEN, "client_kind": "addon"},
            )
            addon_server.wait_terminal(run_id, "the add-on triggered run to finish")
            integration_run_id = _poll(
                lambda: (
                    rows[0][3]
                    if (rows := addon_server.integration_rows()) and rows[0][1] == "started"
                    else None
                ),
                60,
                "the integration run for the add-on triggered run",
            )

            assert addon_server.integration_runs() == [integration_run_id]
            assert addon_server.run_row(integration_run_id)["trigger_source"] == (
                "watchdog_integration"
            )
        finally:
            servers.close()

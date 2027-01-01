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

"""End-to-end coverage for ``artalized run <name>`` (REQ-CLI-012).

Asserts AC-001 (trigger via ``trigger_pipeline``; unreachable server exits
non-zero with a clear error), AC-003 (the command blocks until the run reaches a
terminal state, exiting 0 for ``completed`` and non-zero for ``failed`` /
``cancelled``, while printing node-run progress and ignoring other runs' events),
AC-004 (an unknown name fails and lists the available pipelines, identically for
a direct name and an alias whose target is unregistered), and AC-006 (the name
resolves only against pipelines in the current project workspace). A malformed
project config fails fast before any server contact. REQ-CLI-020's three-tier
resolution is exercised end to end through the same surface: implicit bare
names, qualified ``<pack>:<pipeline>`` references, user-owned precedence,
cross-pack ambiguity, and the resolving-layer disclosure. AC-002 (real-time
stdout/stderr forwarding) is deferred pending REQ-SERVER-002 AC-008 and is not
exercised here.
"""

import argparse
import asyncio
import io
import json
import os
import threading
import time
from collections import deque
from collections.abc import Callable
from pathlib import Path

import pytest
import websockets

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ServerClient
from artalized_cli.commands import run as run_command
from artalized_cli.commands.run import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig, ProjectConfigError
from artalized_cli.run_attach import format_node_progress
from tests.fakes import FakeRunStateServer, FakeServerClient, RequestFailingClient

_WORKSPACE = Path("/workspace/project")


_PROJECT_ID = "proj-1"


def _projects_handler(project_id: str = _PROJECT_ID) -> dict:
    """Responder for the list_projects lookup the run command uses to resolve
    the project id (runs.cancel is project-scoped, REQ-CLI-014)."""
    return {
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {
                    "id": project_id,
                    "name": "project",
                    "workspace_path": str(_WORKSPACE.resolve()),
                }
            ],
        },
    }


def _subscription_handlers() -> dict:
    """Scripted responders for the run-state subscribe/unsubscribe handshake."""
    return {
        "runs.subscribe": lambda msg: {
            "type": "runs_subscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
        "runs.unsubscribe": lambda msg: {
            "type": "runs_unsubscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
        # Terminal states fetch the persisted run for the result / failure
        # block; default to a minimal run object (no result, no node runs).
        # Tests asserting block content override this responder.
        "runs.get": lambda msg: {
            "type": "run",
            "run": {"id": msg.get("run_id"), "node_runs": []},
        },
        **_projects_handler(),
    }


def _terminal_event(run_id: str, status: str, **extra: object) -> dict:
    return {
        "type": "run_state_changed",
        "run_id": run_id,
        "status": status,
        **extra,
    }


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _pipeline_entry(name: str, pipeline_id: str) -> dict:
    """A user-owned pipeline record (registered from `.artalized/pipelines/`)."""
    return {
        "id": pipeline_id,
        "name": name,
        "workspace_path": str(_WORKSPACE),
        "pipeline_config": f".artalized/pipelines/{name}.yaml",
    }


def _pack_pipeline_entry(pack: str, name: str, pipeline_id: str) -> dict:
    """A pack-supplied pipeline record (registered from a pack, REQ-CLI-020)."""
    return {
        "id": pipeline_id,
        "name": name,
        "workspace_path": str(_WORKSPACE),
        "pipeline_config": f"{pack}:pipelines/{name}.yaml",
    }


def _listing_client(pipelines: list[dict], run_id: str = "run-1") -> FakeServerClient:
    """A client whose workspace holds `pipelines` and completes any triggered run."""
    return FakeServerClient(
        {
            "list_pipelines": lambda _msg: {
                "type": "pipelines_list",
                "pipelines": pipelines,
            },
            "trigger_pipeline": lambda msg: {
                "type": "pipeline_triggered",
                "pipeline_id": msg["pipeline_id"],
                "run_id": run_id,
            },
            **_subscription_handlers(),
        },
        pushed_events=[_terminal_event(run_id, "completed")],
    )


def _triggered_pipeline_id(client: FakeServerClient) -> str | None:
    triggers = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
    return triggers[0]["pipeline_id"] if triggers else None


def _run(
    argv: list[str],
    client: FakeServerClient,
    project_config: ProjectConfig,
    *,
    workspace_root: Path | None = _WORKSPACE,
    stdin_reader=None,
    signal_installer=None,
) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = run_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        project_config_loader=lambda: project_config,
        workspace_root=workspace_root,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


def _noop_signal_installer(_event):
    """Signal installer seam that arms nothing (no cancellation in the test)."""
    return lambda: None


def _immediate_signal_installer(event):
    """Signal installer seam that fires the cancellation event immediately,
    modelling a SIGINT/SIGTERM received while the command blocks (AC-004)."""
    event.set()
    return lambda: None


class TestAliasResolutionAndTrigger:
    """AC-001: alias resolves before trigger; resolved name is printed."""

    def test_alias_resolves_prints_and_triggers(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [
                        _pipeline_entry("team.git.commit", "pid-1"),
                    ],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-99",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-99", "completed")],
        )
        project_config = ProjectConfig(aliases={"commit": "team.git.commit"})

        rc, out, err = _run(["run", "commit"], client, project_config)

        assert rc == EXIT_OK
        assert err == ""
        # Resolved full pipeline name printed at invocation time.
        assert "resolved commit -> team.git.commit" in out
        assert "run-99" in out
        # The trigger uses the resolved pipeline's id, never the raw alias.
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
        assert len(trigger) == 1
        assert trigger[0]["pipeline_id"] == "pid-1"
        # REQ-CLI-018 AC-002: every terminal-triggered run carries ambient
        # invocation context (at minimum the caller's cwd).
        assert "cwd" in trigger[0]["invocation_context"]
        # AC-003: the command subscribes at *run* scope (the tier that emits
        # node events and replays current state) using the triggered run id,
        # never the pipeline id — pipeline scope would miss node progress and
        # race a fast run to the long timeout (bug-001 / bug-002).
        subscribe = [r for r in client.sent_requests if r["type"] == "runs.subscribe"]
        assert subscribe == [{"type": "runs.subscribe", "scope": "run", "scope_id": "run-99"}]

    def test_free_text_maps_to_external_text_input(self) -> None:
        # REQ-CLI-018 AC-005: `ai commit "extra wording"` forwards the text as
        # the pipeline's external text input (message_wording for git-commit).
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("team.git.commit", "pid-1")],
                },
                "pipeline.scan_inputs": lambda _msg: {
                    "type": "pipeline.scan_inputs",
                    "pipeline_id": "pid-1",
                    "descriptors": [
                        {
                            "input_id": "message_wording",
                            "label": "Optional wording",
                            "type": "text",
                            "source": "external",
                            "dynamic": False,
                            "required": False,
                        }
                    ],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-42",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-42", "completed")],
        )
        project_config = ProjectConfig(aliases={"commit": "team.git.commit"})

        rc, out, err = _run(["run", "commit", "extra", "wording"], client, project_config)

        assert rc == EXIT_OK
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]
        assert trigger["inputs"] == {"message_wording": "extra wording"}

    def test_trigger_rejected_when_invocation_cwd_unresolved(self) -> None:
        # AC-004: the server rejects a cwd under no registered workspace; the
        # CLI surfaces the structured error and exits non-zero.
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda _msg: {
                    "type": "error",
                    "code": "invocation_context_unresolved",
                    "message": "invocation cwd is under no registered workspace root",
                },
                **_subscription_handlers(),
            },
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_INPUT
        assert "invocation_context_unresolved" in err

    def test_direct_name_passes_through(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-7",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-7", "completed")],
        )
        project_config = ProjectConfig(aliases={"commit": "team.git.commit"})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "resolved development -> development" in out


class TestUnregisteredTarget:
    """AC-004: an unknown pipeline name fails and lists available pipelines."""

    def test_alias_to_unregistered_pipeline_lists_available(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
            }
        )
        project_config = ProjectConfig(aliases={"commit": "team.git.commit"})

        rc, out, err = _run(["run", "commit"], client, project_config)

        assert rc == EXIT_INPUT
        assert "team.git.commit" in err
        assert "available pipelines: development" in err
        # No trigger was attempted for an unresolved target.
        assert all(r["type"] != "trigger_pipeline" for r in client.sent_requests)

    def test_direct_unregistered_name_same_error(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
            }
        )
        project_config = ProjectConfig(aliases={"commit": "team.git.commit"})

        # Triggering "team.git.commit" directly produces the identical error
        # and exit code as triggering it via the alias.
        rc, out, err = _run(["run", "team.git.commit"], client, project_config)

        assert rc == EXIT_INPUT
        assert "team.git.commit" in err
        assert "available pipelines: development" in err


def _name_honouring_listing(pipelines: list[dict]) -> Callable[[dict], dict]:
    """A `list_pipelines` responder that applies the optional `name` filter."""

    def respond(msg: dict) -> dict:
        name = msg.get("name")
        return {
            "type": "pipelines_list",
            "pipelines": [p for p in pipelines if name is None or p["name"] == name],
        }

    return respond


class TestNameScopedLookup:
    """REQ-PIPELINE-107 bug-013: the launch lookup asks for one name only."""

    def test_lookup_requests_only_the_typed_pipeline_name(self) -> None:
        client = _listing_client([_pack_pipeline_entry("sample-pack", "git-commit", "pid-pack")])
        project_config = ProjectConfig(aliases={"c": "sample-pack:git-commit"})

        rc, _out, _err = _run(["run", "c"], client, project_config)

        assert rc == EXIT_OK
        lookups = [r for r in client.sent_requests if r["type"] == "list_pipelines"]
        assert lookups == [{"type": "list_pipelines", "name": "git-commit"}]

    def test_not_found_lists_available_pipelines_from_an_unscoped_listing(self) -> None:
        client = FakeServerClient(
            {"list_pipelines": _name_honouring_listing([_pipeline_entry("development", "pid-2")])}
        )

        rc, _out, err = _run(["run", "missing"], client, ProjectConfig())

        assert rc == EXIT_INPUT
        assert "error[pipeline_not_found]" in err
        assert "available pipelines: development" in err

    def test_lookup_waits_long_enough_for_the_server_to_generate_a_generated_pack(self) -> None:
        """The first lookup after a pack pin or config change waits while the server generates the pack."""
        from artalized_cli.commands.run import PIPELINE_LOOKUP_TIMEOUT_SECONDS

        client = _listing_client([_pack_pipeline_entry("sample-pack", "git-commit", "pid-pack")])

        rc, _out, _err = _run(["run", "sample-pack:git-commit"], client, ProjectConfig())

        assert rc == EXIT_OK
        assert ("list_pipelines", PIPELINE_LOOKUP_TIMEOUT_SECONDS) in client.request_timeouts
        assert PIPELINE_LOOKUP_TIMEOUT_SECONDS >= 60

    def test_lookup_timeout_names_what_timed_out(self) -> None:
        client = RequestFailingClient({}, failing_type="list_pipelines", error=TimeoutError())

        rc, _out, err = _run(["run", "deep-audit-target"], client, ProjectConfig())

        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err
        assert "pipeline lookup for 'deep-audit-target' (list_pipelines)" in err


class TestTriggerTimeout:
    """The server derives the entry plan and runs the probe before it answers a trigger."""

    def test_trigger_waits_long_enough_for_the_server_to_derive_the_start(self) -> None:
        from artalized_cli.commands.run import TRIGGER_REQUEST_TIMEOUT_SECONDS

        client = _listing_client([_pipeline_entry("deep-audit-target", "pid-1")])

        rc, _out, err = _run(["run", "deep-audit-target"], client, ProjectConfig())

        assert rc == EXIT_OK, err
        assert ("trigger_pipeline", TRIGGER_REQUEST_TIMEOUT_SECONDS) in client.request_timeouts
        assert TRIGGER_REQUEST_TIMEOUT_SECONDS >= 60

    def test_trigger_timeout_reports_the_wait_and_warns_the_run_may_exist(self) -> None:
        from artalized_cli.commands.run import TRIGGER_REQUEST_TIMEOUT_SECONDS

        client = RequestFailingClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("deep-audit-target", "pid-1")],
                },
            },
            failing_type="trigger_pipeline",
            error=TimeoutError(),
        )

        rc, _out, err = _run(["run", "deep-audit-target"], client, ProjectConfig())

        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err
        assert f"within {TRIGGER_REQUEST_TIMEOUT_SECONDS:.0f}s" in err
        assert "within 5s" not in err
        assert "may still have created the run" in err
        assert "artalized runs list" in err


class TestPerRunAuditRemoved:
    """REQ-PIPELINE-152 AC-005: `artalized run` no longer launches a per-run audit."""

    @pytest.mark.parametrize("flags", [("--audit", "all"), ("--audit-sample", "2")])
    def test_audit_options_are_rejected_by_the_parser(
        self, flags: tuple[str, str], capsys: pytest.CaptureFixture[str]
    ) -> None:
        with pytest.raises(SystemExit) as exit_info:
            _parse_argv(["run", "deep-audit-target", *flags])

        assert exit_info.value.code == 2
        assert f"unrecognized arguments: {flags[0]}" in capsys.readouterr().err

    def test_a_run_sends_no_audit_field(self) -> None:
        client = _listing_client([_pipeline_entry("deep-audit-target", "pid-1")])

        _run(["run", "deep-audit-target"], client, ProjectConfig())

        triggers = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
        assert len(triggers) == 1
        assert "audit" not in triggers[0]


class TestQualifiedAndImplicitResolution:
    """REQ-CLI-020: the three-tier pipeline-name resolution contract."""

    def test_bare_pack_name_resolves_with_no_alias_configured(self) -> None:
        # AC-002: installing a pack is enough -- no `aliases` entry required.
        client = _listing_client([_pack_pipeline_entry("sample-pack", "git-commit", "pid-pack")])

        rc, out, err = _run(["run", "git-commit"], client, ProjectConfig(aliases={}))

        assert rc == EXIT_OK
        assert _triggered_pipeline_id(client) == "pid-pack"
        # AC-006: the resolving layer is disclosed alongside the reference.
        assert "resolved git-commit -> sample-pack:git-commit (pack sample-pack)" in out

    def test_qualified_reference_reaches_a_shadowed_pack_pipeline(self) -> None:
        # AC-001/AC-004: the qualified form addresses the pack's pipeline even
        # though a user-owned pipeline of the same name shadows the bare name.
        pipelines = [
            _pipeline_entry("deploy", "pid-user"),
            _pack_pipeline_entry("sample-pack", "deploy", "pid-pack"),
        ]

        rc, out, err = _run(
            ["run", "sample-pack:deploy"],
            _listing_client(pipelines),
            ProjectConfig(aliases={}),
        )

        assert rc == EXIT_OK
        assert "resolved sample-pack:deploy -> sample-pack:deploy (pack sample-pack)" in out

    def test_bare_name_prefers_the_user_owned_pipeline(self) -> None:
        # AC-004: precedence is single-directional and does not error.
        pipelines = [
            _pack_pipeline_entry("sample-pack", "deploy", "pid-pack"),
            _pipeline_entry("deploy", "pid-user"),
        ]
        client = _listing_client(pipelines)

        rc, out, err = _run(["run", "deploy"], client, ProjectConfig(aliases={}))

        assert rc == EXIT_OK
        assert _triggered_pipeline_id(client) == "pid-user"
        assert "resolved deploy -> deploy (user-owned)" in out

    def test_cross_pack_collision_fails_fast_without_triggering(self) -> None:
        # AC-003: replaces the previous first-match-wins list-order lookup.
        pipelines = [
            _pack_pipeline_entry("beta", "deploy", "pid-b"),
            _pack_pipeline_entry("alpha", "deploy", "pid-a"),
        ]
        client = _listing_client(pipelines)

        rc, out, err = _run(["run", "deploy"], client, ProjectConfig(aliases={}))

        assert rc == EXIT_INPUT
        assert "error[ambiguous_pipeline_name]" in err
        assert "alpha:deploy" in err and "beta:deploy" in err
        assert _triggered_pipeline_id(client) is None

    @pytest.mark.parametrize("reference", ["a:b:c", ":deploy", "sample-pack:"])
    def test_malformed_reference_fails_before_server_contact(self, reference: str) -> None:
        # AC-001: the grammar is checkable offline, so it is rejected fail-fast.
        client = FakeServerClient({})

        rc, out, err = _run(["run", reference], client, ProjectConfig(aliases={}))

        assert rc == EXIT_INPUT
        assert "error[invalid_pipeline_reference]" in err
        assert "'<pipeline>' or '<pack>:<pipeline>'" in err
        assert client.sent_requests == []

    def test_alias_to_a_qualified_reference_reports_the_alias_layer(self) -> None:
        # AC-005/AC-006: `ai c` runs the pack pipeline and says an alias did it.
        client = _listing_client([_pack_pipeline_entry("sample-pack", "git-commit", "pid-pack")])
        project_config = ProjectConfig(aliases={"c": "sample-pack:git-commit"})

        rc, out, err = _run(["run", "c"], client, project_config)

        assert rc == EXIT_OK
        assert _triggered_pipeline_id(client) == "pid-pack"
        assert "resolved c -> sample-pack:git-commit (project alias)" in out

    def test_alias_never_chains_to_another_alias(self) -> None:
        # AC-005: `first` -> `second` is resolved once; `second` is then looked
        # up as a pipeline name, not as an alias, so nothing resolves.
        client = _listing_client([_pipeline_entry("real", "pid-real")])
        project_config = ProjectConfig(aliases={"first": "second", "second": "real"})

        rc, out, err = _run(["run", "first"], client, project_config)

        assert rc == EXIT_INPUT
        assert "error[pipeline_not_found]" in err
        assert "'second'" in err
        assert _triggered_pipeline_id(client) is None

    def test_not_found_error_lists_qualified_references(self) -> None:
        client = _listing_client(
            [
                _pack_pipeline_entry("sample-pack", "git-commit", "pid-pack"),
                _pipeline_entry("development", "pid-user"),
            ]
        )

        rc, out, err = _run(["run", "missing"], client, ProjectConfig(aliases={}))

        assert rc == EXIT_INPUT
        assert "available pipelines: development, sample-pack:git-commit" in err


class TestFailFastConfig:
    """Malformed project config fails fast before any server contact."""

    def test_config_error_fails_before_server_contact(self) -> None:
        client = FakeServerClient({})

        def _bad_loader() -> ProjectConfig:
            raise ProjectConfigError(
                "reserved_alias",
                "alias 'run' shadows a built-in CLI command",
            )

        args = _parse_argv(["run", "run"])
        stdout = io.StringIO()
        stderr = io.StringIO()
        rc = run_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65535"),
            client_factory=_factory_for(client),
            project_config_loader=_bad_loader,
            workspace_root=_WORKSPACE,
            stdout=stdout,
            stderr=stderr,
        )

        assert rc == EXIT_INPUT
        assert "error[reserved_alias]" in stderr.getvalue()
        # Fail-fast: no request crossed the wire.
        assert client.sent_requests == []


class TestBlockUntilTerminalState:
    """AC-003: the command blocks until terminal state; exit code reflects it."""

    def _client(self, run_id: str, events: list[dict]) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": run_id,
                },
                **_subscription_handlers(),
            },
            pushed_events=events,
        )

    def test_completed_run_exits_zero(self) -> None:
        client = self._client("run-c", [_terminal_event("run-c", "completed")])
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "run run-c completed" in out
        # The subscription is torn down on exit.
        assert any(r["type"] == "runs.unsubscribe" for r in client.sent_requests)

    def test_failed_run_exits_nonzero_with_reason(self) -> None:
        client = self._client(
            "run-f",
            [_terminal_event("run-f", "failed", failure_reason="node boom")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "run run-f failed (node boom)" in out

    def test_a_sandbox_startup_refusal_reaches_the_caller_with_its_full_remedy(self) -> None:
        reason = (
            "Pipeline cannot start \u2014 the extension sandbox is unavailable:\n"
            "  - The extension sandbox is unusable on this host, so pipelines cannot run yet.\n"
            "Install bubblewrap:\n  sudo apt install bubblewrap\n"
            "Re-check with: artalized doctor"
        )
        client = self._client("run-s", [_terminal_event("run-s", "failed", failure_reason=reason)])
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "extension sandbox is unavailable" in out
        assert "sudo apt install bubblewrap" in out
        assert "artalized doctor" in out

    def test_incomplete_run_exits_nonzero_with_node_and_reason(self) -> None:
        # REQ-PIPELINE-112: the run's deciding node reported a failing verdict.
        client = self._client(
            "run-i",
            [_terminal_event("run-i", "incomplete", failure_reason="gate: open-feedback")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "run run-i incomplete (gate: open-feedback)" in out

    def test_a_run_a_node_ended_prints_the_message_the_node_declared(self) -> None:
        # REQ-PIPELINE-126 AC-004: the message travels on the run-state frame and
        # the CLI prints it for a run that completed, which has no failure reason.
        client = self._client(
            "run-e",
            [
                _terminal_event(
                    "run-e",
                    "completed",
                    end_status="completed",
                    end_message="No open requirements -- nothing to plan.",
                )
            ],
        )

        rc, out, _err = _run(["run", "development"], client, ProjectConfig(aliases={}))

        assert rc == EXIT_OK
        assert "run run-e completed (No open requirements -- nothing to plan.)" in out

    def test_a_message_of_several_lines_is_printed_below_the_status(self) -> None:
        client = self._client(
            "run-e",
            [_terminal_event("run-e", "completed", end_message="fixed 1 of 2\n  [fixed] a")],
        )

        _rc, out, _err = _run(["run", "development"], client, ProjectConfig(aliases={}))

        assert "run run-e completed\n\nfixed 1 of 2\n  [fixed] a\n" in out

    def test_cancelled_run_exits_nonzero(self) -> None:
        client = self._client("run-x", [_terminal_event("run-x", "cancelled")])
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "run run-x cancelled" in out

    def test_blocks_through_intermediate_events(self) -> None:
        # Node-run transitions and a non-terminal run_state precede the
        # terminal event; the command must consume them all and print node
        # progress before returning at the terminal state.
        client = self._client(
            "run-p",
            [
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-p",
                    "node_name": "build",
                    "status": "running",
                },
                _terminal_event("run-p", "running"),
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-p",
                    "node_name": "build",
                    "status": "completed",
                },
                _terminal_event("run-p", "completed"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "build: running" in out
        assert "build: completed" in out
        assert "run run-p completed" in out

    def test_prints_the_agent_watchdog_attempt_counter_while_a_node_recovers(self) -> None:
        # REQ-UI-114 AC-006: a recovering node shows its attempt counter, read
        # from the frame's public `recovery` object, until its terminal state.
        def recovering(attempt: int) -> dict:
            return {
                "type": "node_run_state_changed",
                "run_id": "run-w",
                "node_name": "build",
                "status": "recovering",
                "recovery": {"attempt": attempt, "max_attempts": 2, "binding": "skill"},
            }

        client = self._client(
            "run-w",
            [
                recovering(1),
                recovering(2),
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-w",
                    "node_name": "build",
                    "status": "failed",
                    "recovery": {"attempt": 2, "max_attempts": 2, "binding": "skill"},
                },
                _terminal_event("run-w", "failed", failure_reason="node build"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "  build: recovering (attempt 1 of 2, skill)\n" in out
        assert "  build: recovering (attempt 2 of 2, skill)\n" in out
        assert "  build: failed\n" in out

    def test_step_that_needs_an_answer_reads_waiting_for_you(self) -> None:
        frame = {"node_name": "approve", "status": "hitl_needed"}

        assert format_node_progress(frame) == "  approve: waiting for you"

    def test_recovering_frame_without_a_counter_prints_the_bare_status(self) -> None:
        # A server predating the `recovery` object still yields a readable line.
        client = self._client(
            "run-o",
            [
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-o",
                    "node_name": "build",
                    "status": "recovering",
                },
                _terminal_event("run-o", "completed"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "  build: recovering\n" in out

    def test_prints_progress_for_a_node_inside_a_subpipeline(self) -> None:
        # REQ-PIPELINE-030 AC-010 / bug-016: `node_run_state_changed` frames
        # carry `variable_scope`, and every frame of the run is broadcast. The
        # CLI addresses the node run BY ID — it prints one progress line per
        # transition of the run — so it must NOT apply the boundary predicate:
        # work executing inside a subpipeline is work of this run, and dropping
        # those frames leaves `artalized run` silent while the sub-run executes.
        client = self._client(
            "run-sub",
            [
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-sub",
                    "node_run_id": "nr-parent",
                    "node_name": "sub_check",
                    "status": "running",
                    "variable_scope": "run-sub",
                },
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-sub",
                    "node_run_id": "nr-inner",
                    "node_name": "check",
                    "status": "running",
                    "variable_scope": "run-sub/sub_check",
                },
                {
                    "type": "node_run_state_changed",
                    "run_id": "run-sub",
                    "node_run_id": "nr-inner",
                    "node_name": "check",
                    "status": "completed",
                    "variable_scope": "run-sub/sub_check",
                },
                _terminal_event("run-sub", "completed"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "sub_check: running" in out
        assert "check: running" in out
        assert "check: completed" in out
        assert "run run-sub completed" in out

    def test_ignores_events_for_other_runs(self) -> None:
        # A concurrent run's events on the same pipeline subscription must not
        # terminate the wait for our run.
        client = self._client(
            "run-mine",
            [
                _terminal_event("run-other", "failed"),
                _terminal_event("run-mine", "completed"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "run run-mine completed" in out
        assert "run-other" not in out


class TestScopeAwareContract:
    """Guards the real server's push contract via a scope-modelling fake.

    These tests use ``FakeRunStateServer``, which reproduces the server's
    subscription-scope routing, change detection, and subscribe-time replay.
    They fail if the CLI reverts to pipeline-scope subscription (node progress
    becomes dead code, bug-001) or relies on a state *change* after subscribe
    for a run that is already terminal (the trigger-then-subscribe race that
    blocks to the long timeout, bug-002).
    """

    def _scoped_client(self, run_id: str, server: FakeRunStateServer) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": run_id,
                },
                "runs.get": lambda msg: {
                    "type": "run",
                    "run": {"id": msg.get("run_id"), "node_runs": []},
                },
                **_projects_handler(),
            },
            run_state_server=server,
        )

    def test_node_progress_is_live_under_run_scope(self) -> None:
        # bug-001: node_run_state_changed only reaches run-scope subscribers.
        # With the run-scope subscription the CLI must print node progress and
        # then exit on the terminal run state.
        server = FakeRunStateServer(
            run_id="run-live",
            pipeline_id="pid-2",
            initial_run_status="pending",
            timeline=[
                {"run_status": "running"},
                {"node": {"node_run_id": "nr-1", "node_name": "build", "status": "running"}},
                {"node": {"node_run_id": "nr-1", "node_name": "build", "status": "completed"}},
                {"run_status": "completed"},
            ],
        )
        client = self._scoped_client("run-live", server)
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "build: running" in out
        assert "build: completed" in out
        assert "run run-live completed" in out
        # The subscription tier is run scope using the run id.
        subscribe = [r for r in client.sent_requests if r["type"] == "runs.subscribe"]
        assert subscribe == [{"type": "runs.subscribe", "scope": "run", "scope_id": "run-live"}]

    def test_fast_run_terminal_before_subscribe_is_replayed(self) -> None:
        # bug-002: the run reaches terminal *before* subscribe; there is no
        # further change to detect. Only the subscribe-time replay reports the
        # terminal status, so the command returns instead of blocking to the
        # long event timeout.
        server = FakeRunStateServer(
            run_id="run-fast",
            pipeline_id="pid-2",
            initial_run_status="completed",
            initial_node_states=[
                {"node_run_id": "nr-1", "node_name": "build", "status": "completed"},
            ],
            timeline=[],
        )
        client = self._scoped_client("run-fast", server)
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "run run-fast completed" in out
        assert any(r["type"] == "runs.unsubscribe" for r in client.sent_requests)

    def test_terminal_event_in_gap_is_not_dropped(self) -> None:
        # bug-003: the terminal run_state_changed is pushed after the CLI has
        # consumed an intermediate event and before its next wait_for registers
        # a waiter. The FakeRunStateServer applies its whole timeline during the
        # subscribe handshake, which the CLI wraps in buffer_events, so the
        # terminal event is buffered through the gap rather than dropped. The
        # command must still report the terminal status and exit, and nothing
        # must have leaked to the drop path.
        server = FakeRunStateServer(
            run_id="run-gap",
            pipeline_id="pid-2",
            initial_run_status="pending",
            timeline=[
                {"run_status": "running"},
                {"node": {"node_run_id": "nr-1", "node_name": "build", "status": "running"}},
                {"run_status": "completed"},
            ],
        )
        client = self._scoped_client("run-gap", server)
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        assert "run run-gap completed" in out
        # No run event was lost to the drop window — the production buffer held
        # every frame pushed across the consume loop's gaps.
        assert client.dropped_events == []

    def test_fake_drops_events_pushed_without_active_buffer(self) -> None:
        # Fidelity guard: the fake faithfully models the real client's drop
        # window. An event pushed while no buffer_events block is active is
        # dropped (recorded), proving the test fake genuinely exercises the
        # production gap rather than masking it behind a persistent queue.
        server = FakeRunStateServer(
            run_id="run-drop",
            pipeline_id="pid-2",
            initial_run_status="completed",
        )
        client = self._scoped_client("run-drop", server)

        # Subscribe without an active buffer (the CLI always buffers; this
        # bypasses the command to probe the fake directly).
        client._run_state_server.handle_request(  # type: ignore[union-attr]
            {"type": "runs.subscribe", "scope": "run", "scope_id": "run-drop"}
        )

        assert client._event_buffer == deque()
        assert any(e.get("type") == "run_state_changed" for e in client.dropped_events)

    def test_fast_run_failed_replays_reason(self) -> None:
        server = FakeRunStateServer(
            run_id="run-boom",
            pipeline_id="pid-2",
            initial_run_status="failed",
            initial_failure_reason="node boom",
        )
        client = self._scoped_client("run-boom", server)
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "run run-boom failed (node boom)" in out


class TestUnreachableServer:
    """AC-001: an unreachable server exits non-zero with a clear error."""

    def test_connection_failure_exits_nonzero(self) -> None:
        class _UnreachableClient(FakeServerClient):
            async def connect(self, timeout: float = 5.0) -> None:
                from artalized_cli.client import ConnectionStatus

                self._status = ConnectionStatus.ERROR

            @property
            def error_message(self) -> str | None:
                return "connection refused"

        client = _UnreachableClient({})
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_RUNTIME
        assert "error[connection_failed]" in err
        assert "connection refused" in err
        assert "artalized-server" in err
        assert "artalized doctor" in err
        # No request crossed the wire — the connect gate short-circuited.
        assert client.sent_requests == []


class TestWorkspaceScoping:
    """AC-006: name resolves against the cwd's project workspace only."""

    def test_pipeline_in_other_workspace_is_not_resolved(self) -> None:
        other = {
            "id": "pid-other",
            "name": "development",
            "workspace_path": "/some/other/project",
            "pipeline_config": ".artalized/pipelines/development.yaml",
        }
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [other],
                },
            }
        )
        project_config = ProjectConfig(aliases={})

        # cwd workspace is _WORKSPACE; the only registered pipeline lives in a
        # different workspace, so it is filtered out and resolution fails.
        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_INPUT
        assert "is not registered" in err
        # Filtered list is empty -> the not-found listing says none registered.
        assert "(none registered)" in err
        assert all(r["type"] != "trigger_pipeline" for r in client.sent_requests)

    def test_pipeline_in_current_workspace_resolves(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [
                        _pipeline_entry("development", "pid-2"),
                        {
                            "id": "pid-other",
                            "name": "elsewhere",
                            "workspace_path": "/some/other/project",
                            "pipeline_config": "x.yaml",
                        },
                    ],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-w",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-w", "completed")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(["run", "development"], client, project_config)

        assert rc == EXIT_OK
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
        assert len(trigger) == 1
        assert trigger[0]["pipeline_id"] == "pid-2"
        assert "cwd" in trigger[0]["invocation_context"]

    def test_ai_from_worktree_resolves_owning_workspace_pipeline(self) -> None:
        """bug-001: ``ai <name>`` from a child worktree finds the pipeline
        registered under the owning workspace, not the worktree's stale local
        ``.artalized/``.

        A ``git worktree`` checkout carries its own tracked ``.artalized/`` copy,
        so the caller's local root is the worktree (``_WORKSPACE/.worktrees/x``),
        which differs from the registered owning workspace (``_WORKSPACE``). The
        pre-fix exact-match filter found nothing here (``(none registered)``);
        the fixed longest-prefix resolution maps the worktree back to its owner.
        """
        worktree_root = _WORKSPACE / ".worktrees" / "feature-x"
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-owner")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-wt",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-wt", "completed")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            workspace_root=worktree_root,
        )

        assert rc == EXIT_OK, err
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
        assert len(trigger) == 1
        assert trigger[0]["pipeline_id"] == "pid-owner"

    def test_runs_cancel_from_worktree_resolves_owning_project(self) -> None:
        """bug-001: ``runs.cancel`` from a child worktree is armed with the
        owning workspace's project id (resolved by longest-prefix), so
        cancellation is not silently disabled from a worktree."""
        worktree_root = _WORKSPACE / ".worktrees" / "feature-x"
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-owner")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-wt-cancel",
                },
                "runs.cancel": lambda msg: {
                    "type": "runs.cancel_ok",
                    "run_id": msg["run_id"],
                    "status": "cancelled",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_hitl_pending_event("run-wt-cancel", "nr-c")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            workspace_root=worktree_root,
            signal_installer=_immediate_signal_installer,
        )

        assert rc == EXIT_RUNTIME
        cancel = [r for r in client.sent_requests if r["type"] == "runs.cancel"]
        # The owning workspace's project id (not "") is resolved from a worktree.
        assert cancel == [
            {
                "type": "runs.cancel",
                "run_id": "run-wt-cancel",
                "project_id": _PROJECT_ID,
            }
        ]

    def test_detached_worktree_resolves_via_repo_root(self, monkeypatch) -> None:
        """bug-001: a worktree living *outside* its owner's directory tree still
        resolves via the ``repo_root`` fact, where a prefix match on the local
        root cannot succeed."""
        detached_worktree = Path("/tmp/detached-worktree")
        # The client sends only normalized facts; repo_root points back at the
        # owning main checkout (_WORKSPACE), which is where the pipeline is
        # registered — even though the worktree itself is not under it.
        monkeypatch.setattr(
            run_command,
            "gather_invocation_context",
            lambda: {
                "cwd": str(detached_worktree),
                "branch": "feature-x",
                "worktree": str(detached_worktree),
                "repo_root": str(_WORKSPACE.resolve()),
            },
        )
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-owner")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-detached",
                },
                **_subscription_handlers(),
            },
            pushed_events=[_terminal_event("run-detached", "completed")],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            workspace_root=detached_worktree,
        )

        assert rc == EXIT_OK, err
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]
        assert len(trigger) == 1
        assert trigger[0]["pipeline_id"] == "pid-owner"

    def test_cwd_outside_any_workspace_fails_fast(self, monkeypatch) -> None:
        # A cwd with no enclosing .artalized/ project resolves to None; inside a
        # git repository (this test runs in one) the command must fail once the
        # server has not named a project for it either. Outside git the home project is the
        # fallback (test_run_home_fallback.py). workspace_root is left unset so
        # run() takes the auto-resolution path under test.
        monkeypatch.setattr(run_command, "default_workspace_root", lambda: None)
        monkeypatch.setattr(
            run_command,
            "gather_invocation_context",
            lambda: {
                "cwd": "/repo/subdir",
                "branch": "main",
                "worktree": "/repo",
                "repo_root": "/repo",
            },
        )
        client = FakeServerClient({})
        project_config = ProjectConfig(aliases={})

        args = _parse_argv(["run", "development"])
        stdout = io.StringIO()
        stderr = io.StringIO()
        rc = run_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65535"),
            client_factory=_factory_for(client),
            project_config_loader=lambda: project_config,
            stdout=stdout,
            stderr=stderr,
        )

        assert rc == EXIT_INPUT
        assert "error[no_project]" in stderr.getvalue()
        assert "no Artalized project at" in stderr.getvalue()
        # Only the server's registrations were asked for.
        assert [r["type"] for r in client.sent_requests] == ["list_projects"]


def _hitl_pending_event(run_id: str, node_run_id: str, **extra: object) -> dict:
    return {
        "type": "hitl.pending",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "node_label": "Approve step",
        "turn_index": 0,
        **extra,
    }


def _chunk(run_id: str, node_run_id: str, content: str, index: int, final: bool) -> dict:
    return {
        "type": "hitl.get_chunk",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "index": index,
        "content": content,
        "turn_index": 0,
        "final": final,
    }


class TestHitlInteraction:
    """AC-001/002/003/005: surface HITL prompts and respond over stdin."""

    def _hitl_client(
        self,
        run_id: str,
        node_run_id: str,
        pushed_events: list[dict],
        *,
        chunk_responder=None,
    ) -> FakeServerClient:
        responder = chunk_responder or (
            lambda msg: _chunk(run_id, node_run_id, "Approve this step?", 0, True)
        )
        return FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": run_id,
                },
                "hitl.get": responder,
                "hitl.respond.message": lambda msg: {
                    "type": "hitl.respond.message_ok",
                    "run_id": msg["run_id"],
                    "node_run_id": msg["node_run_id"],
                },
                "hitl.respond.accept": lambda msg: {
                    "type": "hitl.respond.accept_ok",
                    "run_id": msg["run_id"],
                    "node_run_id": msg["node_run_id"],
                },
                **_subscription_handlers(),
            },
            pushed_events=pushed_events,
        )

    def test_prompt_printed_and_response_submitted(self) -> None:
        # AC-001/AC-002: a pending prompt is printed and the stdin line is sent
        # as hitl.respond.message then finalised with hitl.respond.accept.
        client = self._hitl_client(
            "run-h",
            "nr-h",
            pushed_events=[
                _hitl_pending_event("run-h", "nr-h"),
                _terminal_event("run-h", "completed"),
            ],
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            stdin_reader=lambda: "yes, proceed",
            signal_installer=_noop_signal_installer,
        )

        assert rc == EXIT_OK
        assert "Approve this step?" in out
        assert "run run-h completed" in out

        message = [r for r in client.sent_requests if r["type"] == "hitl.respond.message"]
        accept = [r for r in client.sent_requests if r["type"] == "hitl.respond.accept"]
        assert message == [
            {
                "type": "hitl.respond.message",
                "run_id": "run-h",
                "node_run_id": "nr-h",
                "turn_index": 0,
                "response": "yes, proceed",
            }
        ]
        assert accept == [
            {
                "type": "hitl.respond.accept",
                "run_id": "run-h",
                "node_run_id": "nr-h",
                "turn_index": 0,
            }
        ]

    def test_a_turn_labelled_with_its_own_prompt_prints_it_once(self) -> None:
        # The server labels an interactive script's turn with the prompt itself.
        client = self._hitl_client(
            "run-h",
            "nr-h",
            pushed_events=[
                _hitl_pending_event("run-h", "nr-h", node_label="Approve this step?"),
                _terminal_event("run-h", "completed"),
            ],
        )

        _rc, out, _err = _run(
            ["run", "development"],
            client,
            ProjectConfig(aliases={}),
            stdin_reader=lambda: "yes",
            signal_installer=_noop_signal_installer,
        )

        assert out.count("Approve this step?") == 1

    def test_multi_chunk_prompt_reassembled_in_index_order(self) -> None:
        # AC-001: the prompt is reassembled from hitl.get_chunk frames in index
        # order. The first chunk is the hitl.get reply; the rest are buffered.
        client = self._hitl_client(
            "run-mc",
            "nr-mc",
            pushed_events=[
                _hitl_pending_event("run-mc", "nr-mc"),
                _chunk("run-mc", "nr-mc", "second.", 1, True),
                _terminal_event("run-mc", "completed"),
            ],
            chunk_responder=lambda msg: _chunk("run-mc", "nr-mc", "first ", 0, False),
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            stdin_reader=lambda: "ok",
            signal_installer=_noop_signal_installer,
        )

        assert rc == EXIT_OK
        assert "first second." in out

    def test_multi_turn_prompts_handled_sequentially(self) -> None:
        # AC-003: each hitl.pending is printed and answered before the next.
        client = self._hitl_client(
            "run-mt",
            "nr-1",
            pushed_events=[
                _hitl_pending_event("run-mt", "nr-1"),
                _hitl_pending_event("run-mt", "nr-2"),
                _terminal_event("run-mt", "completed"),
            ],
            chunk_responder=lambda msg: _chunk(
                "run-mt",
                msg["node_run_id"],
                f"prompt for {msg['node_run_id']}",
                0,
                True,
            ),
        )
        project_config = ProjectConfig(aliases={})

        answers = iter(["answer one", "answer two"])
        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            stdin_reader=lambda: next(answers),
            signal_installer=_noop_signal_installer,
        )

        assert rc == EXIT_OK
        # Two distinct turns were each answered, in order.
        accepts = [
            r["node_run_id"] for r in client.sent_requests if r["type"] == "hitl.respond.accept"
        ]
        assert accepts == ["nr-1", "nr-2"]
        responses = [
            r["response"] for r in client.sent_requests if r["type"] == "hitl.respond.message"
        ]
        assert responses == ["answer one", "answer two"]


class TestSignalCancellation:
    """AC-004: SIGINT/SIGTERM while pending sends runs.cancel and exits non-zero."""

    def _cancellable_client(self, run_id: str) -> FakeServerClient:
        return FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [_pipeline_entry("development", "pid-2")],
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": run_id,
                },
                # The pending prompt is fetched before the stdin read blocks, so
                # the fetch path must resolve when the signal arrives mid-read.
                "hitl.get": lambda msg: _chunk(
                    msg["run_id"], msg["node_run_id"], "Approve this step?", 0, True
                ),
                "runs.cancel": lambda msg: {
                    "type": "runs.cancel_ok",
                    "run_id": msg["run_id"],
                    "status": "cancelled",
                },
                **_subscription_handlers(),
            },
            # No terminal event is pushed: the run stays blocking until the
            # signal-driven cancellation fires.
            pushed_events=[_hitl_pending_event(run_id, "nr-c")],
        )

    def test_signal_sends_runs_cancel_and_exits_nonzero(self) -> None:
        client = self._cancellable_client("run-cancel")
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            signal_installer=_immediate_signal_installer,
        )

        assert rc == EXIT_RUNTIME
        assert "run run-cancel cancelled" in out
        cancel = [r for r in client.sent_requests if r["type"] == "runs.cancel"]
        assert cancel == [
            {
                "type": "runs.cancel",
                "run_id": "run-cancel",
                "project_id": _PROJECT_ID,
            }
        ]
        # The subscription is still torn down on the cancellation exit path.
        assert any(r["type"] == "runs.unsubscribe" for r in client.sent_requests)

    def test_cancel_error_still_exits_nonzero(self) -> None:
        client = self._cancellable_client("run-cancel-err")
        client.set_handler(
            "runs.cancel",
            lambda _msg: {"type": "error", "message": "boom"},
        )
        project_config = ProjectConfig(aliases={})

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            signal_installer=_immediate_signal_installer,
        )

        assert rc == EXIT_RUNTIME
        assert "error[cancel_failed]" in err

    def test_signal_while_blocked_on_pending_stdin_read_cancels(self) -> None:
        """bug-001 regression: a SIGINT arriving while the command is genuinely
        blocked on a pending-prompt stdin read must still drive runs.cancel.

        The prior test fired the cancel event before any blocking, so it never
        exercised the blocking-read path that wedged the event loop in the live
        demo. Here ``stdin_reader`` blocks on an event that is never set (a real
        ``readline`` parked at the prompt); the cancellation is delivered from
        the loop *after* the read has started. With the blocking read run on the
        loop directly this never unblocks and the test would hang; the
        executor-backed cancellable read lets the signal win the race.
        """
        client = self._cancellable_client("run-blocked")
        project_config = ProjectConfig(aliases={})

        read_started = threading.Event()

        def _blocking_reader() -> str:
            # Models sys.stdin.readline() parked at a HITL prompt: it only
            # returns on newline/EOF. None arrives here, so it stays blocked
            # until the cancellation has already won the race (the bounded wait
            # only exists so a regression cannot wedge the loop's shutdown join
            # indefinitely — under the fix the value below is never submitted).
            read_started.set()
            time.sleep(2)
            return "late input that must never be submitted"

        def _deferred_signal_installer(event: asyncio.Event):
            loop = asyncio.get_running_loop()

            # Fire the cancellation once the blocking read is actually in
            # progress, modelling a SIGINT received while parked at the prompt.
            # call_soon_threadsafe lands the event.set on the very next loop
            # iteration, so cancellation wins long before the reader's bounded
            # wait elapses.
            def _wait_then_set() -> None:
                read_started.wait(timeout=10)
                loop.call_soon_threadsafe(event.set)

            threading.Thread(target=_wait_then_set, daemon=True).start()
            return lambda: None

        rc, out, err = _run(
            ["run", "development"],
            client,
            project_config,
            stdin_reader=_blocking_reader,
            signal_installer=_deferred_signal_installer,
        )

        assert rc == EXIT_RUNTIME
        assert "run run-blocked cancelled" in out
        cancel = [r for r in client.sent_requests if r["type"] == "runs.cancel"]
        assert cancel == [
            {
                "type": "runs.cancel",
                "run_id": "run-blocked",
                "project_id": _PROJECT_ID,
            }
        ]
        # The interrupted read's value was never submitted as a HITL response.
        assert all(r["type"] != "hitl.respond.message" for r in client.sent_requests)
        # Subscription is still torn down on the cancellation exit path.
        assert any(r["type"] == "runs.unsubscribe" for r in client.sent_requests)

    def test_signal_while_real_blocked_stdin_read_exits_nonzero(self) -> None:
        """bug-004 regression: a SIGINT arriving while parked on a REAL blocked
        stdin read must still exit non-zero promptly — the process must not wedge.

        Unlike the seam-driven tests above (whose fake readers return promptly or
        on a bounded timer), this drives a genuine blocking ``readline()`` on a
        real OS pipe with no newline/EOF ever written: the reader thread parks
        forever. Under the old code the read ran on the loop's default executor,
        so ``asyncio.run()`` teardown -> ``loop.shutdown_default_executor()``
        blocked forever joining that parked worker and the non-zero cancel exit
        was never delivered (the 30s real-PTY hang). The fix runs the read on a
        daemon thread asyncio teardown never joins, so the cancel exit lands.

        The CLI runs on a worker thread guarded by a short ``join`` timeout; a
        hang fails the test (thread still alive) instead of blocking the suite.
        """
        client = self._cancellable_client("run-real-blocked")
        project_config = ProjectConfig(aliases={})

        read_fd, write_fd = os.pipe()
        read_started = threading.Event()

        def _real_blocking_reader() -> str:
            # A genuine blocking read on the pipe's read end. No newline or EOF
            # is ever written/closed, so this never returns — modelling
            # sys.stdin.readline() parked at a HITL prompt.
            read_started.set()
            return os.read(read_fd, 4096).decode()

        def _deferred_signal_installer(event: asyncio.Event):
            loop = asyncio.get_running_loop()

            def _wait_then_set() -> None:
                # Fire the cancellation only once the blocking read is actually
                # in progress, modelling a SIGINT received while parked.
                read_started.wait(timeout=10)
                loop.call_soon_threadsafe(event.set)

            threading.Thread(target=_wait_then_set, daemon=True).start()
            return lambda: None

        result: dict[str, object] = {}

        def _drive_cli() -> None:
            rc, out, err = _run(
                ["run", "development"],
                client,
                project_config,
                stdin_reader=_real_blocking_reader,
                signal_installer=_deferred_signal_installer,
            )
            result["rc"] = rc
            result["out"] = out
            result["err"] = err

        cli_thread = threading.Thread(target=_drive_cli, daemon=True)
        cli_thread.start()
        try:
            # Well under the 30s real-PTY hang: a correct cancel exits in well
            # under a second. If the process wedges (bug present), the thread is
            # still alive here and the test fails rather than hanging the suite.
            cli_thread.join(timeout=5)

            assert not cli_thread.is_alive(), (
                "CLI hung on cancel teardown instead of exiting non-zero (bug-004)"
            )
            assert result["rc"] == EXIT_RUNTIME
            assert "run run-real-blocked cancelled" in result["out"]
            cancel = [r for r in client.sent_requests if r["type"] == "runs.cancel"]
            assert cancel == [
                {
                    "type": "runs.cancel",
                    "run_id": "run-real-blocked",
                    "project_id": _PROJECT_ID,
                }
            ]
            # The interrupted read's value was never submitted as a HITL response.
            assert all(r["type"] != "hitl.respond.message" for r in client.sent_requests)
        finally:
            # Unblock any still-parked reader (only matters if the bug regressed
            # and the thread is still alive) and release the pipe fds.
            for fd in (write_fd, read_fd):
                try:
                    os.close(fd)
                except OSError:
                    pass


class _RealHitlServer:
    """A real local WebSocket server that drives a multi-turn HITL run.

    bug-005 only manifests against the genuine async client over a real socket
    with human-like timing between prompts — the synchronous ``FakeServerClient``
    (and any instant/piped stdin) wins the dropped-frame race and masks it, which
    is exactly how the bug shipped. This server speaks the real frame protocol so
    the regression tests exercise ``artalized run`` end to end against ``ServerClient``.

    The prompt content is sized past the server's 1024-byte chunk threshold so the
    multi-chunk fetch path (the one that waits for a follow-up ``hitl.get_chunk``)
    is genuinely exercised, and the follow-up frame is streamed after a small
    delay so it lands in the gap between consuming the first chunk and registering
    the next waiter — the production-timing window.
    """

    _CHUNK_SIZE = 1024

    def __init__(
        self,
        run_id: str,
        *,
        drop_followup: bool,
        redeliver_pending: bool = False,
    ) -> None:
        self._run_id = run_id
        self._drop_followup = drop_followup
        # When set, mimic the server's HitLPoller re-broadcasting `hitl.pending`
        # for a still-open turn on every poll cycle (server/src/hitl.py): the
        # same (node_run_id, turn_index) is re-emitted while the turn stays
        # open, so the CLI's idempotent dedup is exercised end to end.
        self._redeliver_pending = redeliver_pending
        # Counts how many `hitl.get` requests arrived per node_run_id — the
        # number of times the CLI actually started handling each turn. With
        # dedup working this is exactly one per genuine turn despite the
        # re-broadcasts.
        self.hitl_get_counts: dict[str, int] = {}
        self.prompts = {
            "nr-1": "DEST-" + ("d" * 1300),
            "nr-2": "ACTV-" + ("a" * 1300),
        }
        self._open_turns: set[str] = set()
        self._rebroadcast_tasks: list[asyncio.Task] = []
        self._loop: asyncio.AbstractEventLoop | None = None
        self._server = None
        self._thread: threading.Thread | None = None
        self.url = ""

    def start(self) -> None:
        ready = threading.Event()

        def _serve() -> None:
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)

            async def _boot() -> None:
                self._server = await websockets.serve(self._handler, "127.0.0.1", 0)
                port = self._server.sockets[0].getsockname()[1]
                self.url = f"ws://127.0.0.1:{port}"
                ready.set()

            self._loop.run_until_complete(_boot())
            self._loop.run_forever()

        self._thread = threading.Thread(target=_serve, daemon=True)
        self._thread.start()
        assert ready.wait(timeout=10), "real HITL server did not start"

    def stop(self) -> None:
        if self._loop is not None:
            asyncio.run_coroutine_threadsafe(self._shutdown(), self._loop).result(timeout=5)
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5)

    async def _shutdown(self) -> None:
        # Cancel and drain any in-flight re-broadcast tasks before the loop
        # stops, so no pending task is destroyed mid-await (avoids a noisy
        # "Task was destroyed but it is pending" warning in the test output).
        for task in self._rebroadcast_tasks:
            task.cancel()
        for task in self._rebroadcast_tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._rebroadcast_tasks.clear()

    async def _open_turn(self, ws, node_run_id: str, node_label: str) -> None:
        """Mark a turn open and broadcast the first ``hitl.pending`` for it.

        When ``redeliver_pending`` is set, also schedule re-broadcasts of the
        same ``hitl.pending`` (identical node_run_id + turn_index) at the
        server's poll cadence for as long as the turn stays open, modelling the
        HitLPoller. The CLI must dedupe these so each turn is handled once.
        """
        self._open_turns.add(node_run_id)
        pending = {
            "type": "hitl.pending",
            "run_id": self._run_id,
            "node_run_id": node_run_id,
            "node_label": node_label,
            "turn_index": 0,
        }
        await ws.send(json.dumps(pending))
        if self._redeliver_pending:
            self._rebroadcast_tasks.append(
                asyncio.ensure_future(self._rebroadcast_pending(ws, dict(pending)))
            )

    async def _rebroadcast_pending(self, ws, pending: dict) -> None:
        node_run_id = pending["node_run_id"]
        # Re-deliver the still-open turn a few times at ~1s poll cadence,
        # straddling the human answer delay so a duplicate is in flight around
        # the moment the turn resolves — the exact bug-005 condition.
        try:
            for _ in range(3):
                await asyncio.sleep(0.4)
                if node_run_id not in self._open_turns:
                    return
                await ws.send(json.dumps(pending))
        except (asyncio.CancelledError, websockets.exceptions.ConnectionClosed):
            return

    async def _send_prompt_chunks(self, ws, node_run_id: str) -> None:
        content = self.prompts[node_run_id]
        chunks = [
            content[i : i + self._CHUNK_SIZE] for i in range(0, len(content), self._CHUNK_SIZE)
        ] or [""]
        # First chunk is the hitl.get reply; never final for these prompts.
        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get_chunk",
                    "run_id": self._run_id,
                    "node_run_id": node_run_id,
                    "index": 0,
                    "content": chunks[0],
                    "turn_index": 0,
                    "final": len(chunks) == 1,
                }
            )
        )
        if self._drop_followup and node_run_id == "nr-2":
            # Genuinely late/dropped follow-up on the SECOND turn: never sent.
            # The first turn completes normally, so this is a real sequential
            # multi-turn exchange whose second prompt fetch must time out
            # gracefully rather than crash the CLI with a raw TimeoutError.
            return
        # Stream the rest after a short delay so the follow-up lands in the
        # waiter-less gap (the production-timing race window).
        for index, chunk in enumerate(chunks[1:], start=1):
            await asyncio.sleep(0.05)
            await ws.send(
                json.dumps(
                    {
                        "type": "hitl.get_chunk",
                        "run_id": self._run_id,
                        "node_run_id": node_run_id,
                        "index": index,
                        "content": chunk,
                        "turn_index": 0,
                        "final": index == len(chunks) - 1,
                    }
                )
            )

    async def _handler(self, ws) -> None:
        try:
            async for raw in ws:
                msg = json.loads(raw)
                msg_type = msg.get("type")
                if msg_type == "list_pipelines":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "pipelines_list",
                                "pipelines": [
                                    {
                                        "id": "pid-real",
                                        "name": "development",
                                        "workspace_path": str(_WORKSPACE.resolve()),
                                        "pipeline_config": ".artalized/pipelines/development.yaml",
                                    }
                                ],
                            }
                        )
                    )
                elif msg_type == "pipeline.scan_inputs":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "pipeline.scan_inputs",
                                "pipeline_id": msg["pipeline_id"],
                                "descriptors": [],
                                "traits": {},
                            }
                        )
                    )
                elif msg_type == "trigger_pipeline":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "pipeline_triggered",
                                "pipeline_id": msg["pipeline_id"],
                                "run_id": self._run_id,
                            }
                        )
                    )
                elif msg_type == "list_projects":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "projects_list",
                                "projects": [
                                    {
                                        "id": _PROJECT_ID,
                                        "name": "project",
                                        "workspace_path": str(_WORKSPACE.resolve()),
                                    }
                                ],
                            }
                        )
                    )
                elif msg_type == "runs.subscribe":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "runs_subscribed",
                                "scope": "run",
                                "scope_id": msg["scope_id"],
                            }
                        )
                    )
                    await self._open_turn(ws, "nr-1", "Gather destination")
                elif msg_type == "hitl.get":
                    node_run_id = msg["node_run_id"]
                    self.hitl_get_counts[node_run_id] = self.hitl_get_counts.get(node_run_id, 0) + 1
                    await self._send_prompt_chunks(ws, node_run_id)
                elif msg_type == "hitl.respond.message":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "hitl.respond.message_ok",
                                "run_id": self._run_id,
                                "node_run_id": msg["node_run_id"],
                            }
                        )
                    )
                elif msg_type == "hitl.respond.accept":
                    node_run_id = msg["node_run_id"]
                    # The turn is resolved: stop re-broadcasting it. A poller
                    # duplicate already in flight may still arrive after this —
                    # the CLI must dedupe it rather than re-fetch a closed turn.
                    self._open_turns.discard(node_run_id)
                    await ws.send(
                        json.dumps(
                            {
                                "type": "hitl.respond.accept_ok",
                                "run_id": self._run_id,
                                "node_run_id": node_run_id,
                            }
                        )
                    )
                    if node_run_id == "nr-1":
                        # Burst of node transitions around the second pause,
                        # mirroring the real engine's events between turns.
                        for i in range(3):
                            await ws.send(
                                json.dumps(
                                    {
                                        "type": "node_run_state_changed",
                                        "run_id": self._run_id,
                                        "node_id": f"x{i}",
                                        "status": "running",
                                    }
                                )
                            )
                        await self._open_turn(ws, "nr-2", "Gather activities")
                    else:
                        await ws.send(
                            json.dumps(
                                {
                                    "type": "run_state_changed",
                                    "run_id": self._run_id,
                                    "status": "completed",
                                }
                            )
                        )
                elif msg_type == "runs.unsubscribe":
                    await ws.send(
                        json.dumps(
                            {
                                "type": "runs_unsubscribed",
                                "scope": "run",
                                "scope_id": msg.get("scope_id"),
                            }
                        )
                    )
        except websockets.exceptions.ConnectionClosed:
            pass


def _real_client_factory(url: str) -> Callable[[Config], ServerClient]:
    def _factory(_config: Config) -> ServerClient:
        return ServerClient(url=url)

    return _factory


class TestRealInteractiveMultiTurnHitl:
    """bug-005 regression: a REAL interactive multi-turn HITL exchange.

    Drives the full ``artalized run`` entry against a real ``ServerClient`` over a real
    WebSocket, with stdin delivered over a real OS pipe and a delay between the
    prompt appearing and the answer being written — human-like timing, not the
    instant/piped proxy that masked the bug. The CLI runs on a worker thread
    under a ``join`` timeout so a hang fails the test rather than the suite.
    """

    def _drive_run(
        self,
        server: "_RealHitlServer",
        *,
        answer_delay: float,
        answers: list[str],
    ) -> dict:
        project_config = ProjectConfig(aliases={"hitl": "development"})
        read_fd, write_fd = os.pipe()
        answer_iter = iter(answers)

        def _stdin_reader() -> str:
            # A genuine blocking line read on the pipe; the writer thread feeds
            # one answer per prompt after a delay, modelling a human typing.
            buffer = bytearray()
            while True:
                byte = os.read(read_fd, 1)
                if not byte or byte == b"\n":
                    break
                buffer.extend(byte)
            return buffer.decode()

        result: dict = {}

        def _feed_answers() -> None:
            # One delayed answer per prompt: the delay opens the production
            # dropped-frame timing window between sequential HITL turns.
            for _ in answers:
                time.sleep(answer_delay)
                try:
                    os.write(write_fd, (next(answer_iter) + "\n").encode())
                except (StopIteration, OSError):
                    break

        def _drive() -> None:
            stdout = io.StringIO()
            stderr = io.StringIO()
            rc = run_command.run(
                _parse_argv(["run", "hitl"]),
                Config(server_url=server.url),
                client_factory=_real_client_factory(server.url),
                project_config_loader=lambda: project_config,
                workspace_root=_WORKSPACE,
                stdout=stdout,
                stderr=stderr,
                stdin_reader=_stdin_reader,
                signal_installer=_noop_signal_installer,
            )
            result["rc"] = rc
            result["out"] = stdout.getvalue()
            result["err"] = stderr.getvalue()

        feeder = threading.Thread(target=_feed_answers, daemon=True)
        cli_thread = threading.Thread(target=_drive, daemon=True)
        feeder.start()
        cli_thread.start()
        try:
            cli_thread.join(timeout=20)
            assert not cli_thread.is_alive(), "artalized run hung on a HITL prompt fetch"
        finally:
            for fd in (write_fd, read_fd):
                try:
                    os.close(fd)
                except OSError:
                    pass
        return result

    def test_multi_turn_completes_with_human_timing(self) -> None:
        # bug-005: two sequential prompts answered over a real pipe with a delay
        # between each prompt and its answer. Before the fix the follow-up
        # hitl.get_chunk for the second prompt was dropped in the waiter-less gap
        # and the fetch crashed with a raw TimeoutError (exit 1); the run must
        # now complete (exit 0) with BOTH prompts printed.
        server = _RealHitlServer("run-real-mt", drop_followup=False)
        server.start()
        try:
            result = self._drive_run(server, answer_delay=1.0, answers=["beach", "hiking"])
        finally:
            server.stop()

        assert result.get("rc") == EXIT_OK, (
            f"expected clean completion, got rc={result.get('rc')!r} err={result.get('err')!r}"
        )
        assert server.prompts["nr-1"] in result["out"], "first prompt not printed"
        assert server.prompts["nr-2"] in result["out"], "second prompt not printed"
        assert "run run-real-mt completed" in result["out"]
        # No raw traceback ever reached the user.
        assert "Traceback" not in result["err"]
        assert "TimeoutError" not in result["err"]

    def test_redelivered_pending_handled_once_and_completes(self) -> None:
        # bug-005 ROOT CAUSE: the server's HitLPoller re-broadcasts
        # `hitl.pending` for every still-open turn on every ~1s poll cycle. When
        # a human takes longer than the poll interval to answer, a duplicate
        # `hitl.pending` for the same (node_run_id, turn_index) is buffered and,
        # after the answer resolves the turn, drained — driving `hitl.get` on a
        # now-closed turn ("No open HITL turn"), surfacing
        # error[hitl_prompt_failed] and a non-zero exit. The CLI must dedupe the
        # re-deliveries: handle each turn exactly once, advance to the next, and
        # complete cleanly (exit 0) with both prompts printed.
        server = _RealHitlServer("run-real-redeliver", drop_followup=False, redeliver_pending=True)
        server.start()
        try:
            result = self._drive_run(server, answer_delay=1.0, answers=["beach", "hiking"])
        finally:
            server.stop()

        assert result.get("rc") == EXIT_OK, (
            f"expected clean completion despite re-delivered hitl.pending, got "
            f"rc={result.get('rc')!r} err={result.get('err')!r}"
        )
        assert server.prompts["nr-1"] in result["out"], "first prompt not printed"
        assert server.prompts["nr-2"] in result["out"], "second prompt not printed"
        assert "run run-real-redeliver completed" in result["out"]
        # Each genuine turn was fetched (handled) exactly once despite the
        # poller re-broadcasting the same pending turn while it stayed open.
        assert server.hitl_get_counts == {"nr-1": 1, "nr-2": 1}, (
            f"expected each turn handled once, got {server.hitl_get_counts!r}"
        )
        # The stale re-delivery never drove a fetch on a resolved turn.
        assert "No open HITL turn" not in result["err"]
        assert "error[hitl_prompt_failed]" not in result["err"]
        assert "Traceback" not in result["err"]
        assert "TimeoutError" not in result["err"]

    def test_dropped_followup_chunk_fails_gracefully(self) -> None:
        # bug-005 defect (2): a real sequential multi-turn exchange where the
        # SECOND prompt's follow-up hitl.get_chunk is genuinely late/dropped, so
        # the fetch times out. The CLI must surface a clean error[...] on stderr
        # and exit non-zero — never dump an asyncio TimeoutError traceback.
        # Before the fix this crashed with exit 1 and a raw traceback.
        server = _RealHitlServer("run-real-drop", drop_followup=True)
        server.start()
        try:
            result = self._drive_run(server, answer_delay=1.0, answers=["beach", "hiking"])
        finally:
            server.stop()

        # The first turn was answered normally; only the second fetch failed.
        assert server.prompts["nr-1"] in result["out"], "first prompt not printed"
        assert result.get("rc") == EXIT_OTHER_SERVER, (
            f"expected graceful non-zero exit, got rc={result.get('rc')!r} "
            f"err={result.get('err')!r}"
        )
        assert "error[hitl_prompt_failed]" in result["err"]
        assert "Traceback" not in result["err"]
        assert "TimeoutError" not in result["err"]

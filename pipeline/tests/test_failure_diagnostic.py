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

"""Unit tests for the failed-node diagnostic-payload composer (REQ-PIPELINE-072)."""

from artalized_pipeline.failure_diagnostic import (
    ASSISTANT_LOGIN_MISSING_MARKER,
    CAPABILITY_BOUNDARY_NOTE,
    ENVIRONMENTAL_FAILURE_CLASSES,
    DeclaredField,
    FailureDiagnostic,
    compose_failure_diagnostic,
    render_recovery_prompt_section,
)
from artalized_pipeline.output_schema import OutputField


class TestComposeFailureDiagnostic:
    """AC-001: declared contract beside observed values, for both directions."""

    def test_declared_inputs_paired_with_received_values(self):
        diagnostic = compose_failure_diagnostic(
            node_id="deploy",
            node_type="script",
            input_schema={
                "target": OutputField(type="string", required=True),
                "retries": OutputField(type="number", required=False),
            },
            received_inputs={"target": "prod-eu"},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="deploy failed",
        )
        by_name = {f.name: f for f in diagnostic.declared_inputs}
        assert by_name["target"].observed == "prod-eu"
        assert by_name["target"].supplied is True
        assert by_name["target"].type == "string"
        assert by_name["target"].required is True
        assert by_name["retries"].observed is None
        assert by_name["retries"].supplied is False

    def test_declared_outputs_paired_with_observed_values(self):
        diagnostic = compose_failure_diagnostic(
            node_id="analyse",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={"summary": OutputField(type="string", required=True)},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="agent failed before writing output",
        )
        assert len(diagnostic.declared_outputs) == 1
        field = diagnostic.declared_outputs[0]
        assert field.name == "summary"
        assert field.supplied is False
        assert field.observed is None

    def test_no_declared_contract_yields_empty_fields(self):
        diagnostic = compose_failure_diagnostic(
            node_id="untyped",
            node_type="script",
            input_schema={},
            received_inputs={"whatever": "value"},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="boom",
        )
        assert diagnostic.declared_inputs == ()
        assert diagnostic.declared_outputs == ()


class TestGrantedCapabilities:
    """AC-002: capabilities are named as a fixed boundary."""

    def test_granted_capabilities_carried_through(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=("network", "oauth_session"),
            failure_text="boom",
        )
        assert diagnostic.granted_capabilities == ("network", "oauth_session")

    def test_configuration_finding_flagged_when_network_denial_and_no_grant(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="script",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="curl: (7) Network is unreachable",
        )
        assert diagnostic.configuration_finding is True
        assert diagnostic.configuration_finding_detail is not None
        assert "network" in diagnostic.configuration_finding_detail

    def test_configuration_finding_flagged_even_when_network_granted(self):
        # REQ-PIPELINE-113: the grant no longer gates the class; live agent
        # nodes hold it and a missing network path is still not repairable.
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=("network",),
            failure_text="curl: (7) Network is unreachable",
        )
        assert diagnostic.configuration_finding is True
        assert diagnostic.failure_class == "sandbox_refusal"

    def test_no_configuration_finding_for_ordinary_connection_refused(self):
        # A "connection refused" happens just as often against a live,
        # reachable, but non-listening port as it does against a genuinely
        # sandboxed-off network stack -- it must not be misclassified as a
        # configuration issue (see the module-level rationale).
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="script",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="deploy target unreachable: connection refused on port 8443",
        )
        assert diagnostic.configuration_finding is False

    def test_configuration_finding_flagged_for_auth_denial_without_oauth_grant(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=("network",),
            failure_text="Error: Not logged in. Run `claude login` first.",
        )
        assert diagnostic.configuration_finding is True
        assert "oauth" in diagnostic.configuration_finding_detail.lower()

    def test_host_login_not_renewable_is_classified_as_a_missing_login(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=("oauth_session",),
            failure_text=(
                f"{ASSISTANT_LOGIN_MISSING_MARKER} the host Claude login itself is invalid and "
                "could not be renewed on the host (host session renewal exited 1: ). Run "
                "`claude` on the host and log in again, or run `claude setup-token`."
            ),
        )
        assert diagnostic.failure_class == "assistant_login_missing"
        assert "assistant_login_missing" in ENVIRONMENTAL_FAILURE_CLASSES


class TestRenderRecoveryPromptSection:
    """AC-004: evidence, never an instruction to produce the declared value."""

    def test_renders_declared_and_observed_as_facts(self):
        diagnostic = compose_failure_diagnostic(
            node_id="deploy",
            node_type="script",
            input_schema={"target": OutputField(type="string", required=True)},
            received_inputs={"target": "prod-eu"},
            output_schema={"status": OutputField(type="string", required=True)},
            observed_outputs={},
            granted_capabilities=("network",),
            failure_text="boom",
        )
        text = render_recovery_prompt_section(diagnostic)
        assert "target" in text
        assert "prod-eu" in text
        assert "status" in text
        assert "not produced" in text
        assert CAPABILITY_BOUNDARY_NOTE in text

    def test_never_instructs_production_of_declared_value(self):
        diagnostic = compose_failure_diagnostic(
            node_id="deploy",
            node_type="script",
            input_schema={},
            received_inputs={},
            output_schema={"status": OutputField(type="string", required=True)},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="boom",
        )
        text = render_recovery_prompt_section(diagnostic).lower()
        # No sentence directing the reader to produce/return/set the
        # declared value -- only "declared" / "observed" fact statements.
        for phrase in ("you must produce", "must return", "should produce", "set it to"):
            assert phrase not in text

    def test_configuration_finding_rendered_as_a_finding_not_a_repair_target(self):
        diagnostic = compose_failure_diagnostic(
            node_id="n",
            node_type="script",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text="Network is unreachable",
        )
        text = render_recovery_prompt_section(diagnostic)
        assert "Configuration finding" in text
        assert "not a value to repair or synthesize around" in text


class TestJsonRoundTrip:
    def test_to_dict_from_dict_round_trip(self):
        diagnostic = compose_failure_diagnostic(
            node_id="deploy",
            node_type="script",
            input_schema={"target": OutputField(type="string", required=True)},
            received_inputs={"target": "prod-eu"},
            output_schema={"status": OutputField(type="string", required=False)},
            observed_outputs={"status": "partial"},
            granted_capabilities=("network",),
            failure_text="Network is unreachable",
        )
        restored = FailureDiagnostic.from_dict(diagnostic.to_dict())
        assert restored == diagnostic

    def test_declared_field_round_trip(self):
        original = DeclaredField(
            name="x", type="string", required=True, observed="v", supplied=True
        )
        assert DeclaredField.from_dict(original.to_dict()) == original


def _diagnose_text(failure_text, granted=()):
    return compose_failure_diagnostic(
        node_id="n",
        node_type="script",
        input_schema={},
        received_inputs={},
        output_schema={},
        observed_outputs={},
        granted_capabilities=granted,
        failure_text=failure_text,
    )


class TestSandboxVisibilityConfigurationFinding:
    """REQ-PIPELINE-094: sandbox environment-visibility failures are findings."""

    def test_git_metadata_missing_flagged(self):
        diagnostic = _diagnose_text(
            "fatal: not a git repository (or any of the parent directories): .git"
        )
        assert diagnostic.configuration_finding is True
        assert "git" in diagnostic.configuration_finding_detail
        assert "sandbox" in diagnostic.configuration_finding_detail

    def test_worktree_form_flagged(self):
        diagnostic = _diagnose_text("fatal: not a git repository: /home/u/repo/.git/worktrees/x")
        assert diagnostic.configuration_finding is True

    def test_git_flagged_even_with_capabilities_granted(self):
        diagnostic = _diagnose_text(
            "fatal: not a git repository: .git", granted=("network", "oauth_session")
        )
        assert diagnostic.configuration_finding is True

    def test_git_prose_not_flagged(self):
        diagnostic = _diagnose_text(
            "Note: the output directory is not a git repository; skipping commit"
        )
        assert diagnostic.configuration_finding is False

    def test_command_not_found_flagged(self):
        for text in (
            "bash: acme: command not found",
            "/bin/sh: 1: acme: not found",
            "zsh: command not found: acme",
            "FileNotFoundError: [Errno 2] No such file or directory: 'acme'",
        ):
            diagnostic = _diagnose_text(text)
            assert diagnostic.configuration_finding is True, text
            assert "PATH" in diagnostic.configuration_finding_detail

    def test_command_not_found_beside_shell_syntax_error_not_flagged(self):
        # Python source run by `bash -c`: the shell's "command not found" lines
        # are the interpreter mismatch, a code defect, not a missing CLI.
        diagnostic = _diagnose_text(
            "Script node 'list_open_questions' exited with code 1: the open-question "
            "detection failed in /usr/bin/bash: import: unable to open X server `' "
            "@ error/import.c/ImportImageCommand/348.\n"
            "/usr/bin/bash: line 2: sys.path: command not found\n"
            "/usr/bin/bash: line 3: from: command not found\n"
            "/usr/bin/bash: -c: line 4: syntax error near unexpected token `('\n"
            "/usr/bin/bash: -c: line 4: `text = sys.stdin.read()'"
        )
        assert diagnostic.configuration_finding is False

    def test_missing_data_file_not_flagged(self):
        diagnostic = _diagnose_text(
            "FileNotFoundError: [Errno 2] No such file or directory: '/workspace/out/report.json'"
        )
        assert diagnostic.configuration_finding is False

    def test_not_found_prose_not_flagged(self):
        assert _diagnose_text("lookup result: user not found").configuration_finding is False

    def test_network_precedence_unchanged(self):
        diagnostic = _diagnose_text("Network is unreachable\nbash: x: command not found")
        assert "network" in diagnostic.configuration_finding_detail
        assert "PATH" not in diagnostic.configuration_finding_detail


def test_the_exit_code_round_trips_through_the_persisted_payload():
    common = dict(
        node_id="deploy",
        node_type="script",
        input_schema={},
        received_inputs={},
        output_schema={},
        observed_outputs={},
        granted_capabilities=(),
        failure_text="boom",
    )
    with_code = compose_failure_diagnostic(**common, exit_code=3)
    without_code = compose_failure_diagnostic(**common)

    assert FailureDiagnostic.from_dict(with_code.to_dict()).exit_code == 3
    assert "exit_code" not in without_code.to_dict()

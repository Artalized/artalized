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

"""Declarative per-node capability grants: request, policy, and conveyance.

The confinement assertions here run a real node against a real sandbox and use
a loopback HTTP server as the discriminator, because that is the only thing
that distinguishes a conveyed network grant from a withheld one: a granted
execution joins the host network namespace and reaches the loopback listener,
while an ungranted one gets an isolated namespace and cannot. Asserting on the
constructed policy object instead would prove only that the engine intended
something.
"""

import http.server
import threading
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import (
    PipelineStartupError,
    _parse_node,
    _validate_operator_capability_policy,
)
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.node_capabilities import (
    NODE_CAPABILITY_CREDENTIALS_ENV_VAR,
    NODE_CAPABILITY_EXECUTABLES_ENV_VAR,
    NODE_CAPABILITY_NETWORK_ENV_VAR,
    NODE_CREDENTIAL_ALLOWLIST,
    NODE_EXECUTABLE_ALLOWLIST,
    CapabilityDeclarationError,
    CapabilityPolicy,
    NodeCapabilities,
    convey,
    load_capability_policy,
    parse_node_capabilities,
)
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def loopback_endpoint():
    """Serve a known body on a loopback port for the duration of one test.

    Bound to ``127.0.0.1`` so nothing leaves the machine: the sandbox boundary
    under test is the network *namespace*, and an isolated namespace cannot
    reach the host's loopback either, so a local listener discriminates a
    granted execution from a denied one exactly as an external host would.
    """

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = b"reached-the-endpoint"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _fetch_node(url: str, capabilities: NodeCapabilities | None) -> PipelineNode:
    """A script node whose whole job is to report whether it reached ``url``."""
    return PipelineNode(
        id="fetch",
        type=NodeType.SCRIPT,
        script=(
            f'python3 -c "import urllib.request;'
            f"print(urllib.request.urlopen('{url}', timeout=5).read().decode())\" "
            f"|| echo UNREACHABLE"
        ),
        capabilities=capabilities,
    )


class TestParsingADeclaration:
    """A declaration is validated totally, or refused -- never partly applied."""

    def test_absent_block_declares_nothing(self):
        assert parse_node_capabilities("n", None) is None

    def test_network_and_credentials_are_parsed(self):
        parsed = parse_node_capabilities("n", {"network": True, "credentials": ["GH_TOKEN"]})

        assert parsed == NodeCapabilities(network=True, credentials=("GH_TOKEN",))

    def test_declared_order_survives_with_duplicates_removed(self):
        parsed = parse_node_capabilities("n", {"credentials": ["NO_PROXY", "GH_TOKEN", "NO_PROXY"]})

        assert parsed.credentials == ("NO_PROXY", "GH_TOKEN")

    def test_a_request_asking_for_nothing_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="declares nothing"):
            parse_node_capabilities("n", {"network": False})

    def test_a_non_mapping_block_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="must be a mapping"):
            parse_node_capabilities("n", ["network"])

    def test_an_unknown_capability_is_refused_rather_than_ignored(self):
        with pytest.raises(CapabilityDeclarationError, match="unknown capability"):
            parse_node_capabilities("n", {"filesystem": True})

    def test_a_non_boolean_network_value_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="must be a boolean"):
            parse_node_capabilities("n", {"network": "yes"})

    def test_a_bare_string_credentials_value_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="must be a list"):
            parse_node_capabilities("n", {"credentials": "GH_TOKEN"})

    def test_an_empty_credential_name_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="non-empty strings"):
            parse_node_capabilities("n", {"credentials": ["  "]})

    def test_a_credential_outside_the_platform_allowlist_is_refused(self):
        with pytest.raises(CapabilityDeclarationError, match="not on the platform allowlist"):
            parse_node_capabilities("n", {"credentials": ["AWS_SECRET_ACCESS_KEY"]})

    def test_the_error_names_the_declaring_node(self):
        with pytest.raises(CapabilityDeclarationError, match="Node 'push'"):
            parse_node_capabilities("push", {"credentials": ["NOT_ALLOWED"]})


class TestOperatorPolicy:
    """Policy can only narrow what the platform allowlist already permits."""

    def test_the_default_stands_behind_the_platform_allowlist(self, monkeypatch):
        monkeypatch.delenv(NODE_CAPABILITY_NETWORK_ENV_VAR, raising=False)
        monkeypatch.delenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, raising=False)

        policy = load_capability_policy()

        assert policy.allow_network is True
        assert policy.allowed_credentials == frozenset(NODE_CREDENTIAL_ALLOWLIST)

    def test_an_operator_can_withhold_network_entirely(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_NETWORK_ENV_VAR, "deny")

        assert load_capability_policy().allow_network is False

    def test_an_operator_can_narrow_the_conveyable_credentials(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, "GH_TOKEN")

        assert load_capability_policy().allowed_credentials == frozenset({"GH_TOKEN"})

    def test_an_operator_cannot_widen_past_the_platform_allowlist(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, "GH_TOKEN,AWS_SECRET_ACCESS_KEY")

        with pytest.raises(ValueError, match="outside the platform allowlist"):
            load_capability_policy()

    def test_a_mistyped_mode_raises_rather_than_silently_allowing(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_NETWORK_ENV_VAR, "enabled")

        with pytest.raises(ValueError, match="must be one of"):
            load_capability_policy()


class TestConveyance:
    """Both sides must agree: the node asked, and policy permitted."""

    def test_a_node_that_declared_nothing_receives_nothing(self):
        conveyed = convey(None, CapabilityPolicy(), {"GH_TOKEN": "t"})

        assert conveyed.network is False
        assert conveyed.credentials == {}

    def test_an_undeclared_capability_is_never_conveyed(self):
        conveyed = convey(
            NodeCapabilities(credentials=("GH_TOKEN",)),
            CapabilityPolicy(),
            {"GH_TOKEN": "t", "NO_PROXY": "x"},
        )

        assert conveyed.network is False
        assert conveyed.credentials == {"GH_TOKEN": "t"}

    def test_policy_withholding_drops_a_declared_capability(self):
        conveyed = convey(
            NodeCapabilities(network=True, credentials=("GH_TOKEN",)),
            CapabilityPolicy(allow_network=False, allowed_credentials=frozenset()),
            {"GH_TOKEN": "t"},
        )

        assert conveyed.network is False
        assert conveyed.credentials == {}
        assert any("network" in entry for entry in conveyed.withheld)
        assert any("GH_TOKEN" in entry for entry in conveyed.withheld)

    def test_a_credential_unset_on_the_host_is_reported_not_invented(self):
        conveyed = convey(NodeCapabilities(credentials=("GH_TOKEN",)), CapabilityPolicy(), {})

        assert conveyed.credentials == {}
        assert conveyed.withheld == ("credential GH_TOKEN (unset in the engine environment)",)


class TestDeclarationIsRejectedBeforeAnyRun:
    """Fail-fast: a bad declaration never reaches execution."""

    def test_parsing_a_node_refuses_a_disallowed_credential(self):
        with pytest.raises(ValueError, match="not on the platform allowlist"):
            _parse_node(
                "push",
                {
                    "type": "script",
                    "script": "true",
                    "capabilities": {"credentials": ["ROOT_PASSWORD"]},
                },
            )

    def test_parsing_a_node_accepts_a_valid_declaration(self):
        node = _parse_node(
            "push",
            {"type": "script", "script": "true", "capabilities": {"network": True}},
        )

        assert node.capabilities == NodeCapabilities(network=True)

    def test_a_node_without_the_block_carries_no_request(self):
        node = _parse_node("plain", {"type": "script", "script": "true"})

        assert node.capabilities is None

    def test_startup_refuses_a_declaration_on_a_node_type_that_cannot_use_one(self, tmp_path):
        from artalized_pipeline.engine import validate_pipeline_startup

        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pipeline_path = workspace / "p.yaml"
        pipeline_path.write_text(
            "pipeline:\n"
            "  id: p\n"
            "  nodes:\n"
            "    begin:\n"
            "      type: start\n"
            "      run_lane: main\n"
            "      capabilities:\n"
            "        network: true\n",
            encoding="utf-8",
        )

        with pytest.raises(
            PipelineStartupError,
            match=r"only declarable on 'script' nodes \(and, for 'credentials' and 'repositories' only, on 'agent' nodes\)",
        ):
            validate_pipeline_startup(workspace, pipeline_path)


@requires_sandbox
class TestConveyedGrantsAtRuntime:
    """What the execution can actually reach, proven against a real sandbox."""

    def test_a_declared_network_grant_reaches_a_loopback_endpoint(
        self, workspace, loopback_endpoint
    ):
        node = _fetch_node(loopback_endpoint, NodeCapabilities(network=True))

        assert "reached-the-endpoint" in execute_script_node(node, workspace)

    def test_the_same_node_without_the_declaration_cannot(self, workspace, loopback_endpoint):
        node = _fetch_node(loopback_endpoint, None)

        output = execute_script_node(node, workspace)

        assert "reached-the-endpoint" not in output
        assert "UNREACHABLE" in output

    def test_operator_policy_withholds_a_declared_network_grant(
        self, workspace, loopback_endpoint, monkeypatch
    ):
        monkeypatch.setenv(NODE_CAPABILITY_NETWORK_ENV_VAR, "deny")
        node = _fetch_node(loopback_endpoint, NodeCapabilities(network=True))

        output = execute_script_node(node, workspace)

        assert "reached-the-endpoint" not in output
        assert "UNREACHABLE" in output

    def test_a_declared_credential_is_present_in_the_execution(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", "granted-token-value")
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script='echo "[${GH_TOKEN-absent}]"',
            capabilities=NodeCapabilities(credentials=("GH_TOKEN",)),
        )

        assert "[granted-token-value]" in execute_script_node(node, workspace)

    def test_an_undeclared_credential_stays_absent_alongside_a_declared_one(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("GH_TOKEN", "granted-token-value")
        monkeypatch.setenv("NO_PROXY", "not-declared-value")
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script='echo "[${GH_TOKEN-absent}][${NO_PROXY-absent}]"',
            capabilities=NodeCapabilities(credentials=("GH_TOKEN",)),
        )

        assert "[granted-token-value][absent]" in execute_script_node(node, workspace)

    def test_the_rest_of_the_host_environment_stays_absent(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", "granted-token-value")
        monkeypatch.setenv("ARTALIZED_TEST_ENGINE_SECRET", "engine-secret-value")
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script='echo "[${ARTALIZED_TEST_ENGINE_SECRET-absent}]"',
            capabilities=NodeCapabilities(credentials=("GH_TOKEN",)),
        )

        output = execute_script_node(node, workspace)

        assert "engine-secret-value" not in output
        assert "[absent]" in output

    def test_a_conveyed_grant_does_not_widen_filesystem_reach(
        self, workspace, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("GH_TOKEN", "granted-token-value")
        secret = tmp_path / "host-private.txt"
        secret.write_text("host private data", encoding="utf-8")
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script=f"cat {secret} || echo DENIED",
            capabilities=NodeCapabilities(network=True, credentials=("GH_TOKEN",)),
        )

        output = execute_script_node(node, workspace)

        assert "host private data" not in output
        assert "DENIED" in output

    def test_an_undeclared_node_still_reaches_the_base_runtime(self, workspace):
        """AC-008a: the base runtime is a floor, not a capability grant.

        ``executables:`` supplies or overrides a binary at sandbox-private
        PATH precedence -- it does not gate reaching a binary already present
        in the sandbox's read-only base runtime (``/usr``, ``/bin``, ...).
        A node declaring no capabilities at all still finds ``gh`` there,
        which is the exact behaviour arch-003 observed in run #10.
        """
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script="gh --version >/dev/null 2>&1 && echo BASE_RUNTIME_REACHABLE || echo UNREACHABLE",
            capabilities=None,
        )

        assert "BASE_RUNTIME_REACHABLE" in execute_script_node(node, workspace)


class TestOperatorNarrowsTheExecutableAllowlist:
    """The executables half of the deny-by-default posture (REQ-SECURITY-002).

    `CapabilityPolicy.allowed_executables` existed and `convey` had a
    "withheld by operator policy" branch for it, but no environment variable
    ever narrowed the set -- so the field was always the full platform
    allowlist and that branch was unreachable. The module promised an
    operator-tightenable posture and delivered it for credentials only.
    """

    def test_unset_leaves_the_full_platform_allowlist(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(NODE_CAPABILITY_EXECUTABLES_ENV_VAR, raising=False)
        policy = load_capability_policy()
        assert policy.allowed_executables == frozenset(NODE_EXECUTABLE_ALLOWLIST)

    def test_a_narrowed_set_replaces_the_allowlist(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(NODE_CAPABILITY_EXECUTABLES_ENV_VAR, "git")
        assert load_capability_policy().allowed_executables == frozenset({"git"})

    def test_a_name_outside_the_platform_allowlist_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Refused rather than dropped, so a typo cannot read as a narrowing."""
        monkeypatch.setenv(NODE_CAPABILITY_EXECUTABLES_ENV_VAR, "git,not-a-tool")
        with pytest.raises(ValueError, match="outside the platform allowlist"):
            load_capability_policy()

    def test_convey_withholds_a_narrowed_out_executable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The previously unreachable branch, now reached."""
        monkeypatch.setenv(NODE_CAPABILITY_EXECUTABLES_ENV_VAR, "git")
        conveyed = convey(NodeCapabilities(executables=("gh",)), load_capability_policy())
        assert "gh" not in conveyed.executables
        assert any(
            "gh" in reason and "operator policy" in reason for reason in conveyed.withheld
        ), conveyed.withheld

    def test_a_malformed_policy_is_a_startup_refusal(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """An operator typo must not wait until a node dispatches mid-run."""
        monkeypatch.setenv(NODE_CAPABILITY_EXECUTABLES_ENV_VAR, "not-a-tool")
        errors: list[str] = []
        _validate_operator_capability_policy(errors)
        assert errors and "operator capability policy" in errors[0]


_GIT_COMMIT_PIPELINE = (
    Path(__file__).resolve().parents[2] / "packs" / "git-ops" / "pipelines" / "git-commit.yaml"
)


@pytest.mark.skipif(
    not _GIT_COMMIT_PIPELINE.is_file(),
    reason="the git-ops pack ships as its own signed release (REQ-PACK-024) and is not in this tree",
)
class TestGitCommitNodeRequestsNetwork:
    """The git-commit execute node needs egress for hooks that fetch environments."""

    def _execute_plan_capabilities(self) -> NodeCapabilities | None:
        document = yaml.safe_load(_GIT_COMMIT_PIPELINE.read_text(encoding="utf-8"))
        raw = document["pipeline"]["nodes"]["execute_plan"].get("capabilities")
        return parse_node_capabilities("execute_plan", raw)

    def test_execute_plan_declares_network(self) -> None:
        capabilities = self._execute_plan_capabilities()

        assert capabilities is not None
        assert capabilities.network is True

    def test_operator_policy_withholding_network_drops_the_grant(self) -> None:
        conveyed = convey(self._execute_plan_capabilities(), CapabilityPolicy(allow_network=False))

        assert conveyed.network is False
        assert any("network" in entry for entry in conveyed.withheld)

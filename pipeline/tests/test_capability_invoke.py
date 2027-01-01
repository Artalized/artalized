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

"""Out-of-band capability handler invocation and its CLI entry point.

Handlers here are real executable scripts run as real subprocesses -- the point
of the entry point is that it crosses the process boundary, so mocking the
subprocess would test nothing.
"""

import json
import os
import stat
from pathlib import Path

import pytest

from artalized_pipeline.capability_invoke import (
    CapabilityInvocationError,
    invoke_capability,
)
from artalized_pipeline.cli import main
from artalized_pipeline.deploy import ARTALIZED_VERSION, deploy_pack
from artalized_pipeline.pack_capabilities import CAPABILITIES_FILENAME
from artalized_pipeline.sandbox import sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

# A handler that reflects the params it was given, proving the stdin channel.
ECHO_HANDLER = """#!/usr/bin/env python3
import json, sys
params = json.load(sys.stdin)
print(json.dumps({"echoed": params, "cwd_has_artalized": True}))
"""

# A handler that logs to stderr before producing its result. Its result must
# survive: a capability's result and its diagnostics are separate channels.
NOISY_HANDLER = """#!/usr/bin/env python3
import json, sys
print("warning: this diagnostic must not corrupt the result", file=sys.stderr)
json.load(sys.stdin)
print(json.dumps({"ok": True}))
"""

FAILING_HANDLER = """#!/usr/bin/env python3
import sys
print("handler blew up", file=sys.stderr)
sys.exit(3)
"""

NON_JSON_HANDLER = """#!/usr/bin/env python3
print("this is not json")
"""

SILENT_HANDLER = """#!/usr/bin/env python3
pass
"""

SLOW_HANDLER = """#!/usr/bin/env python3
import time
time.sleep(30)
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_script(path: Path, body: str, *, executable: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    if executable:
        path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _make_pack_source(
    artalized_root: Path,
    pack: str,
    capabilities: list[dict],
    scripts: dict[str, str],
    *,
    executable: bool = True,
) -> Path:
    pack_dir = artalized_root / "packs" / pack
    pack_dir.mkdir(parents=True, exist_ok=True)
    (pack_dir / "manifest.json").write_text(
        json.dumps({"name": pack, "supported_artalized_version": ARTALIZED_VERSION})
    )
    for name, body in scripts.items():
        _write_script(pack_dir / "scripts" / name, body, executable=executable)
    (pack_dir / CAPABILITIES_FILENAME).write_text(json.dumps({"capabilities": capabilities}))
    return pack_dir


def _install(tmp_path: Path, capabilities: list[dict], scripts: dict[str, str]) -> Path:
    """Build a pack source tree, install it, and return the workspace root."""
    artalized_root = tmp_path / "artalized"
    workspace = tmp_path / "ws"
    (workspace / ".artalized").mkdir(parents=True)
    _make_pack_source(artalized_root, "atlas", capabilities, scripts)
    deploy_pack(artalized_root, "atlas", workspace)
    return workspace


def _query_decl(name: str = "branch-graph", script: str = "graph.py") -> dict:
    return {
        "name": name,
        "kind": "query",
        "handler": {"type": "script", "path": f"scripts/{script}"},
    }


def _subscribe_decl(name: str = "branch-graph-live", script: str = "graph.py") -> dict:
    return {
        "name": name,
        "kind": "subscribe",
        "handler": {"type": "script", "path": f"scripts/{script}"},
        "watch": {"type": "git.refs"},
    }


# ---------------------------------------------------------------------------
# Invocation
# ---------------------------------------------------------------------------


class TestScriptHandlerInvocation:
    def test_a_query_capability_returns_its_handler_result(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        envelope = invoke_capability(workspace, "atlas", "branch-graph", {"depth": 2})

        assert envelope["pack"] == "atlas"
        assert envelope["capability"] == "branch-graph"
        assert envelope["kind"] == "query"
        assert envelope["result"]["echoed"] == {"depth": 2}

    def test_params_reach_the_handler_as_a_json_object_on_stdin(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        envelope = invoke_capability(
            workspace, "atlas", "branch-graph", {"a": [1, 2], "b": {"c": True}}
        )

        assert envelope["result"]["echoed"] == {"a": [1, 2], "b": {"c": True}}

    def test_omitted_params_arrive_as_an_empty_object(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        envelope = invoke_capability(workspace, "atlas", "branch-graph")

        assert envelope["result"]["echoed"] == {}

    def test_a_subscribe_capability_invokes_through_the_same_path(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_subscribe_decl()], {"graph.py": ECHO_HANDLER})

        envelope = invoke_capability(workspace, "atlas", "branch-graph-live")

        assert envelope["kind"] == "subscribe"
        assert envelope["result"]["echoed"] == {}

    def test_handler_diagnostics_on_stderr_do_not_corrupt_the_result(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": NOISY_HANDLER})

        envelope = invoke_capability(workspace, "atlas", "branch-graph")

        assert envelope["result"] == {"ok": True}

    def test_the_handler_runs_with_the_workspace_as_its_working_directory(
        self, tmp_path: Path
    ) -> None:
        handler = (
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "json.load(sys.stdin)\n"
            "print(json.dumps({'cwd': os.getcwd()}))\n"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        envelope = invoke_capability(workspace, "atlas", "branch-graph")

        assert Path(envelope["result"]["cwd"]).resolve() == workspace.resolve()

    def test_two_capabilities_may_share_one_handler_script(self, tmp_path: Path) -> None:
        workspace = _install(
            tmp_path,
            [_query_decl(), _subscribe_decl()],
            {"graph.py": ECHO_HANDLER},
        )

        assert invoke_capability(workspace, "atlas", "branch-graph")["kind"] == "query"
        assert invoke_capability(workspace, "atlas", "branch-graph-live")["kind"] == "subscribe"


class TestInvocationFailures:
    def test_an_uninstalled_pack_is_reported_with_a_stable_code(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "absent-pack", "branch-graph")

        assert exc_info.value.code == "pack_not_installed"

    def test_an_undeclared_capability_is_reported_with_a_stable_code(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "not-declared")

        assert exc_info.value.code == "capability_not_declared"
        assert "branch-graph" in exc_info.value.message

    def test_a_failing_handler_surfaces_its_exit_code_and_stderr(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": FAILING_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "handler_failed"
        assert "code 3" in exc_info.value.message
        assert "handler blew up" in exc_info.value.message

    def test_non_json_handler_output_is_rejected(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": NON_JSON_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "invalid_handler_output"

    def test_a_handler_producing_nothing_is_rejected(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": SILENT_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "invalid_handler_output"
        assert "produced no output" in exc_info.value.message

    def test_a_hanging_handler_is_killed_at_its_budget(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": SLOW_HANDLER})

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph", timeout=1)

        assert exc_info.value.code == "handler_timeout"

    def test_a_handler_deleted_after_install_is_reported_as_missing(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        (workspace / ".artalized" / "packs-fetched" / "atlas" / "scripts" / "graph.py").unlink()

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "handler_missing"

    def test_a_declaration_corrupted_after_install_is_reported(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        (workspace / ".artalized" / "packs-fetched" / "atlas" / CAPABILITIES_FILENAME).write_text(
            "{not json"
        )

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "invalid_declaration"


class TestScriptHandlerConfinement:
    """A capability handler is pack-contributed code and runs confined.

    Being invoked out of band -- with no run, no DAG and no node -- changes how
    the handler's result is carried, never how much of the host it may touch.
    These execute a real handler against a real sandbox, because only a real
    execution can show what the handler can actually reach.
    """

    @pytest.fixture
    def host_secret(self, tmp_path: Path) -> Path:
        secret = tmp_path / "host-private.txt"
        secret.write_text("host private data", encoding="utf-8")
        return secret

    def _probe(self, body: str) -> str:
        """Build a handler whose JSON result is what the probe ``body`` observed."""
        return (
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "json.load(sys.stdin)\n"
            f"{body}\n"
            "print(json.dumps({'observed': observed}))\n"
        )

    @requires_sandbox
    def test_a_handler_cannot_read_host_files_outside_the_workspace(
        self, tmp_path: Path, host_secret: Path
    ) -> None:
        handler = self._probe(
            "try:\n"
            f"    observed = open({str(host_secret)!r}).read()\n"
            "except OSError as exc:\n"
            "    observed = 'DENIED'"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        envelope = invoke_capability(workspace, "atlas", "branch-graph")

        assert envelope["result"]["observed"] == "DENIED"

    @requires_sandbox
    def test_a_handler_cannot_modify_host_files_outside_the_workspace(
        self, tmp_path: Path, host_secret: Path
    ) -> None:
        handler = self._probe(
            "try:\n"
            f"    open({str(host_secret)!r}, 'w').write('tampered')\n"
            "    observed = 'WROTE'\n"
            "except OSError:\n"
            "    observed = 'DENIED'"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        invoke_capability(workspace, "atlas", "branch-graph")

        # A write may appear to succeed inside the sandbox's private view of a
        # path; what matters is that the host file is untouched.
        assert host_secret.read_text() == "host private data"

    @requires_sandbox
    def test_a_handler_cannot_reach_another_workspace(self, tmp_path: Path) -> None:
        other = tmp_path / "other-workspace"
        other.mkdir()
        (other / "other-run.txt").write_text("other run data", encoding="utf-8")
        handler = self._probe(
            "try:\n"
            f"    observed = open({str(other / 'other-run.txt')!r}).read()\n"
            "except OSError:\n"
            "    observed = 'DENIED'"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        assert (
            invoke_capability(workspace, "atlas", "branch-graph")["result"]["observed"] == "DENIED"
        )

    @requires_sandbox
    def test_a_handler_does_not_inherit_the_engine_environment(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        monkeypatch.setenv("ARTALIZED_TEST_ENGINE_SECRET", "engine-secret-value")
        handler = self._probe("observed = os.environ.get('ARTALIZED_TEST_ENGINE_SECRET', 'absent')")
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        assert (
            invoke_capability(workspace, "atlas", "branch-graph")["result"]["observed"] == "absent"
        )

    @requires_sandbox
    def test_a_handler_has_no_network_egress(self, tmp_path: Path) -> None:
        handler = self._probe(
            "import socket\n"
            "try:\n"
            "    socket.getaddrinfo('example.com', 80)\n"
            "    observed = 'UP'\n"
            "except OSError:\n"
            "    observed = 'DOWN'"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        assert invoke_capability(workspace, "atlas", "branch-graph")["result"]["observed"] == "DOWN"

    @requires_sandbox
    def test_a_handler_still_reads_and_writes_its_own_workspace(self, tmp_path: Path) -> None:
        handler = self._probe(
            "open('handler-output.txt', 'w').write('written')\n"
            "observed = open('handler-output.txt').read()"
        )
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": handler})

        assert (
            invoke_capability(workspace, "atlas", "branch-graph")["result"]["observed"] == "written"
        )
        assert (workspace / "handler-output.txt").read_text() == "written"

    def test_a_host_without_a_sandbox_refuses_to_run_the_handler(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """Enforcement fails closed rather than falling back to a host spawn."""
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        monkeypatch.setenv("PATH", str(tmp_path / "empty-bin"))

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "branch-graph")

        assert exc_info.value.code == "sandbox_unavailable"


class TestAgentHandlerInvocation:
    """An agent handler resolves through the pack's shipped binding for the capability.

    The AI tool is a real stub executable rather than a mock, so the binding
    lookup, contract resolution and agent-node execution paths all run for real.
    """

    def _install_agent_pack(
        self, tmp_path: Path, *, ai_tool: str, resolve: str = "summarise"
    ) -> Path:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = artalized_root / "packs" / "atlas"
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps({"name": "atlas", "supported_artalized_version": ARTALIZED_VERSION})
        )
        (pack_dir / "contracts").mkdir()
        (pack_dir / "contracts" / "summarise.json").write_text(json.dumps({"name": "summarise"}))
        (pack_dir / "bindings").mkdir()
        (pack_dir / "bindings" / "summary.default.binding.yaml").write_text(
            "binding:\n"
            "  pipeline: summary\n"
            "  profile: default\n"
            f"  ai_tool: {ai_tool}\n"
            "  resolve:\n"
            f"    {resolve}: atlas:summarise\n"
        )
        (pack_dir / CAPABILITIES_FILENAME).write_text(
            json.dumps(
                {
                    "capabilities": [
                        {
                            "name": "summary",
                            "kind": "query",
                            "handler": {"type": "agent", "contract": "summarise"},
                        }
                    ]
                }
            )
        )
        deploy_pack(artalized_root, "atlas", workspace)
        return workspace

    def _stub_ai_tool(self, tmp_path: Path, body: str) -> Path:
        stub = tmp_path / "fake-ai-tool"
        _write_script(stub, body)
        return stub

    def test_an_agent_handler_returns_its_stdout_as_the_result(self, tmp_path: Path) -> None:
        stub = self._stub_ai_tool(
            tmp_path, '#!/usr/bin/env python3\nprint(\'{"summary": "ok"}\')\n'
        )
        workspace = self._install_agent_pack(tmp_path, ai_tool=str(stub))

        envelope = invoke_capability(workspace, "atlas", "summary", {"x": 1})

        assert envelope["result"] == {"summary": "ok"}
        assert envelope["kind"] == "query"

    def test_a_binding_silent_about_the_contract_resolves_it_implicitly(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """A shipped binding never has to spell out the identity mapping.

        The install gate accepts this pack, so invocation must resolve it: a
        binding carrying only `ai_tool` (and, in general, streaming/thinking)
        leaves the handler contract to the same implicit rule a pack pipeline
        takes, while the binding stays authoritative for the executable.
        """
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nprint('{}')\n")
        workspace = self._install_agent_pack(
            tmp_path, ai_tool=str(stub), resolve="a-different-contract"
        )
        resolved: dict = {}

        def _record(node, config, *args, **kwargs):
            resolved["skill"] = node.skill
            resolved["ai_tool"] = config.ai_tool
            return ("{}", None)

        monkeypatch.setattr("artalized_pipeline.capability_invoke.execute_agent_node", _record)

        invoke_capability(workspace, "atlas", "summary")

        assert resolved == {"skill": "atlas:summarise", "ai_tool": str(stub)}

    def test_a_binding_omitting_ai_tool_inherits_it_from_the_manifest(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """REQ-PIPELINE-069: a shipped binding that omits `ai_tool` inherits it
        from the pack manifest, exactly like the no-binding-at-all path
        (`resolution.ai_tool`) already did."""
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nprint('{}')\n")
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = artalized_root / "packs" / "atlas"
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "name": "atlas",
                    "supported_artalized_version": ARTALIZED_VERSION,
                    "ai_tool": str(stub),
                }
            )
        )
        (pack_dir / "contracts").mkdir()
        (pack_dir / "contracts" / "summarise.json").write_text(json.dumps({"name": "summarise"}))
        (pack_dir / "bindings").mkdir()
        # Declares only `resolve` -- no `ai_tool` line at all.
        (pack_dir / "bindings" / "summary.default.binding.yaml").write_text(
            "binding:\n"
            "  pipeline: summary\n"
            "  profile: default\n"
            "  resolve:\n"
            "    summarise: atlas:summarise\n"
        )
        (pack_dir / CAPABILITIES_FILENAME).write_text(
            json.dumps(
                {
                    "capabilities": [
                        {
                            "name": "summary",
                            "kind": "query",
                            "handler": {"type": "agent", "contract": "summarise"},
                        }
                    ]
                }
            )
        )
        deploy_pack(artalized_root, "atlas", workspace)
        resolved: dict = {}

        def _record(node, config, *args, **kwargs):
            resolved["skill"] = node.skill
            resolved["ai_tool"] = config.ai_tool
            return ("{}", None)

        monkeypatch.setattr("artalized_pipeline.capability_invoke.execute_agent_node", _record)

        invoke_capability(workspace, "atlas", "summary")

        assert resolved == {"skill": "atlas:summarise", "ai_tool": str(stub)}

    def test_an_explicit_resolve_entry_still_wins_over_the_implicit_reference(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nprint('{}')\n")
        workspace = self._install_agent_pack(tmp_path, ai_tool=str(stub))
        # REQ-PLATFORM-046: a pack's own binding lives under its own namespace
        # now, not a flat workspace-global directory -- overwrite it there.
        (
            workspace
            / ".artalized"
            / "packs-fetched"
            / "atlas"
            / "bindings"
            / "summary.default.binding.yaml"
        ).write_text(
            "binding:\n"
            "  pipeline: summary\n"
            "  profile: default\n"
            f"  ai_tool: {stub}\n"
            "  resolve:\n"
            "    summarise: other-pack:condense\n"
        )
        resolved: dict = {}

        def _record(node, config, *args, **kwargs):
            resolved["skill"] = node.skill
            return ("{}", None)

        monkeypatch.setattr("artalized_pipeline.capability_invoke.execute_agent_node", _record)

        invoke_capability(workspace, "atlas", "summary")

        assert resolved["skill"] == "other-pack:condense"

    def test_a_binding_removed_after_install_falls_back_and_reports_the_gap(
        self, tmp_path: Path
    ) -> None:
        """Removing the only binding drops the capability onto the implicit path.

        This pack declares no manifest `ai_tool`, so the implicit path has no
        executable and the invocation is refused naming that, not the file.
        """
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nprint('{}')\n")
        workspace = self._install_agent_pack(tmp_path, ai_tool=str(stub))
        # REQ-PLATFORM-046: the pack's own binding lives under its own
        # namespace now, not a flat workspace-global directory.
        (
            workspace
            / ".artalized"
            / "packs-fetched"
            / "atlas"
            / "bindings"
            / "summary.default.binding.yaml"
        ).unlink()

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "summary")

        assert exc_info.value.code == "handler_missing"
        assert "declares no non-empty 'ai_tool'" in exc_info.value.message

    def _install_bindingless_agent_pack(self, tmp_path: Path, *, ai_tool: str | None) -> Path:
        """Install an agent capability whose pack ships no binding for it."""
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = artalized_root / "packs" / "atlas"
        pack_dir.mkdir(parents=True)
        manifest = {"name": "atlas", "supported_artalized_version": ARTALIZED_VERSION}
        if ai_tool is not None:
            manifest["ai_tool"] = ai_tool
        (pack_dir / "manifest.json").write_text(json.dumps(manifest))
        (pack_dir / "contracts").mkdir()
        (pack_dir / "contracts" / "summarise.json").write_text(json.dumps({"name": "summarise"}))
        (pack_dir / CAPABILITIES_FILENAME).write_text(
            json.dumps(
                {
                    "capabilities": [
                        {
                            "name": "summary",
                            "kind": "query",
                            "handler": {"type": "agent", "contract": "summarise"},
                        }
                    ]
                }
            )
        )
        deploy_pack(artalized_root, "atlas", workspace)
        return workspace

    def test_a_pack_shipping_no_binding_resolves_the_contract_to_its_own_pack(
        self, tmp_path: Path
    ) -> None:
        """The configuration the install gate accepts must also be invocable.

        Refusing it here would move the failure right back to first invocation,
        which is the whole point of dereferencing the handler at install.
        """
        stub = self._stub_ai_tool(
            tmp_path,
            "#!/usr/bin/env python3\nimport json, sys\nprint(json.dumps({'argv': sys.argv}))\n",
        )
        workspace = self._install_bindingless_agent_pack(tmp_path, ai_tool=str(stub))

        envelope = invoke_capability(workspace, "atlas", "summary", {"x": 1})

        # argv[0] is the executable the manifest declared: with no binding file
        # in the workspace, nothing else could have named it.
        assert envelope["result"]["argv"][0] == str(stub)

    def test_the_implicit_resolution_names_the_pack_and_the_manifest_tool(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        """The resolved node is the assertion; the agent run itself is not."""
        workspace = self._install_bindingless_agent_pack(tmp_path, ai_tool="claude")
        resolved: dict = {}

        def _record(node, config, *args, **kwargs):
            resolved["skill"] = node.skill
            resolved["ai_tool"] = config.ai_tool
            return ("{}", None)

        monkeypatch.setattr("artalized_pipeline.capability_invoke.execute_agent_node", _record)

        invoke_capability(workspace, "atlas", "summary")

        assert resolved == {"skill": "atlas:summarise", "ai_tool": "claude"}

    def test_a_pack_shipping_no_binding_and_no_manifest_tool_is_refused(
        self, tmp_path: Path
    ) -> None:
        """Nothing names an executable, so there is no way to reach a workflow.

        The install gate refuses this pack, so the declaration is stripped after
        deployment -- the invocation path must hold the same line on its own
        rather than lean on the gate having run.
        """
        workspace = self._install_bindingless_agent_pack(tmp_path, ai_tool="claude")
        deployed = workspace / ".artalized" / "packs-fetched" / "atlas" / "manifest.json"
        manifest = json.loads(deployed.read_text())
        del manifest["ai_tool"]
        deployed.write_text(json.dumps(manifest))

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "summary")

        assert exc_info.value.code == "handler_missing"
        assert "implicitly to 'atlas:summarise'" in exc_info.value.message
        assert "declares no non-empty 'ai_tool'" in exc_info.value.message

    def test_a_corrupt_manifest_is_reported_as_corrupt_at_invocation(self, tmp_path: Path) -> None:
        workspace = self._install_bindingless_agent_pack(tmp_path, ai_tool="claude")
        deployed = workspace / ".artalized" / "packs-fetched" / "atlas" / "manifest.json"
        deployed.write_text('{"name": "atlas", "ai_to')

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "summary")

        assert exc_info.value.code == "handler_missing"
        assert "is not valid JSON" in exc_info.value.message
        assert "declares no non-empty 'ai_tool'" not in exc_info.value.message

    def test_requesting_a_profile_the_capability_does_not_ship_is_refused(
        self, tmp_path: Path
    ) -> None:
        """The two absences stay distinguishable, as they do for a pipeline."""
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nprint('{}')\n")
        workspace = self._install_agent_pack(tmp_path, ai_tool=str(stub))

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "summary", binding_profile="mock")

        assert exc_info.value.code == "handler_missing"
        assert "does not ship binding profile 'mock'" in exc_info.value.message
        assert "['default']" in exc_info.value.message

    def test_a_pack_shipping_only_a_non_default_profile_never_reaches_invocation(
        self, tmp_path: Path
    ) -> None:
        """The gate refuses at install what invocation would have refused later.

        The install gate and the invocation path ask one shared question, so a
        pack that could only ever fail at first call cannot get past deployment
        in the first place.
        """
        from artalized_pipeline.pack_capabilities import CapabilityDeclarationError

        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = artalized_root / "packs" / "atlas"
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps(
                {
                    "name": "atlas",
                    "supported_artalized_version": ARTALIZED_VERSION,
                    "ai_tool": "claude",
                }
            )
        )
        (pack_dir / "contracts").mkdir()
        (pack_dir / "contracts" / "summarise.json").write_text(json.dumps({"name": "summarise"}))
        (pack_dir / "bindings").mkdir()
        (pack_dir / "bindings" / "summary.mock.binding.yaml").write_text(
            "binding:\n  pipeline: summary\n  profile: mock\n  ai_tool: claude\n"
        )
        (pack_dir / CAPABILITIES_FILENAME).write_text(
            json.dumps(
                {
                    "capabilities": [
                        {
                            "name": "summary",
                            "kind": "query",
                            "handler": {"type": "agent", "contract": "summarise"},
                        }
                    ]
                }
            )
        )

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            deploy_pack(artalized_root, "atlas", workspace)

        message = "\n".join(exc_info.value.errors)
        assert "does not ship binding profile 'default'" in message
        assert "['mock']" in message

    def test_a_failing_agent_tool_is_reported_as_a_handler_failure(self, tmp_path: Path) -> None:
        stub = self._stub_ai_tool(tmp_path, "#!/usr/bin/env python3\nimport sys\nsys.exit(2)\n")
        workspace = self._install_agent_pack(tmp_path, ai_tool=str(stub))

        with pytest.raises(CapabilityInvocationError) as exc_info:
            invoke_capability(workspace, "atlas", "summary")

        assert exc_info.value.code == "handler_failed"


class TestExecutableBitIsPartOfTheInstallGate:
    def test_a_non_executable_handler_is_refused_at_install(self, tmp_path: Path) -> None:
        from artalized_pipeline.pack_capabilities import CapabilityDeclarationError

        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack_source(
            artalized_root,
            "atlas",
            [_query_decl()],
            {"graph.py": ECHO_HANDLER},
            executable=False,
        )

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            deploy_pack(artalized_root, "atlas", workspace)

        assert "not executable" in "\n".join(exc_info.value.errors)

    def test_deployment_preserves_the_executable_bit(self, tmp_path: Path) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})

        deployed = workspace / ".artalized" / "packs-fetched" / "atlas" / "scripts" / "graph.py"
        assert os.access(deployed, os.X_OK)


# ---------------------------------------------------------------------------
# The CLI entry point (the boundary the server crosses)
# ---------------------------------------------------------------------------


class TestCapabilityInvokeCommand:
    def _argv(self, workspace: Path, *extra: str) -> list[str]:
        return [
            "artalized-engine",
            "capability-invoke",
            "atlas",
            "branch-graph",
            "--workspace",
            str(workspace),
            *extra,
        ]

    def test_it_prints_the_envelope_as_json_on_stdout(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        monkeypatch.setattr("sys.argv", self._argv(workspace, "--params", '{"depth": 1}'))

        main()

        envelope = json.loads(capsys.readouterr().out)
        assert envelope["pack"] == "atlas"
        assert envelope["capability"] == "branch-graph"
        assert envelope["result"]["echoed"] == {"depth": 1}

    def test_stdout_carries_the_envelope_alone_even_when_the_handler_logs(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": NOISY_HANDLER})
        monkeypatch.setattr("sys.argv", self._argv(workspace))

        main()

        assert json.loads(capsys.readouterr().out)["result"] == {"ok": True}

    def test_a_failing_handler_exits_one_with_a_coded_error_envelope(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": FAILING_HANDLER})
        monkeypatch.setattr("sys.argv", self._argv(workspace))

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        captured = capsys.readouterr()
        assert json.loads(captured.out)["error"]["code"] == "handler_failed"
        assert "capability-invoke" in captured.err

    def test_an_undeclared_capability_exits_one_with_its_code(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized-engine",
                "capability-invoke",
                "atlas",
                "absent",
                "--workspace",
                str(workspace),
            ],
        )

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert json.loads(capsys.readouterr().out)["error"]["code"] == "capability_not_declared"

    def test_a_missing_workspace_is_refused(self, tmp_path: Path, monkeypatch, capsys) -> None:
        monkeypatch.setattr("sys.argv", self._argv(tmp_path / "absent"))

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert "workspace directory not found" in capsys.readouterr().err

    def test_malformed_params_json_is_refused(self, tmp_path: Path, monkeypatch, capsys) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        monkeypatch.setattr("sys.argv", self._argv(workspace, "--params", "{not json"))

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert "not valid JSON" in capsys.readouterr().err

    def test_non_object_params_are_refused(self, tmp_path: Path, monkeypatch, capsys) -> None:
        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        monkeypatch.setattr("sys.argv", self._argv(workspace, "--params", "[1, 2]"))

        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert "must be a JSON object" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# REQ-PLATFORM-031: a first-party pack's handler is never installed
# ---------------------------------------------------------------------------


HANDLER_READING_ITS_PACK = """#!/usr/bin/env python3
import json, sys, pathlib
json.load(sys.stdin)
payload = (pathlib.Path(__file__).parent / "data.txt").read_text().strip()
print(json.dumps({"payload": payload}))
"""


def _ship_platform_capability_pack(tmp_path: Path, monkeypatch, pack: str = "atlas") -> Path:
    """Publish a capability-declaring pack on the platform and return the workspace.

    Nothing is installed into the workspace: that is the state
    REQ-PLATFORM-031 produces and the one the handler has to run in.
    """
    pack_source = tmp_path / "platform" / "packs"
    pack_dir = pack_source / pack
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(
        json.dumps({"name": pack, "supported_artalized_version": ARTALIZED_VERSION})
    )
    _write_script(pack_dir / "scripts" / "graph.py", HANDLER_READING_ITS_PACK)
    (pack_dir / "scripts" / "data.txt").write_text("pack payload\n")
    (pack_dir / CAPABILITIES_FILENAME).write_text(json.dumps({"capabilities": [_query_decl()]}))
    # A sibling pack the grant must not reach.
    sibling = pack_source / "reference"
    sibling.mkdir(parents=True)
    (sibling / "secret.txt").write_text("sibling data\n")
    monkeypatch.setenv("ARTALIZED_PACK_SOURCE", str(pack_source))
    workspace = tmp_path / "ws"
    (workspace / ".artalized").mkdir(parents=True)
    return workspace


class TestPlatformResolvedCapabilityHandler:
    """AC-004 applies to the capability path, not only to pipeline nodes."""

    def test_the_policy_binds_exactly_the_handlers_own_pack(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        from artalized_pipeline import capability_invoke

        workspace = _ship_platform_capability_pack(tmp_path, monkeypatch)
        pack_source = tmp_path / "platform" / "packs"
        script = pack_source / "atlas" / "scripts" / "graph.py"

        policy = capability_invoke._handler_policy(
            workspace, 30, script, home_dir=tmp_path / "home"
        )

        assert policy.readable_paths == (pack_source / "atlas",)

    def test_a_workspace_local_handler_needs_no_grant(self, tmp_path: Path) -> None:
        from artalized_pipeline import capability_invoke

        workspace = _install(tmp_path, [_query_decl()], {"graph.py": ECHO_HANDLER})
        script = workspace / ".artalized" / "packs-fetched" / "atlas" / "scripts" / "graph.py"

        policy = capability_invoke._handler_policy(
            workspace, 30, script, home_dir=tmp_path / "home"
        )

        assert policy.readable_paths == ()

    @requires_sandbox
    def test_a_platform_resolved_handler_runs_and_reads_its_own_pack(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        workspace = _ship_platform_capability_pack(tmp_path, monkeypatch)

        envelope = invoke_capability(workspace, "atlas", "branch-graph")

        assert envelope["result"] == {"payload": "pack payload"}

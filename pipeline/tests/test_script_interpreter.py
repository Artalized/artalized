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

"""A ``script`` node's ``interpreter: platform`` and the startup import check
(REQ-PIPELINE-139)."""

import os
import stat
import subprocess
import sys
import textwrap
import venv
from pathlib import Path

import pytest

import artalized_pipeline
from artalized_pipeline import runner
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.models import NodeType, PipelineNode, ScriptInterpreter
from artalized_pipeline.runner import NodeExecutionError, execute_script_node
from artalized_pipeline.sandbox import sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(), reason="this host has no usable sandbox"
)

_PRINT_INTERPRETER = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import sys

    import artalized_pipeline

    print(sys.executable)
    print(artalized_pipeline.__file__)
    """
)
_IMPORTS_PLATFORM = "#!/usr/bin/env python3\nimport artalized_pipeline\n"


def _write_script(workspace: Path, source: str, name: str = "scripts/probe.py") -> Path:
    script = workspace / name
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(source)
    script.chmod(0o755)
    return script


def _write_pipeline(workspace: Path, node_yaml: str, name: str = "check") -> Path:
    path = workspace / ".artalized" / "pipelines" / f"{name}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    node = textwrap.indent(textwrap.dedent(node_yaml), " " * 6)
    path.write_text(
        f"pipeline:\n  id: {name}\n  nodes:\n"
        f"    begin:\n      type: start\n      run_lane: main\n"
        f"    run:\n{node}      input:\n        upstream_output: ${{nodes.begin.output}}\n"
    )
    return path


def build_console_script_venv(root: Path, command: str) -> str:
    """Build a venv holding a console script and a platform module only its interpreter imports.

    Returns a script source that names the venv's interpreter and imports that module.
    Confined, the venv is visible only to a node granted ``command``.
    """
    venv.create(root, symlinks=True)
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    (root / "lib" / version / "site-packages" / "artalized_fixture.py").write_text("")
    console_script = root / "bin" / command
    console_script.write_text(f"#!{root}/bin/python\n")
    console_script.chmod(console_script.stat().st_mode | stat.S_IXUSR)
    return f"#!{root}/bin/python\nimport artalized_fixture\n"


def _stub_python3_first_on_path(tmp_path: Path, monkeypatch) -> None:
    """Put a ``python3`` that cannot import anything first on the host PATH."""
    stub = _write_script(
        tmp_path, "#!/bin/sh\necho 'ModuleNotFoundError' >&2\nexit 1\n", "stub-bin/python3"
    )
    monkeypatch.setenv("PATH", f"{stub.parent}{os.pathsep}{os.environ['PATH']}")


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def unconfined_with_stub_python(tmp_path: Path, monkeypatch) -> None:
    """The node receives the host PATH, on which ``python3`` cannot import the platform."""
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    _stub_python3_first_on_path(tmp_path, monkeypatch)


def _platform_node() -> PipelineNode:
    return PipelineNode(
        id="run",
        type=NodeType.SCRIPT,
        script="scripts/probe.py",
        interpreter=ScriptInterpreter.PLATFORM,
    )


class TestInterpreterDeclaration:
    @pytest.mark.parametrize(
        ("node_yaml", "reason"),
        [
            (
                "type: agent\nprompt: Say hi.\ninterpreter: platform\n",
                "only valid on 'script' nodes",
            ),
            (
                "type: script\nscript: scripts/probe.py\ninterpreter: system\n",
                "must be one of 'platform'",
            ),
            ("type: script\ncommand: echo hi\ninterpreter: platform\n", "'command:' node"),
            ("type: script\nscript: echo hi\ninterpreter: platform\n", "inline 'script:' body"),
        ],
        ids=["node-type", "value", "command-node", "inline-body"],
    )
    def test_refused_at_startup_naming_the_node(self, workspace, node_yaml, reason):
        _write_script(workspace, _IMPORTS_PLATFORM)
        pipeline = _write_pipeline(workspace, node_yaml)

        with pytest.raises((ValueError, PipelineStartupError)) as raised:
            validate_pipeline_startup(workspace, pipeline)

        assert "node 'run'" in str(raised.value)
        assert reason in str(raised.value)


class TestPlatformInterpreterRuns:
    def _assert_ran_under_the_engine(self, output: str) -> None:
        interpreter, package_file = output.split()
        assert interpreter == sys.executable
        assert Path(package_file) == Path(artalized_pipeline.__file__)

    def test_shebang_python_on_path_is_not_used(self, workspace, unconfined_with_stub_python):
        _write_script(workspace, _PRINT_INTERPRETER)

        self._assert_ran_under_the_engine(execute_script_node(_platform_node(), workspace))

    def test_a_node_without_the_field_keeps_its_shebang(
        self, workspace, unconfined_with_stub_python
    ):
        _write_script(workspace, _PRINT_INTERPRETER)
        node = PipelineNode(id="run", type=NodeType.SCRIPT, script="scripts/probe.py")

        with pytest.raises(NodeExecutionError, match="ModuleNotFoundError"):
            execute_script_node(node, workspace)

    @requires_sandbox
    def test_imports_the_platform_inside_the_sandbox(self, workspace, monkeypatch):
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        _write_script(workspace, _PRINT_INTERPRETER)

        self._assert_ran_under_the_engine(execute_script_node(_platform_node(), workspace))

    @requires_sandbox
    def test_imports_the_platform_from_an_installed_engine(
        self, workspace, non_editable_engine_bin, monkeypatch
    ):
        """A venv install with a symlinked interpreter, the layout of a uv tool."""
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        _write_script(workspace, _PRINT_INTERPRETER)
        driver = textwrap.dedent(
            f"""\
            from pathlib import Path
            from artalized_pipeline.models import NodeType, PipelineNode, ScriptInterpreter
            from artalized_pipeline.runner import execute_script_node

            node = PipelineNode(
                id="run", type=NodeType.SCRIPT, script="scripts/probe.py",
                interpreter=ScriptInterpreter.PLATFORM,
            )
            print(execute_script_node(node, Path({str(workspace)!r})))
            """
        )
        engine_python = non_editable_engine_bin / "python"

        completed = subprocess.run(
            [str(engine_python), "-I", "-c", driver],
            cwd=workspace,
            capture_output=True,
            text=True,
            check=False,
        )

        assert completed.returncode == 0, completed.stderr
        interpreter, package_file = completed.stdout.split()
        assert interpreter == str(engine_python)
        assert Path(package_file).is_relative_to(non_editable_engine_bin.parent)

    @pytest.mark.parametrize(
        ("target", "attribute", "named"),
        [
            (sys, "executable", "no-such-python"),
            (runner, "_PLATFORM_PACKAGE_ROOT", "no-such-package"),
        ],
        ids=["interpreter", "package-root"],
    )
    def test_a_missing_runtime_part_is_named(
        self, workspace, tmp_path, monkeypatch, target, attribute, named
    ):
        _write_script(workspace, _PRINT_INTERPRETER)
        missing = tmp_path / named
        monkeypatch.setattr(
            target, attribute, str(missing) if attribute == "executable" else missing
        )

        with pytest.raises(NodeExecutionError) as raised:
            execute_script_node(_platform_node(), workspace)

        assert str(missing) in str(raised.value)
        assert "probe.py" not in str(raised.value)


class TestPlatformImportStartupCheck:
    _NODE = "type: script\nscript: scripts/probe.py\n"

    def test_an_interpreter_that_cannot_import_is_refused(
        self, workspace, unconfined_with_stub_python
    ):
        _write_script(workspace, _IMPORTS_PLATFORM)
        pipeline = _write_pipeline(workspace, self._NODE)

        with pytest.raises(PipelineStartupError) as raised:
            validate_pipeline_startup(workspace, pipeline)

        message = str(raised.value)
        for part in ("node 'run'", "scripts/probe.py", "stub-bin/python3"):
            assert part in message
        assert "'artalized_pipeline'" in message
        assert "interpreter: platform" in message

    @pytest.mark.parametrize(
        ("source", "node_yaml"),
        [
            (_IMPORTS_PLATFORM, _NODE + "interpreter: platform\n"),
            ("#!/usr/bin/env python3\nimport json\n", _NODE),
        ],
        ids=["declares-platform", "imports-nothing-of-the-platform"],
    )
    def test_starts(self, workspace, unconfined_with_stub_python, source, node_yaml):
        _write_script(workspace, source)

        validate_pipeline_startup(workspace, _write_pipeline(workspace, node_yaml))

    def test_a_path_interpreter_that_can_import_starts(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        engine_bin = Path(sys.executable).parent
        monkeypatch.setenv("PATH", f"{engine_bin}{os.pathsep}{os.environ['PATH']}")
        _write_script(workspace, _IMPORTS_PLATFORM)

        validate_pipeline_startup(workspace, _write_pipeline(workspace, self._NODE))

    @requires_sandbox
    def test_the_sandbox_path_is_judged_in_enforced_mode(self, workspace, monkeypatch):
        """The engine's own venv on the host PATH is not on the sandbox PATH."""
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        engine_bin = Path(sys.executable).parent
        monkeypatch.setenv("PATH", f"{engine_bin}{os.pathsep}{os.environ['PATH']}")
        _write_script(workspace, _IMPORTS_PLATFORM)

        with pytest.raises(PipelineStartupError, match="cannot import"):
            validate_pipeline_startup(workspace, _write_pipeline(workspace, self._NODE))

    def test_a_py_file_without_a_python_shebang_is_refused(
        self, workspace, unconfined_with_stub_python
    ):
        _write_script(workspace, "import artalized_pipeline\n")

        with pytest.raises(PipelineStartupError, match="'/bin/sh' cannot import"):
            validate_pipeline_startup(workspace, _write_pipeline(workspace, self._NODE))

    def test_a_subpipeline_is_refused_before_the_run_starts(
        self, workspace, unconfined_with_stub_python
    ):
        _write_script(workspace, _IMPORTS_PLATFORM)
        _write_pipeline(workspace, self._NODE, name="child")
        parent = _write_pipeline(workspace, "type: pipeline\npipeline: child\n", name="parent")

        with pytest.raises(PipelineStartupError, match="pipeline 'child': node 'run'"):
            validate_pipeline_startup(workspace, parent)

    @requires_sandbox
    @pytest.mark.parametrize("order", [("granted", "plain"), ("plain", "granted")])
    def test_nodes_with_different_grants_are_probed_separately(
        self, workspace, tmp_path, monkeypatch, order
    ):
        """One node's probe result is not reused for a node that holds other executables."""
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        source = build_console_script_venv(tmp_path / "tool-venv", "artalized")
        monkeypatch.setenv("PATH", f"{tmp_path / 'tool-venv' / 'bin'}{os.pathsep}/usr/bin:/bin")
        _write_script(workspace, source)
        grant = "      capabilities:\n        executables: [artalized]\n"
        nodes = "".join(
            f"    {name}:\n      type: script\n      script: scripts/probe.py\n"
            f"{grant if name == 'granted' else ''}"
            f"      input:\n        upstream_output: ${{nodes.begin.output}}\n"
            for name in order
        )
        pipeline = workspace / ".artalized" / "pipelines" / "two.yaml"
        pipeline.parent.mkdir(parents=True)
        pipeline.write_text(
            "pipeline:\n  id: two\n  nodes:\n"
            f"    begin:\n      type: start\n      run_lane: main\n{nodes}"
        )

        with pytest.raises(PipelineStartupError) as raised:
            validate_pipeline_startup(workspace, pipeline)

        assert "node 'plain'" in str(raised.value)
        assert "node 'granted'" not in str(raised.value)

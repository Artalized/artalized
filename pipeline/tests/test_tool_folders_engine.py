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

"""Steps run through the engine, in the real sandbox, with the owner's approved tool folders."""

from __future__ import annotations

import json
import os
import shlex
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import (
    PipelineStartupError,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.runner import ScriptNodeExitError
from artalized_pipeline.sandbox import sandbox_available
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.tool_folders import approvals_path, approve_folders, revoke_folders
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double, write_contract

pytestmark = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

_MARKER = "MARKER-FROM-MYTOOL"
_TOOL_NOT_FOUND_EXIT_CODE = 127


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.setenv("ARTALIZED_SANDBOX", "enforced")
    return home


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """The workspace that ``run_agent_pipeline`` uses as well, which creates it itself."""
    return tmp_path / "workspace"


def _install_tool(path: Path, body: str = f"echo {_MARKER}") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    path.chmod(0o755)


def _run_script(workspace: Path, script: str) -> str:
    """Run a pipeline of one script node and return what the script printed."""
    _run_node(workspace, f"{{\n{script}\n}} > printed.txt 2>&1")
    return (workspace / "printed.txt").read_text(encoding="utf-8")


def _run_node(workspace: Path, script: str) -> None:
    workspace.mkdir(exist_ok=True)
    pipeline_path = workspace / "tools-test.yaml"
    node = {"type": "script", "script": script}
    pipeline_path.write_text(
        yaml.dump({"pipeline": {"id": "tools-test", "nodes": {"use": node}}}), encoding="utf-8"
    )
    # A new state database, so a second run in one test is not a resume of the first.
    database = workspace / f"state-{len(list(workspace.glob('state-*.db')))}.db"
    run_pipeline("tools-test", pipeline_path, workspace, SQLiteStateStore(database))


def _assert_tool_is_not_found(workspace: Path) -> None:
    with pytest.raises(ScriptNodeExitError) as failure:
        _run_script(workspace, "mytool")
    assert failure.value.returncode == _TOOL_NOT_FOUND_EXIT_CODE
    assert "mytool: not found" in (workspace / "printed.txt").read_text(encoding="utf-8")


def _run_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shell_command: str
) -> tuple[int, str]:
    """Run one agent node whose assistant runs ``shell_command``; return its exit code and output."""
    assistant = f"""
import json, subprocess
done = subprocess.run(["sh", "-c", {shell_command!r}], capture_output=True, text=True)
with open("shell.json", "w") as handle:
    json.dump([done.returncode, done.stdout + done.stderr], handle)
print("done")
"""
    with register_cli_double(TOOL_NAME):
        run_agent_pipeline(
            tmp_path,
            monkeypatch,
            {"use": {"type": "agent", "prompt": "Use the tool."}},
            assistant,
            sandbox_mode="enforced",
        )
    exit_code, output = json.loads((tmp_path / "workspace" / "shell.json").read_text())
    return exit_code, output


def test_script_node_runs_an_approved_tool_by_name(home: Path, workspace: Path) -> None:
    _install_tool(home / "tools" / "demo" / "bin" / "mytool")
    approve_folders(workspace, [home / "tools" / "demo"])

    assert _MARKER in _run_script(workspace, "mytool")


def test_agent_shell_runs_an_approved_tool_by_name(
    home: Path, workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_tool(home / "tools" / "demo" / "bin" / "mytool")
    approve_folders(workspace, [home / "tools" / "demo"])

    assert _run_agent(tmp_path, monkeypatch, "mytool") == (0, f"{_MARKER}\n")


def test_venv_python_that_links_through_an_alias_runs(home: Path, workspace: Path) -> None:
    """The layout uv makes: the environment names an unversioned link beside the real folder."""
    pythons = home / ".local" / "share" / "uv" / "python"
    installation = pythons / "cpython-3.12.1-x"
    _install_tool(installation / "bin" / "python3.12", "echo Python 3.12.1")
    (installation / "lib").mkdir()
    (installation / "lib" / "version").write_text("LIBRARY-FOUND\n", encoding="utf-8")
    alias = pythons / "cpython-3.12-x"
    alias.symlink_to(installation)
    environment = workspace / ".venv"
    (environment / "bin").mkdir(parents=True)
    (environment / "pyvenv.cfg").write_text(f"home = {alias}/bin\n", encoding="utf-8")
    (environment / "bin" / "python").symlink_to(alias / "bin" / "python3.12")
    approve_folders(workspace, [installation])

    # A real Python looks for its library beside the path the environment names. The workspace
    # has no git, so the link also counts as an owner link, which must not make its target writable.
    printed = _run_script(
        workspace,
        f".venv/bin/python -V && cat {alias}/lib/version\n"
        "test -w .venv/bin/python || echo PYTHON_IS_READ_ONLY",
    )

    assert printed.splitlines() == ["Python 3.12.1", "LIBRARY-FOUND", "PYTHON_IS_READ_ONLY"]


def test_approved_folder_is_read_only_and_the_rest_of_home_is_absent(
    home: Path, workspace: Path
) -> None:
    demo = home / "tools" / "demo"
    other = home / "tools" / "other"
    _install_tool(demo / "bin" / "mytool")
    _install_tool(other / "bin" / "othertool")
    (home / "tools" / "beside.txt").write_text("private", encoding="utf-8")
    approve_folders(workspace, [demo])
    approve_folders(home / "other-project", [other])

    printed = _run_script(
        workspace,
        f"touch {demo}/created || echo WRITE_REFUSED\n"
        f"cat {home}/tools/beside.txt || echo SIBLING_ABSENT\n"
        f"ls {other} || echo OTHER_PROJECT_ABSENT\n"
        f"ls {home}/tools",
    )

    assert "Read-only file system" in printed
    assert "WRITE_REFUSED" in printed
    assert "SIBLING_ABSENT" in printed
    assert "OTHER_PROJECT_ABSENT" in printed
    assert printed.splitlines()[-1] == "demo"
    assert not (demo / "created").exists()


def test_step_cannot_approve_a_folder_for_itself(
    home: Path, workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools = home / "tools" / "demo"
    _install_tool(tools / "bin" / "mytool")
    approve_folders(home / "other-project", [tools])
    before = approvals_path().read_bytes()
    forged = json.dumps({str(workspace): [str(tools)]})

    _run_agent(
        tmp_path,
        monkeypatch,
        f'for folder in {home}/.artalized "$HOME/.artalized" .artalized; do '
        f"mkdir -p $folder; echo '{forged}' > $folder/tool-folders.json; done",
    )

    # The forged copy inside the workspace shows that the step did run its commands.
    assert json.loads((workspace / ".artalized" / "tool-folders.json").read_text()) == json.loads(
        forged
    )
    assert approvals_path().read_bytes() == before
    _assert_tool_is_not_found(workspace)


def test_revoked_folder_is_gone_from_the_next_step(home: Path, workspace: Path) -> None:
    tools = home / "tools" / "demo"
    _install_tool(tools / "bin" / "mytool")
    approve_folders(workspace, [tools])
    assert _MARKER in _run_script(workspace, "mytool")

    revoke_folders(workspace, [tools])

    _assert_tool_is_not_found(workspace)


def test_stale_folder_leaves_the_step_running_with_a_warning(
    home: Path, workspace: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    missing = home / "tools" / "missing"
    approve_folders(workspace, [missing])

    assert "still running" in _run_script(workspace, "echo still running")

    warning = capfd.readouterr().err
    assert str(missing) in warning
    assert "missing" in warning.replace(str(missing), "")


@pytest.mark.parametrize(
    "nodes",
    [
        {"use": {"type": "script", "script": "true"}},
        {"use": {"type": "agent", "prompt": "Do nothing."}},
        {
            "use": {"type": "agent_router", "contract": "route", "additional_context": "Which?"},
            "after": {
                "type": "script",
                "script": "true",
                "input": {"route": "${nodes.use.done}"},
            },
        },
    ],
    ids=lambda nodes: nodes["use"]["type"],
)
def test_stale_folder_warning_is_kept_with_the_step(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nodes: dict[str, dict]
) -> None:
    """The server hides the engine's own stderr, so the run record has to carry the warning."""
    missing = home / "tools" / "missing"
    approve_folders(tmp_path / "workspace", [missing])
    write_contract(tmp_path / "workspace", "route")

    with register_cli_double(TOOL_NAME):
        store, run_id = run_agent_pipeline(
            tmp_path,
            monkeypatch,
            nodes,
            'print("done")',
            sandbox_mode="enforced",
            resolve={"route": "route"},
        )

    chunks = store.list_output_chunks_for_run(run_id)
    warned = [
        chunk["node_run_id"]
        for chunk in chunks
        if chunk["stream"] == "stderr" and f"{missing} is left out" in chunk["content"]
    ]
    assert len(warned) == len(set(warned)) == len(nodes)


def test_startup_probe_finds_an_interpreter_in_an_approved_folder(
    home: Path, workspace: Path, non_editable_engine_bin: Path
) -> None:
    """The check before a run resolves the interpreter on the PATH the node will receive."""
    # No system directory has this version, so only the approved folder can provide it.
    interpreter = "python3.999"
    tools = home / "tools" / "demo"
    engine_python = non_editable_engine_bin / "python"
    _install_tool(tools / "bin" / interpreter, f'exec {engine_python} "$@"')
    workspace.mkdir()
    script = workspace / "probe.py"
    script.write_text(
        f"#!/usr/bin/env {interpreter}\nimport artalized_pipeline\n", encoding="utf-8"
    )
    script.chmod(0o755)
    pipeline_path = workspace / "probe-test.yaml"
    nodes = {"use": {"type": "script", "script": script.name}}
    pipeline_path.write_text(
        yaml.dump({"pipeline": {"id": "probe-test", "nodes": nodes}}), encoding="utf-8"
    )

    with pytest.raises(PipelineStartupError, match="cannot import"):
        validate_pipeline_startup(workspace, pipeline_path)

    # The environment's Python can link into an installation folder of its own, as uv's does.
    installation = engine_python.resolve().parent.parent
    approve_folders(workspace, [tools, non_editable_engine_bin.parent, installation])

    validate_pipeline_startup(workspace, pipeline_path)


_APPROVE_COMMAND = ["artalized", "project", "tools", "approve", "--project"]


def _put_on_engine_path(monkeypatch: pytest.MonkeyPatch, *folders: Path) -> None:
    monkeypatch.setenv("PATH", os.pathsep.join([*map(str, folders), os.environ["PATH"]]))


def _failure_message(workspace: Path, script: str) -> str:
    with pytest.raises(ScriptNodeExitError) as failure:
        _run_node(workspace, script)
    assert failure.value.returncode == _TOOL_NOT_FOUND_EXIT_CODE
    return str(failure.value)


def _hinted_folders(message: str, workspace: Path) -> list[Path]:
    """Return the folders of the one approve command in the failure message."""
    commands = [
        shlex.split(line)
        for line in message.splitlines()
        if line.strip().startswith("artalized project tools approve")
    ]
    assert len(commands) == 1, message
    assert commands[0][:6] == [*_APPROVE_COMMAND, str(workspace)]
    return [Path(folder) for folder in commands[0][6:]]


def test_failure_names_a_stale_folder_that_was_left_out(home: Path, workspace: Path) -> None:
    missing = home / "tools" / "missing"
    approve_folders(workspace, [missing])

    message = _failure_message(workspace, "mytool")

    assert f"{missing} is left out of this step: it is missing" in message


def test_stored_failure_keeps_the_hint_and_the_warning_after_much_output(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The stored reason is cut at the end, so the step's own output must come last."""
    missing = home / "tools" / "missing"
    approve_folders(tmp_path / "workspace", [missing])
    script = "for i in $(seq 400); do echo building part $i; done; PATH=/nowhere; ls"

    store, run_id = run_agent_pipeline(
        tmp_path,
        monkeypatch,
        {"use": {"type": "script", "script": script}},
        "",
        allow_node_failure=True,
        sandbox_mode="enforced",
    )

    [node_run] = store.list_node_runs(run_id)
    reason = node_run["failure_reason"]
    assert reason.endswith("[truncated]")
    assert len(_hinted_folders(reason, tmp_path / "workspace")) == 1
    assert f"{missing} is left out of this step" in reason
    assert "building part 1\n" in reason


def test_hint_for_a_home_tool_names_what_makes_it_run(
    home: Path, workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    commands = home / "my tools" / "demo" / "bin"
    _install_tool(commands / "mytool")
    _put_on_engine_path(monkeypatch, commands)

    message = _failure_message(workspace, "mytool")

    assert "'mytool'" in message
    assert str(commands) in message
    folders = _hinted_folders(message, workspace)
    assert folders == [commands]
    approve_folders(workspace, folders)
    assert _MARKER in _run_script(workspace, "mytool")


def test_hint_for_a_linked_tool_includes_its_installation(
    home: Path, workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installation = home / "installations" / "demo-1.0"
    _install_tool(installation / "bin" / "mytool", f"cat {installation}/lib/marker")
    (installation / "lib").mkdir()
    (installation / "lib" / "marker").write_text(_MARKER, encoding="utf-8")
    links = home / "links"
    links.mkdir()
    (links / "mytool").symlink_to(installation / "bin" / "mytool")
    _put_on_engine_path(monkeypatch, links)

    message = _failure_message(workspace, "mytool")

    assert str(links) in message
    folders = _hinted_folders(message, workspace)
    assert folders == [links, installation]
    approve_folders(workspace, folders)
    assert _MARKER in _run_script(workspace, "mytool")


def test_hint_for_a_node_modules_tool_includes_its_node(
    home: Path, workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = home / "npm-global"
    package = prefix / "lib" / "node_modules" / "mypackage"
    script = package / "dist" / "cli.js"
    script.parent.mkdir(parents=True)
    # A name no system directory has, so a Node on the test host changes nothing.
    script.write_text("#!/usr/bin/env mynode\n", encoding="utf-8")
    script.chmod(0o755)
    (package / "package.json").write_text(_MARKER, encoding="utf-8")
    (prefix / "bin").mkdir()
    (prefix / "bin" / "mytool").symlink_to("../lib/node_modules/mypackage/dist/cli.js")
    node = home / "node-22" / "bin"
    # The stand-in reads what the real one would: the package file above the script.
    _install_tool(node / "mynode", 'cat "$(dirname "$(realpath "$1")")/../package.json"')
    _put_on_engine_path(monkeypatch, prefix / "bin", node)

    folders = _hinted_folders(_failure_message(workspace, "mytool"), workspace)

    assert folders == [prefix, node]
    approve_folders(workspace, folders)
    assert _MARKER in _run_script(workspace, "mytool")


def test_hint_for_an_interpreter_that_env_does_not_find(
    home: Path, workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    commands = home / "node-22" / "bin"
    _install_tool(commands / "mynode")
    _put_on_engine_path(monkeypatch, commands)
    workspace.mkdir()
    script = workspace / "build.js"
    script.write_text("#!/usr/bin/env mynode\n", encoding="utf-8")
    script.chmod(0o755)

    message = _failure_message(workspace, "./build.js")

    assert "'mynode'" in message
    folders = _hinted_folders(message, workspace)
    assert folders == [commands]
    approve_folders(workspace, folders)
    assert _MARKER in _run_script(workspace, "./build.js")


def test_hint_for_a_tool_the_step_already_sees_blames_its_path(home: Path, workspace: Path) -> None:
    message = _failure_message(workspace, "PATH=/nowhere; ls")

    assert len(_hinted_folders(message, workspace)) == 1
    assert "own PATH" in message


def test_no_hint_for_a_command_missing_on_the_host(home: Path, workspace: Path) -> None:
    message = _failure_message(workspace, "no-such-tool-anywhere")

    assert "no-such-tool-anywhere: not found" in message
    assert "tools approve" not in message


def test_no_hint_when_the_sandbox_is_disabled(
    home: Path, workspace: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

    assert "tools approve" not in _failure_message(workspace, "PATH=/nowhere; ls")

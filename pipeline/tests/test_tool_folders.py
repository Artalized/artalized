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

"""Tests for the owner's tool folder approvals: the file, the refusal rules and the step policy."""

from __future__ import annotations

import json
import os
import shlex
import sqlite3
import stat
from pathlib import Path

import pytest

from artalized_pipeline.runner import _extension_policy
from artalized_pipeline.sandbox import (
    _SANDBOX_BASELINE_PATH,
    SandboxPolicy,
    build_sandbox_argv,
)
from artalized_pipeline.tool_folders import (
    ApprovalsFileError,
    approvals_path,
    approve_folders,
    load_approvals,
    missing_tool_hint,
    refusal_reason,
    resolve_folder,
    revoke_folders,
    with_approved_tool_folders,
)


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A home folder reached through a link, so its written and resolved forms differ."""
    real_home = tmp_path / "homes" / "owner"
    real_home.mkdir(parents=True)
    written_home = tmp_path / "home-link"
    written_home.symlink_to(real_home)
    monkeypatch.setenv("HOME", str(written_home))
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    return real_home


def _reason(folder: Path | str, **known: list[Path]) -> str | None:
    return refusal_reason(
        resolve_folder(folder),
        workspaces=known.get("workspaces", []),
        config_roots=known.get("config_roots", []),
    )


@pytest.mark.parametrize(
    ("folder", "expected"),
    [
        ("~", "home folder"),
        ("~/..", "home folder"),
        ("/", "home folder"),
        ("~/.artalized", "platform's own data"),
        ("~/.artalized/projects/one", "platform's own data"),
        ("~/.ssh", "~/.ssh"),
        ("~/.ssh/keys", "~/.ssh"),
        ("~/.claude/local", "~/.claude"),
        ("~/.config", "~/.config/"),
        ("~/.local", "~/.local/share/keyrings"),
        ("~/.cargo", "~/.cargo/credentials"),
        ("~/.local/share/uv", "~/.local/share/uv/credentials"),
        ("/usr", "system directory"),
        ("/usr/bin", "system directory"),
        ("/usr/local/bin", "system directory"),
        ("/bin", "system directory"),
        ("/opt", "system directory"),
        ("/tmp", "system directory"),
        ("/etc/ssl", "system directory"),
        ("/var/lib/service", "system directory"),
        ("~/tools:/etc", "':'"),
    ],
)
def test_refusal_of_an_unsafe_folder(home: Path, folder: str, expected: str) -> None:
    reason = _reason(folder)
    assert reason is not None
    assert expected in reason


@pytest.mark.parametrize(
    "folder",
    [
        "~/.local/bin",
        "~/.cargo/bin",
        "~/.local/share/uv/python/cpython-3.12",
        "~/.nvm/versions/node/v22.0.0",
        "~/.rustup/toolchains/stable",
        "~/.sshfs-tools",
        "/opt/node",
        "/usr/local/go",
    ],
)
def test_refusal_spares_a_tool_folder(home: Path, folder: str) -> None:
    assert _reason(folder) is None


def test_refusal_through_a_link(home: Path) -> None:
    (home / ".ssh").mkdir()
    (home / "tools").symlink_to(home / ".ssh")
    assert "~/.ssh" in (_reason("~/tools") or "")


def test_refusal_of_the_folder_a_credential_store_links_to(home: Path) -> None:
    """A store kept elsewhere through a link is exposed by its real location as well."""
    real_store = home / "dotfiles" / "aws"
    real_store.mkdir(parents=True)
    (home / ".aws").symlink_to(real_store)
    assert "~/.aws" in (_reason("~/dotfiles") or "")


def test_refusal_of_the_relocated_assistant_folder(
    home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home / "assistant"))
    assert "CLAUDE_CONFIG_DIR" in (_reason("~/assistant/local") or "")


@pytest.mark.parametrize("folder", ["~/code", "~/code/app", "~/code/app/tools"])
def test_refusal_around_a_known_workspace_or_config_root(home: Path, folder: str) -> None:
    known = [home / "code" / "app"]
    assert _reason(folder) is None
    assert "workspace" in (_reason(folder, workspaces=known) or "")
    assert "platform's own data" in (_reason(folder, config_roots=known) or "")


def test_approvals_are_kept_per_workspace_and_only_for_the_owner(home: Path) -> None:
    first, second = home / "first", home / "second"
    node, uv = home / "node", home / "uv"
    assert load_approvals() == {}

    approve_folders(first, [node, uv, node])
    approve_folders(first, [node])
    approve_folders(second, [uv])
    assert load_approvals() == {str(first): [str(node), str(uv)], str(second): [str(uv)]}
    assert stat.S_IMODE(approvals_path().stat().st_mode) == 0o600

    assert revoke_folders(first, [uv, home / "never-approved"]) == [uv]
    assert revoke_folders(second, [uv]) == [uv]
    assert load_approvals() == {str(first): [str(node)]}


@pytest.mark.parametrize(
    "content",
    [
        b"{not json",
        b"\xff\xfe",
        b"[]",
        b'{"/workspace": "/tools"}',
        b'{"/workspace": [1]}',
        b'{"/workspace": ["tools"]}',
        b'{"/workspace": ["/tools\\u0000"]}',
        b'{"/workspace": ["/tools\\ud800"]}',
        b'{"workspace": ["/tools"]}',
    ],
)
def test_damaged_file_is_reported_and_never_overwritten(home: Path, content: bytes) -> None:
    path = approvals_path()
    path.parent.mkdir()
    path.write_bytes(content)

    with pytest.raises(ApprovalsFileError, match="tool-folders.json"):
        load_approvals()
    with pytest.raises(ApprovalsFileError):
        approve_folders(home / "project", [home / "node"])
    with pytest.raises(ApprovalsFileError):
        revoke_folders(home / "project", [home / "node"])
    assert path.read_bytes() == content


def test_damaged_file_that_cannot_be_read_is_not_taken_for_a_missing_one(home: Path) -> None:
    approvals_path().mkdir(parents=True)
    with pytest.raises(ApprovalsFileError, match="tool-folders.json"):
        load_approvals()


@pytest.fixture
def workspace(home: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "enforced")
    workspace = home / "code" / "app"
    workspace.mkdir(parents=True)
    return workspace


def _tool_folder(path: Path) -> Path:
    (path / "bin").mkdir(parents=True)
    return path


def _policy(workspace: Path, **grants) -> SandboxPolicy:
    return _extension_policy(
        workspace_root=workspace, exec_cwd=workspace, run_id="tool-folders-test", **grants
    )


def _argv(policy: SandboxPolicy) -> list[str]:
    return build_sandbox_argv(policy, ["true"], executable="bwrap")


def _binds(policy: SandboxPolicy) -> list[tuple[str, str, str]]:
    argv = _argv(policy)
    return [
        (flag, argv[index + 1], argv[index + 2])
        for index, flag in enumerate(argv)
        if flag in {"--bind", "--bind-try", "--ro-bind", "--ro-bind-try"}
    ]


def test_no_approval_leaves_the_step_as_it_was(
    workspace: Path, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    before = _argv(_policy(workspace))
    assert before[before.index("PATH") + 1] == _SANDBOX_BASELINE_PATH

    approve_folders(home / "code", [_tool_folder(home / "tools")])

    assert _argv(_policy(workspace)) == before
    assert capsys.readouterr().err == ""


def test_approved_folders_are_bound_read_only_and_come_last_on_the_path(
    workspace: Path, home: Path
) -> None:
    node = _tool_folder(home / "node-22.1")
    flat = home / "flat-tools"
    flat.mkdir()
    (home / "node-22").symlink_to(node)
    (home / "elsewhere").symlink_to(flat.parent)
    approve_folders(workspace, [node, flat])

    policy = _policy(workspace)

    binds = _binds(policy)
    assert [bind for bind in binds if bind[1] in {str(node), str(flat)}] == [
        ("--ro-bind-try", str(node), str(node)),
        ("--ro-bind-try", str(node), str(home / "node-22")),
        ("--ro-bind-try", str(flat), str(flat)),
    ]
    assert policy.sandbox_env()["PATH"] == f"{_SANDBOX_BASELINE_PATH}:{node}/bin:{flat}"


def test_approved_folder_inside_a_visible_one_gets_no_alias_bind(
    workspace: Path, home: Path
) -> None:
    """The link is already there, and bubblewrap cannot mount over an absolute link."""
    tools = _tool_folder(home / "tools")
    node = _tool_folder(tools / "node-22.1")
    (tools / "node-22").symlink_to(node)
    approve_folders(workspace, [node, tools])

    assert str(tools / "node-22") not in {bind[2] for bind in _binds(_policy(workspace))}


def test_skipped_folders_are_named_and_the_good_one_is_kept(
    workspace: Path, home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    good = _tool_folder(home / "good")
    missing = home / "missing"
    target = _tool_folder(home / "target")
    replaced = home / "replaced"
    replaced.symlink_to(target)
    refused = _tool_folder(home / ".ssh")
    around_workspace = home / "code"
    around_channel = _tool_folder(home / "around")
    (around_channel / "channel").mkdir()
    inside_bind = _tool_folder(home / "repository" / "tools")
    stale = {
        missing: "missing",
        replaced: str(target),
        refused: "~/.ssh",
        around_workspace: str(workspace),
        around_channel: "can write",
        inside_bind: "can write",
    }
    approve_folders(workspace, [*stale, good])

    policy = with_approved_tool_folders(
        SandboxPolicy.for_execution(
            workspace,
            home_dir=home / "step-home",
            writable_paths=[around_channel / "channel"],
            writable_binds={home / "step-home" / "repository": home / "repository"},
        )
    )

    assert policy.tool_folders == (good,)
    warnings = capsys.readouterr().err.splitlines()
    assert len(warnings) == len(stale)
    for warning, (folder, reason) in zip(warnings, stale.items(), strict=True):
        assert str(folder) in warning
        assert reason in warning


def test_linked_file_in_an_approved_folder_becomes_read_only(home: Path, workspace: Path) -> None:
    """An owner link to one file, such as a virtual environment's Python, is granted writable."""
    python = _tool_folder(home / "python-3.12") / "bin" / "python3.12"
    python.touch()
    mirror = home / "step-home" / "python3.12"
    other_file = home / "notes.txt"
    other_file.touch()
    approve_folders(workspace, [home / "python-3.12"])

    policy = with_approved_tool_folders(
        SandboxPolicy.for_execution(
            workspace,
            home_dir=home / "step-home",
            writable_binds={python: python, mirror: python, other_file: other_file},
        )
    )

    assert policy.tool_folders == (home / "python-3.12",)
    assert policy.writable_binds == {other_file: other_file}
    assert policy.file_binds == {python: python, mirror: python}


def test_writable_approvals_are_ignored(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A project at the home folder: its steps could approve folders for themselves."""
    monkeypatch.setenv("ARTALIZED_SANDBOX", "enforced")
    outside = _tool_folder(home.parent.parent / "outside-tools")
    approve_folders(home, [outside])

    assert _policy(home).tool_folders == ()
    warning = capsys.readouterr().err
    assert str(approvals_path()) in warning
    assert "can write" in warning


@pytest.mark.parametrize("content", ["{not json", '{"/workspace": "/tools"}', None])
def test_damaged_file_grants_nothing_and_is_named(
    workspace: Path, content: str | None, capsys: pytest.CaptureFixture[str]
) -> None:
    path = approvals_path()
    if content is None:
        path.mkdir(parents=True)
    else:
        path.parent.mkdir()
        path.write_text(content, encoding="utf-8")

    assert _policy(workspace).tool_folders == ()
    warning = capsys.readouterr().err
    assert str(path) in warning
    assert "damaged" in warning


def test_no_approval_is_read_when_the_sandbox_is_disabled(
    workspace: Path,
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    approve_folders(workspace, [_tool_folder(home / "good"), home / "missing"])
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

    assert _policy(workspace).tool_folders == ()
    assert capsys.readouterr().err == ""


def test_approval_in_the_repository_cannot_grant_a_folder(workspace: Path, home: Path) -> None:
    content = json.dumps({str(workspace): [str(_tool_folder(home / "tools"))]})
    (workspace / ".artalized").mkdir()
    for path in (workspace, workspace / ".artalized"):
        (path / "tool-folders.json").write_text(content, encoding="utf-8")

    assert _policy(workspace).tool_folders == ()


def _executable(path: Path, first_line: str = "#!/bin/sh") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{first_line}\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def _hint(workspace: Path, name: str, db_path: Path | None = None) -> str:
    stderr = f"building\n/bin/sh: 1: {name}: not found\n"
    return missing_tool_hint(_policy(workspace), stderr, db_path) or ""


def _hinted_folders(hint: str, workspace: Path) -> list[Path]:
    commands = [line for line in hint.splitlines() if line.strip().startswith("artalized ")]
    assert len(commands) == 1, hint
    words = shlex.split(commands[0])
    assert words[:6] == ["artalized", "project", "tools", "approve", "--project", str(workspace)]
    return [Path(folder) for folder in words[6:]]


@pytest.fixture
def engine_path(monkeypatch: pytest.MonkeyPatch, home: Path) -> Path:
    """The only home folder on the engine's PATH."""
    folder = home / "commands"
    folder.mkdir()
    monkeypatch.setenv("PATH", os.pathsep.join([str(folder), "/usr/bin", "/bin"]))
    return folder


@pytest.mark.parametrize("settings", ["default", "short default", "other default", "absent"])
def test_rustup_proxy_names_the_toolchain_and_never_runs_rustup(
    workspace: Path, home: Path, monkeypatch: pytest.MonkeyPatch, settings: str
) -> None:
    proxies = home / ".cargo" / "bin"
    calls = home / "rustup-calls"
    rustup = _executable(proxies / "rustup", f"#!/bin/sh\necho called >> {calls}")
    (proxies / "cargo").symlink_to(rustup)
    toolchains = home / ".rustup" / "toolchains"
    (toolchains / "a-without-cargo" / "bin").mkdir(parents=True)
    first = _executable(toolchains / "nightly-host" / "bin" / "cargo").parent.parent
    default = _executable(toolchains / "stable-host" / "bin" / "cargo").parent.parent
    names = {"default": "stable-host", "short default": "stable", "other default": "gone"}
    if settings in names:
        (home / ".rustup" / "settings.toml").write_text(
            f'default_host_triple = "host"\ndefault_toolchain = "{names[settings]}"\n',
            encoding="utf-8",
        )
    monkeypatch.setenv("PATH", f"{proxies}:/usr/bin:/bin")

    hint = _hint(workspace, "cargo")

    expected = default if settings in {"default", "short default"} else first
    assert _hinted_folders(hint, workspace) == [expected]
    assert str(proxies) in hint
    assert not calls.exists()


def test_hint_for_a_uv_tool_names_its_environment_and_python(
    workspace: Path, home: Path, engine_path: Path
) -> None:
    uv = home / ".local" / "share" / "uv"
    python = _executable(uv / "python" / "cpython-3.12.1" / "bin" / "python3.12").parent.parent
    (python / "lib").mkdir()
    (uv / "python" / "cpython-3.12").symlink_to(python)
    environment = uv / "tools" / "black"
    _executable(environment / "bin" / "black", f"#!{environment}/bin/python")
    (environment / "pyvenv.cfg").touch()
    (environment / "bin" / "python").symlink_to(uv / "python/cpython-3.12/bin/python3.12")
    (engine_path / "black").symlink_to(environment / "bin" / "black")

    folders = _hinted_folders(_hint(workspace, "black"), workspace)

    assert folders == [engine_path, environment, python]


@pytest.mark.parametrize("arguments", ["mynode", "-S mynode --flag", "-Smynode --flag"])
def test_hint_names_the_interpreter_that_env_runs(
    workspace: Path, home: Path, engine_path: Path, monkeypatch: pytest.MonkeyPatch, arguments: str
) -> None:
    node = _executable(home / "node-22" / "bin" / "mynode").parent
    monkeypatch.setenv("PATH", f"{engine_path}:{node}:/usr/bin:/bin")
    _executable(engine_path / "mytool", f"#!/usr/bin/env {arguments}")

    assert _hinted_folders(_hint(workspace, "mytool"), workspace) == [engine_path, node]


def test_hint_does_not_name_a_refused_installation_folder(
    workspace: Path, home: Path, engine_path: Path
) -> None:
    """~/.local has bin and lib, but it holds credential stores."""
    tool = _executable(home / ".local" / "bin" / "mytool")
    (home / ".local" / "lib").mkdir()
    (engine_path / "mytool").symlink_to(tool)

    hint = _hint(workspace, "mytool")

    assert _hinted_folders(hint, workspace) == [engine_path, tool.parent]
    assert "refuse" not in hint


def test_hint_gives_the_reason_when_approve_would_refuse(
    workspace: Path, home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    commands = _executable(home / ".claude" / "local" / "mytool").parent
    monkeypatch.setenv("PATH", f"{commands}:/usr/bin:/bin")

    hint = _hint(workspace, "mytool")

    assert _hinted_folders(hint, workspace) == [commands]
    assert "~/.claude" in hint.splitlines()[-1]


def test_hint_gives_the_reason_when_the_step_already_sees_the_tool(
    workspace: Path, engine_path: Path
) -> None:
    _executable(engine_path / "mytool")
    assert "own PATH" not in _hint(workspace, "mytool")

    approve_folders(workspace, [engine_path])
    hint = _hint(workspace, "mytool")

    assert _hinted_folders(hint, workspace) == [engine_path]
    assert "own PATH" in hint.splitlines()[-1]


def test_hint_gives_the_reason_for_an_unregistered_copy(
    workspace: Path, home: Path, engine_path: Path
) -> None:
    _executable(engine_path / "mytool")
    database = home / "state.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE projects (name TEXT, workspace_path TEXT)")
        connection.execute("INSERT INTO projects VALUES ('other', ?)", (str(home / "other"),))
    connection.close()

    hint = _hint(workspace, "mytool", database)
    assert _hinted_folders(hint, workspace) == [engine_path]
    assert "not registered" in hint.splitlines()[-1]

    with sqlite3.connect(database) as connection:
        connection.execute("INSERT INTO projects VALUES ('app', ?)", (str(workspace),))
    connection.close()
    assert "not registered" not in _hint(workspace, "mytool", database)
    assert "not registered" not in _hint(workspace, "mytool", home / "missing.db")


@pytest.mark.parametrize(
    ("last_line", "is_hinted"),
    [
        ("/bin/sh: 1: mytool: not found", True),
        ("build.sh: line 12: mytool: command not found", True),
        ("env: 'mytool': No such file or directory", True),
        ("/usr/bin/env: \u2018mytool\u2019: No such file or directory", True),
        ("/bin/sh: 1: ./mytool: not found", False),
        ("/bin/sh: 1: /tools/mytool: not found", False),
        ("/bin/sh: 1: other mytool: not found", False),
        ("/bin/sh: 1: $(mytool): not found", False),
        ("/bin/sh: 1: mytool;ls: not found", False),
        (
            "env: 'mytool': No such file or directory\n"
            "env: use -[v]S to pass options in shebang lines",
            True,
        ),
        ("env: '../commands/mytool': No such file or directory", False),
        ("mytool was not found", False),
        ("/bin/sh: 1: mytool: not found\nthe build failed", False),
    ],
)
def test_hint_only_for_a_bare_name_on_the_last_line(
    workspace: Path, engine_path: Path, last_line: str, is_hinted: bool
) -> None:
    _executable(engine_path / "mytool")

    hint = missing_tool_hint(_policy(workspace), f"output\n{last_line}\n", None)

    assert (hint is not None) == is_hinted

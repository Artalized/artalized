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

"""CLI registration demo and scripted check.

Drives the real ``artalized`` / ``ai`` console scripts against a running server, inside
scratch git repositories under a temporary directory that is removed afterwards. The
scratch directory also holds a scratch ``HOME``, so the CLI's user config and the default
config roots (``~/.artalized/projects/<slug>-<hash>/``) never touch the real home directory;
only the server's state database is linked in, read-only in practice, so the CLI can map a
linked worktree back to its registered repository.

1. ``artalized project add <repo>`` registers the repository with an external config root
   and leaves ``git status --porcelain``, ``.git/info/exclude`` and
   ``git config --local --list`` unchanged. A path outside any repository is refused.
2. In a second repository, with a user alias in the scratch ``config.toml``, ``ai`` without
   a terminal and without ``--register`` exits with ``no_project`` and registers nothing;
   ``ai --register <alias>`` registers the repository, installs the aliased pack and the
   run completes.
3. A linked worktree of that repository, created outside it with ``git worktree add``, runs
   a context-reporting pipeline: the server accepts it because its own ``git worktree list``
   names it, the run executes in the worktree (``exec_cwd``), and a trigger that claims an
   unlisted directory is refused with ``invocation_context_unresolved``. The same run
   reports its sandbox ``HOME``, which is ``<config_root>/home/`` for this project.

Projects are always selected by workspace path: the server creates a ``home`` project at
startup, so "the first project" is never the one registered here. The script exits non-zero
on any mismatch, so it doubles as a scripted check. It registers projects on the server it
points at and removes them again when it finishes.

Usage:
    python demo/scripts/first_use_registration_demo.py [--url ws://127.0.0.1:8765] \\
        [--session-token <token>] [--state-db ~/.artalized/state.db] [--timeout 120]
"""

import argparse
import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent))

from trigger_and_watch import (  # noqa: E402
    Connection,
    authenticate,
)

_DEFAULT_URL = "ws://127.0.0.1:8765"
_ALIAS_NAME = "noop"
_ALIAS_TARGET = "noop:test"
_CONTEXT_PIPELINE_ID = "first-use-context"
_CONTEXT_PIPELINE_CONFIG = f".artalized/pipelines/{_CONTEXT_PIPELINE_ID}.yaml"
_EXEC_CWD_MARKER = "exec_cwd.txt"
_NO_PROJECT_EXIT_CODE = 2

# A single-node-pair pipeline whose script records the directory it ran in. It is written
# into the registered project's config root at run time, so no demo pipeline file is added.
_CONTEXT_PIPELINE_YAML = f"""\
pipeline:
  id: {_CONTEXT_PIPELINE_ID}
  pack: artalized/demo
  auto_start: false
  nodes:
    main:
      uuid: 5d0e8f43-6b7a-4c1e-9f2d-3a8b1c6e7d01
      name: 'Start #1'
      type: start
      run_lane: main
    report_exec_cwd:
      uuid: 9a4c2e17-1d5b-4f83-8c6a-7e2b0d9f5a02
      name: 'Report execution directory'
      type: script
      script: |
        {{ pwd; echo "$HOME"; }} > {_EXEC_CWD_MARKER}
        echo "exec_cwd=$(pwd)"
      outputs:
        output: "stdout"
      input:
        upstream_output: "${{nodes.main.output}}"
"""


class DemoMismatch(RuntimeError):
    """An observation did not match what the registration contract promises."""


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoMismatch(message)
    print(f"ok: {message}")


def run_git(repository: Path, *arguments: str) -> str:
    """Run git in ``repository`` with a fixed commit identity; return stdout."""
    completed = subprocess.run(
        ["git", "-C", str(repository), *arguments],
        capture_output=True,
        text=True,
        check=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "demo",
            "GIT_AUTHOR_EMAIL": "demo@example.invalid",
            "GIT_COMMITTER_NAME": "demo",
            "GIT_COMMITTER_EMAIL": "demo@example.invalid",
        },
    )
    return completed.stdout


def create_repository(path: Path) -> Path:
    """Create a git repository with one commit at ``path``."""
    path.mkdir(parents=True)
    run_git(path, "init", "-q")
    (path / "README.md").write_text("scratch repository\n")
    run_git(path, "add", "README.md")
    run_git(path, "commit", "-q", "-m", "initial commit")
    return path.resolve()


def repository_fingerprint(repository: Path) -> dict[str, str]:
    """The three repository facts registration must leave untouched."""
    exclude_file = repository / ".git" / "info" / "exclude"
    return {
        "status": run_git(repository, "status", "--porcelain"),
        "exclude": exclude_file.read_text() if exclude_file.is_file() else "",
        "config": run_git(repository, "config", "--local", "--list"),
    }


class CliEnvironment:
    """The scratch HOME and server pointer every CLI invocation runs with."""

    def __init__(
        self, scratch: Path, url: str, session_token: str, binaries: Path, state_db: Path
    ) -> None:
        self.home = scratch / "home"
        (self.home / ".artalized").mkdir(parents=True)
        # The CLI maps a linked worktree to its project by reading the server's state
        # database, which it looks for at ~/.artalized/state.db: link the real one in.
        (self.home / ".artalized" / "state.db").symlink_to(state_db)
        self.binaries = binaries
        self.variables = {
            **os.environ,
            "HOME": str(self.home),
            "ARTALIZED_SERVER_URL": url,
            "PATH": f"{binaries}{os.pathsep}{os.environ.get('PATH', '')}",
        }
        self.variables.pop("ARTALIZED_SESSION_TOKEN", None)
        self.session_token = session_token

    def write_user_config(self, text: str) -> None:
        config_dir = self.home / ".artalized"
        lines = text
        if self.session_token:
            lines += f'\n[auth]\nsession_token = "{self.session_token}"\n'
        (config_dir / "config.toml").write_text(lines)

    def run(
        self, command: str, arguments: list[str], cwd: Path, timeout: float
    ) -> subprocess.CompletedProcess:
        """Run a console script with no terminal attached (stdin is /dev/null)."""
        return subprocess.run(
            [str(self.binaries / command), *arguments],
            cwd=cwd,
            env=self.variables,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )


async def list_projects(ws: Connection) -> list[dict]:
    reply = await ws.call({"type": "list_projects"}, "projects_list")
    if reply.get("type") != "projects_list":
        raise DemoMismatch(f"list_projects failed: {reply}")
    return reply["projects"]


async def find_project(ws: Connection, workspace: Path) -> dict | None:
    """The registered project at ``workspace`` (by path, never by position), or None."""
    for project in await list_projects(ws):
        if not project.get("home") and Path(project["workspace_path"]).resolve() == workspace:
            return project
    return None


def completed_output(process: subprocess.CompletedProcess) -> str:
    return f"{process.stdout}{process.stderr}"


async def check_project_add(
    ws: Connection, environment: CliEnvironment, scratch: Path, timeout: float
) -> Path:
    repository = create_repository(scratch / "repo-add")
    before = repository_fingerprint(repository)

    process = environment.run("artalized", ["project", "add", str(repository)], scratch, timeout)
    expect(
        process.returncode == 0, f"artalized project add exits 0 ({completed_output(process)!r})"
    )

    project = await find_project(ws, repository)
    expect(project is not None, "the repository is registered, found by workspace path")
    config_root = Path(project["config_root"])
    expected_root = environment.home / ".artalized" / "projects"
    expect(
        config_root.parent == expected_root and config_root.is_dir(),
        f"the config root is {expected_root}/<slug>-<hash> and exists",
    )
    expect(
        not (repository / ".artalized").exists(),
        "no .artalized directory appears in the repository",
    )
    expect(
        repository_fingerprint(repository) == before,
        "git status --porcelain, .git/info/exclude and git config --local are unchanged",
    )

    outside = scratch / "not-a-repository"
    outside.mkdir()
    refused = environment.run("artalized", ["project", "add", str(outside)], scratch, timeout)
    expect(
        refused.returncode == _NO_PROJECT_EXIT_CODE and str(outside) in completed_output(refused),
        "a path outside any git repository is refused with an error naming the path",
    )
    return repository


async def check_first_use(
    ws: Connection, environment: CliEnvironment, scratch: Path, timeout: float
) -> Path:
    environment.write_user_config(f'[aliases]\n{_ALIAS_NAME} = "{_ALIAS_TARGET}"\n')
    repository = create_repository(scratch / "repo-first-use")
    before = repository_fingerprint(repository)

    declined = environment.run("ai", [_ALIAS_NAME], repository, timeout)
    expect(
        declined.returncode == _NO_PROJECT_EXIT_CODE
        and "error[no_project]" in completed_output(declined),
        "without a terminal and without --register, ai exits with no_project",
    )
    expect(await find_project(ws, repository) is None, "nothing was registered by the refused run")

    accepted = environment.run("ai", ["--register", _ALIAS_NAME], repository, timeout)
    output = completed_output(accepted)
    expect(accepted.returncode == 0, f"ai --register {_ALIAS_NAME} exits 0 ({output!r})")
    expect(
        f"resolved {_ALIAS_NAME} -> {_ALIAS_TARGET}" in output,
        "the user alias in the scratch config.toml resolved to the pack pipeline",
    )
    expect("completed" in output, "the pipeline run completed")
    project = await find_project(ws, repository)
    expect(project is not None, "the repository is registered after --register")
    expect(
        repository_fingerprint(repository) == before and not (repository / ".artalized").exists(),
        "the repository is untouched by first-use registration",
    )
    return repository


async def register_context_pipeline(ws: Connection, project: dict) -> str:
    pipelines_dir = Path(project["config_root"]) / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    (pipelines_dir / f"{_CONTEXT_PIPELINE_ID}.yaml").write_text(_CONTEXT_PIPELINE_YAML)
    reply = await ws.call(
        {
            "type": "register_pipeline",
            "workspace": project["workspace_path"],
            "pipeline_config": _CONTEXT_PIPELINE_CONFIG,
        },
        "pipeline_registered",
    )
    if reply.get("type") != "pipeline_registered":
        raise DemoMismatch(f"register_pipeline failed: {reply}")
    return reply["pipeline_id"]


async def check_outside_worktree(
    ws: Connection,
    environment: CliEnvironment,
    scratch: Path,
    repository: Path,
    timeout: float,
) -> None:
    project = await find_project(ws, repository)
    if project is None:
        raise DemoMismatch(f"no project is registered at {repository}")
    pipeline_id = await register_context_pipeline(ws, project)

    worktree = scratch / "worktree-outside"
    run_git(repository, "worktree", "add", "-q", "-b", "outside", str(worktree))
    worktree = worktree.resolve()
    expect(
        not worktree.is_relative_to(repository),
        "the worktree lives outside the registered repository",
    )

    process = environment.run("ai", [_CONTEXT_PIPELINE_ID], worktree, timeout)
    output = completed_output(process)
    expect(process.returncode == 0, f"ai from the outside worktree exits 0 ({output!r})")
    marker = worktree / _EXEC_CWD_MARKER
    reported = marker.read_text().splitlines() if marker.is_file() else []
    expect(
        len(reported) == 2 and Path(reported[0]).resolve() == worktree,
        f"the run executed in the worktree: exec_cwd is {worktree}",
    )
    expect(
        len(reported) == 2 and Path(reported[1]) == Path(project["config_root"]) / "home",
        "the sandbox HOME is <config_root>/home/, not the repository",
    )
    expect(
        not (repository / _EXEC_CWD_MARKER).exists(),
        "nothing was written into the registered main checkout",
    )

    unlisted = scratch / "not-a-worktree"
    unlisted.mkdir()
    reply = await ws.call(
        {
            "type": "trigger_pipeline",
            "pipeline_id": pipeline_id,
            "invocation_context": {
                "cwd": str(unlisted),
                "worktree": str(unlisted),
                "repo_root": str(repository),
                "branch": "outside",
            },
        },
        "pipeline_triggered",
        "error",
    )
    expect(
        reply.get("type") == "error" and reply.get("code") == "invocation_context_unresolved",
        "a directory git does not list is refused despite the client-claimed repo_root",
    )


async def remove_registered_projects(ws: Connection, repositories: list[Path]) -> None:
    """Remove the projects this run registered so the server is left as found."""
    for repository in repositories:
        project = await find_project(ws, repository)
        if project is not None:
            await ws.call(
                {"type": "remove_project", "project_id": project["id"]}, "project_removed"
            )


def release_worktrees(repositories: list[Path]) -> None:
    for repository in repositories:
        if repository.is_dir():
            subprocess.run(
                ["git", "-C", str(repository), "worktree", "prune"],
                capture_output=True,
                check=False,
            )


async def run_demo(ws: Connection, arguments: argparse.Namespace, scratch: Path) -> None:
    binaries = Path(arguments.cli_bin_dir)
    environment = CliEnvironment(
        scratch, arguments.url, arguments.session_token, binaries, Path(arguments.state_db)
    )
    repositories: list[Path] = []
    try:
        repositories.append(await check_project_add(ws, environment, scratch, arguments.timeout))
        first_use = await check_first_use(ws, environment, scratch, arguments.timeout)
        repositories.append(first_use)
        await check_outside_worktree(ws, environment, scratch, first_use, arguments.timeout)
    finally:
        await remove_registered_projects(ws, repositories)


async def main_async(arguments: argparse.Namespace) -> int:
    scratch = Path(tempfile.mkdtemp(prefix="artalized-first-use-")).resolve()
    try:
        async with websockets.connect(arguments.url) as raw_ws, Connection(raw_ws) as ws:
            await authenticate(ws, arguments.session_token)
            try:
                await run_demo(ws, arguments, scratch)
            except (DemoMismatch, RuntimeError, subprocess.SubprocessError) as mismatch:
                print(f"FAIL: {mismatch}", file=sys.stderr)
                return 1
    finally:
        release_worktrees(list(scratch.glob("repo-*")))
        shutil.rmtree(scratch, ignore_errors=True)
    print("first-use registration demo passed")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default=_DEFAULT_URL)
    parser.add_argument("--session-token", default="")
    parser.add_argument("--timeout", type=float, default=120.0, help="seconds per CLI invocation")
    parser.add_argument(
        "--state-db",
        default=str(Path.home() / ".artalized" / "state.db"),
        help="the server's SQLite state database (default: ~/.artalized/state.db)",
    )
    parser.add_argument(
        "--cli-bin-dir",
        default=str(Path(sys.executable).parent),
        help="directory holding the artalized and ai console scripts (default: this interpreter's)",
    )
    return asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())

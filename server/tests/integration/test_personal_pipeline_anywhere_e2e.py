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
"""End-to-end test: a personal pipeline runs from ``ai`` anywhere (REQ-PLATFORM-073).

Starts a real ``artalized_server`` process under an isolated HOME that holds a test pack in
its personal pack source, and drives it with the real ``ai`` command, so the three pieces that
each have their own test work together here:

* a personal pack source makes the operator's own pipelines available in every project
  without an install step;
* ``ai --register`` registers an unregistered git repository on first use with an external
  config root, writing into the repository only the generated skill and its exclude entry
  (REQ-CLI-032 amends REQ-CLI-029's untouched-repository criterion to allow exactly that);
* ``ai`` outside every git repository runs in the home project.

The mock variant runs both pipelines (``quick-commit`` and ``explain``) on the mock binding
profile with no LLM credentials and no network, and asserts the exact mocked outputs. Every
subprocess call and poll carries a timeout, and teardown stops only the server this test
started.

The real variant runs the same two scenarios on the default binding profile with a real agent.
It spends tokens, so it needs four things only a human provides, and it skips naming the first
one that is missing; it never grants, enables or disables anything itself. Prepare once:

1. Create a scratch HOME (never your real home) and export it as ``ARTALIZED_E2E_REAL_HOME``.
2. Start a server once with ``HOME=<scratch>`` and run
   ``artalized pack grant --capability oauth_session --pack e2e-personal`` against it, then stop it.
3. Have a host credential for that HOME: ``CLAUDE_CODE_OAUTH_TOKEN`` exported, or
   ``<scratch>/.claude/.credentials.json`` (or ``CLAUDE_CONFIG_DIR``) from a ``claude`` login.
4. Export the kill switch, ``ARTALIZED_SANDBOX_OAUTH_SESSION=granted``, in the shell that runs
   pytest. A ``server.local.json`` cannot stand in for it here: the unregistered repository the
   quick-commit scenario starts from has no ``.artalized/`` of its own, and the test asserts it
   gets none.

Then run ``ARTALIZED_E2E_REAL_AGENT=1 ARTALIZED_E2E_REAL_HOME=<scratch> pytest
server/tests/integration/test_personal_pipeline_anywhere_e2e.py -rs``.
"""

from __future__ import annotations

import ast
import asyncio
import json
import os
import pwd
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets
import yaml

from artalized_cli.project_registration import default_config_root
from artalized_pipeline.agent_skill import SKILL_RELATIVE_PATH, SUPERVISION_SKILL_RELATIVE_PATH
from artalized_pipeline.drained_process import DrainedProcess
from artalized_pipeline.pack_capability_grants import list_capability_grants
from artalized_server.capabilities import PackSandboxCapability
from artalized_server.pipeline_fn import ExecutableResolutionError, resolve_executable
from artalized_server.store import SQLiteStateStore

_FIXTURE_PACK = Path(__file__).resolve().parent / "fixtures" / "e2e-personal"
_MODEL_MAPPING_SOURCE = Path(__file__).resolve().parents[3] / "demo" / "llm_model_mapping.json"
_PACK_NAME = "e2e-personal"
_PERSONAL = "personal"
_HOME_PROJECT_NAME = "home"

_QUICK_COMMIT = "quick-commit"
_EXPLAIN = "explain"
_MOCKED_COMMIT_MESSAGE = "chore(e2e): commit the staged change"
_MOCKED_ANSWER = "E2E mocked answer: a personal pipeline ran in the home project."
_QUESTION = "What does a personal pipeline do?"
_EMPTY_DIFF_PHRASE = "nothing is staged"

_SERVER_READY_TIMEOUT_SECONDS = 60
_SERVER_STOP_TIMEOUT_SECONDS = 15
_CLI_TIMEOUT_SECONDS = 180
_RUN_TIMEOUT_ARGUMENT = "150"
_GIT_TIMEOUT_SECONDS = 30
_WEBSOCKET_TIMEOUT_SECONDS = 30

_CLI_COMMAND = [
    sys.executable,
    "-c",
    "import sys; from artalized_cli.app import ai_main; sys.exit(ai_main())",
]

# Variables that would let a developer's own setup leak into the isolated stack.
_SCRUBBED_EXACT = {
    "ARTALIZED_PERSONAL_PACK_SOURCE",
    "ARTALIZED_SESSION_TOKEN",
    "ARTALIZED_SERVER_URL",
    "ARTALIZED_CONFIG_ROOT",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_CEILING_DIRECTORIES",
}
_CREDENTIAL_PREFIXES = ("CLAUDE_", "ANTHROPIC_")

_REAL_AGENT_FLAG = "ARTALIZED_E2E_REAL_AGENT"
_REAL_HOME_VARIABLE = "ARTALIZED_E2E_REAL_HOME"
_OAUTH_TOKEN_VARIABLE = "CLAUDE_CODE_OAUTH_TOKEN"
_CONFIG_DIR_VARIABLE = "CLAUDE_CONFIG_DIR"
_KILL_SWITCH_VARIABLE = "ARTALIZED_SANDBOX_OAUTH_SESSION"
_OAUTH_SESSION_CAPABILITY = "oauth_session"
_CONVENTIONAL_COMMIT_PATTERN = re.compile(
    r"^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)(\([\w./-]+\))?!?: \S.*"
)


def _missing_prerequisite() -> str | None:
    try:
        import artalized_cli  # noqa: F401
    except ImportError:
        return "the artalized CLI is not importable in this environment"
    for executable in ("artalized-engine", "artalized-mock-agent"):
        try:
            resolve_executable(executable)
        except ExecutableResolutionError:
            return f"{executable} cannot be resolved in this environment"
    return None


_SKIP_REASON = _missing_prerequisite()


def build_environment(home: Path, server_url: str, *, keep_credentials: bool) -> dict[str, str]:
    """Return the environment for the server and every CLI call, rooted at ``home``.

    The sandbox and kill-switch variables (``ARTALIZED_SANDBOX*``) are inherited unchanged: this
    test never sets, overrides or removes them. ``keep_credentials`` is for the real variant,
    which needs the operator's own credential variables; the mock variant drops them so it
    provably needs none.
    """
    inherited = {
        name: value
        for name, value in os.environ.items()
        if name not in _SCRUBBED_EXACT
        and (keep_credentials or not name.startswith(_CREDENTIAL_PREFIXES))
    }
    binaries = str(Path(sys.executable).parent)
    inherited["PATH"] = f"{binaries}{os.pathsep}{inherited.get('PATH', '')}"
    inherited["HOME"] = str(home)
    inherited["GIT_CONFIG_GLOBAL"] = str(home / ".gitconfig-e2e")
    inherited["ARTALIZED_SERVER_URL"] = server_url
    return inherited


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def run_git(repository: Path, *arguments: str, environment: dict[str, str]) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repository), *arguments],
        capture_output=True,
        text=True,
        check=True,
        timeout=_GIT_TIMEOUT_SECONDS,
        env=environment,
    )
    return completed.stdout


@dataclass
class Stack:
    """A running real server plus the environment every CLI call against it uses."""

    home: Path
    environment: dict[str, str]
    proc: DrainedProcess
    port: int

    @property
    def state_db(self) -> Path:
        return self.home / ".artalized" / "state.db"

    def query(self, sql: str, parameters: tuple = ()) -> list[tuple]:
        connection = sqlite3.connect(str(self.state_db), timeout=_GIT_TIMEOUT_SECONDS)
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def call(self, message: dict) -> dict:
        async def _round_trip() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as websocket:
                await websocket.send(json.dumps(message))
                return json.loads(
                    await asyncio.wait_for(websocket.recv(), timeout=_WEBSOCKET_TIMEOUT_SECONDS)
                )

        return asyncio.run(asyncio.wait_for(_round_trip(), timeout=_WEBSOCKET_TIMEOUT_SECONDS + 5))

    def ai(
        self,
        *arguments: str,
        cwd: Path,
        extra_environment: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess:
        """Run the real ``ai`` command with no terminal attached (stdin is /dev/null)."""
        return subprocess.run(
            [*_CLI_COMMAND, *arguments],
            cwd=cwd,
            env={**self.environment, **(extra_environment or {})},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_CLI_TIMEOUT_SECONDS,
            check=False,
        )

    def projects(self) -> list[dict]:
        reply = self.call({"type": "list_projects"})
        assert reply.get("type") == "projects_list", reply
        return reply["projects"]

    def home_project(self) -> dict:
        (home_project,) = [project for project in self.projects() if project.get("home")]
        return home_project

    def project_at(self, workspace: Path) -> dict | None:
        """The registered, non-home project at ``workspace``, found by path, never position."""
        for project in self.projects():
            if not project.get("home") and Path(project["workspace_path"]).resolve() == workspace:
                return project
        return None

    def pipelines(self, project: dict) -> list[dict]:
        reply = self.call({"type": "list_pipelines", "project_id": project["id"]})
        assert reply.get("type") == "pipelines_list", reply
        return reply["pipelines"]

    def pipeline_id(self, project: dict, name: str) -> str:
        (matching,) = [entry for entry in self.pipelines(project) if entry.get("name") == name]
        return matching["id"]

    def run_rows(self, pipeline_id: str) -> list[tuple]:
        return self.query(
            "SELECT id, status, failure_reason FROM runs WHERE pipeline_id = ? ORDER BY run_number",
            (pipeline_id,),
        )

    def agent_usage_rows(self, run_id: str) -> list[tuple]:
        return self.query(
            "SELECT node_id, usage_reported, usage_input_tokens, usage_output_tokens "
            "FROM node_run_usage WHERE run_id = ? AND invocation_kind = 'agent_node'",
            (run_id,),
        )


def prepare_home(home: Path) -> None:
    """Create ``home`` with the test pack in its personal source and a git identity.

    The pack must exist before the server starts: the server reads the personal source at start.
    The identity lives in a global git config inside ``home`` so no repository's own config is
    ever edited.
    """
    packs_directory = home / ".artalized" / "packs"
    packs_directory.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(packs_directory / _PACK_NAME, ignore_errors=True)
    shutil.copytree(_FIXTURE_PACK, packs_directory / _PACK_NAME)
    (home / ".gitconfig-e2e").write_text(
        "[user]\n\tname = E2E Tester\n\temail = e2e@example.invalid\n"
        "[init]\n\tdefaultBranch = main\n",
        encoding="utf-8",
    )


def provision_config_root_with_model_mapping(
    workspace: Path, config_root: Path | None, environment: dict[str, str]
) -> None:
    """Deploy the base config for ``workspace`` and give it the tier mapping its agent nodes need.

    A node's ``model:`` is validated against ``llm_model_mapping.json`` in the project's config
    root, and neither first-use registration nor the home project writes one, so an agent node
    with a tier cannot start in a project the operator never configured. The root is therefore
    deployed with the engine's own ``deploy`` command, exactly as the server does at
    registration, and given the mapping the demo ships, as an operator would
    (doc/configuration.md). ``config_root`` is None for a project whose root is its own
    ``.artalized`` directory (the home project).
    """
    workspace.mkdir(parents=True, exist_ok=True)
    effective_root = config_root if config_root is not None else workspace / ".artalized"
    if not (effective_root / "VERSION").is_file():
        root_arguments = ["--config-root", str(config_root)] if config_root is not None else []
        subprocess.run(
            [resolve_executable("artalized-engine"), *root_arguments, "deploy", str(workspace)],
            env=environment,
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=True,
        )
    mapping_file = effective_root / "llm_model_mapping.json"
    if not mapping_file.is_file():
        shutil.copyfile(_MODEL_MAPPING_SOURCE, mapping_file)
    if config_root is not None:
        # A confined script node runs with HOME at `<config_root>/home/` and a cleared
        # environment, so the commit identity reaches it as that home's global git config.
        sandbox_home = config_root / "home"
        sandbox_home.mkdir(exist_ok=True)
        shutil.copyfile(Path(environment["GIT_CONFIG_GLOBAL"]), sandbox_home / ".gitconfig")


def start_stack(home: Path, *, keep_credentials: bool) -> Iterator[Stack]:
    """Start a real server rooted at ``home``; stop only that process afterwards."""
    prepare_home(home)
    port = _free_port()
    environment = build_environment(
        home, f"ws://127.0.0.1:{port}", keep_credentials=keep_credentials
    )
    provision_config_root_with_model_mapping(
        home / ".artalized" / "home" / "workspace", None, environment
    )
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-auth",
        ],
        cwd=home,
        env=environment,
    )
    try:
        proc.wait_for_line("Artalized server running on", timeout=_SERVER_READY_TIMEOUT_SECONDS)
        yield Stack(home=home, environment=environment, proc=proc, port=port)
    finally:
        proc.stop(timeout=_SERVER_STOP_TIMEOUT_SECONDS)


def new_repository(parent: Path, name: str, stack: Stack, *, stage_change: bool) -> Path:
    """A fresh git repository with one commit, plus a staged new file when asked."""
    repository = parent / name
    repository.mkdir(parents=True)
    provision_config_root_with_model_mapping(
        repository.resolve(),
        default_config_root(repository.resolve(), stack.home),
        stack.environment,
    )
    git_environment = stack.environment
    run_git(repository, "init", "-q", environment=git_environment)
    (repository / "README.md").write_text("scratch repository\n", encoding="utf-8")
    run_git(repository, "add", "README.md", environment=git_environment)
    run_git(repository, "commit", "-q", "-m", "initial commit", environment=git_environment)
    if stage_change:
        (repository / "feature.txt").write_text("a staged change\n", encoding="utf-8")
        run_git(repository, "add", "feature.txt", environment=git_environment)
    return repository.resolve()


# What REQ-CLI-032 lets registration write into the repository, and nothing else (it amends
# REQ-CLI-029's "repository untouched" criterion): the generated skills, each with its own
# ``.git/info/exclude`` entry so the repository stays clean in ``git status``.
_SKILL_PATHS = frozenset(
    {SKILL_RELATIVE_PATH.as_posix(), SUPERVISION_SKILL_RELATIVE_PATH.as_posix()}
)


def repository_fingerprint(repository: Path, stack: Stack) -> dict[str, str]:
    """The repository facts first-use registration changes only by the generated skills."""
    exclude_file = repository / ".git" / "info" / "exclude"
    return {
        "exclude": exclude_file.read_text(encoding="utf-8") if exclude_file.is_file() else "",
        "config": run_git(repository, "config", "--local", "--list", environment=stack.environment),
    }


def assert_repository_changed_only_by_the_skills(
    repository: Path, before: dict[str, str], stack: Stack
) -> None:
    """Assert registration wrote the skill files and their exclude entries, and nothing more."""
    after = repository_fingerprint(repository, stack)
    assert after["config"] == before["config"]
    assert after["exclude"].startswith(before["exclude"])
    added_entries = after["exclude"].removeprefix(before["exclude"]).split()
    assert set(added_entries) <= _SKILL_PATHS, added_entries
    ignored_files = run_git(
        repository,
        "ls-files",
        "--others",
        "--ignored",
        "--exclude-standard",
        environment=stack.environment,
    ).split()
    assert set(ignored_files) <= _SKILL_PATHS, ignored_files
    assert run_git(repository, "status", "--porcelain", environment=stack.environment) == ""


def commit_count(repository: Path, stack: Stack) -> int:
    return int(run_git(repository, "rev-list", "--count", "HEAD", environment=stack.environment))


def combined_output(process: subprocess.CompletedProcess) -> str:
    return f"{process.stdout}{process.stderr}"


def make_directory_outside_every_repository(parent: Path, stack: Stack) -> Path:
    """A fresh directory no git repository contains, verified, or fail loudly.

    ``GIT_CEILING_DIRECTORIES`` stops git from walking above ``parent``, so a stray ``.git`` in an
    ancestor such as ``/tmp`` fails this precondition instead of silently turning the run into a
    repository registration. The same ceiling is exported to the CLI calls that use the directory.
    """
    outside = parent / "outside"
    outside.mkdir(parents=True)
    probe = subprocess.run(
        ["git", "rev-parse", "--git-dir"],
        cwd=outside,
        env={**stack.environment, "GIT_CEILING_DIRECTORIES": str(parent)},
        capture_output=True,
        text=True,
        timeout=_GIT_TIMEOUT_SECONDS,
        check=False,
    )
    assert probe.returncode != 0, (
        f"{outside} is inside a git repository ({probe.stdout.strip()}); the home-project "
        "scenario needs a directory outside every repository"
    )
    return outside


@dataclass
class QuickCommitRun:
    """What the quick-commit scenario observed, for the variant-specific assertions."""

    repository: Path
    process: subprocess.CompletedProcess
    fingerprint_before: dict[str, str]
    commits_before: int


def run_quick_commit_scenario(
    stack: Stack, tmp_path: Path, binding_arguments: tuple[str, ...]
) -> QuickCommitRun:
    """``ai --register quick-commit`` in a fresh, unregistered repository with one staged change."""
    repository = new_repository(tmp_path, "commit-repo", stack, stage_change=True)
    assert stack.project_at(repository) is None
    fingerprint_before = repository_fingerprint(repository, stack)
    commits_before = commit_count(repository, stack)
    process = stack.ai(
        *binding_arguments,
        "--timeout",
        _RUN_TIMEOUT_ARGUMENT,
        "--register",
        _QUICK_COMMIT,
        cwd=repository,
    )
    return QuickCommitRun(repository, process, fingerprint_before, commits_before)


def assert_quick_commit_registered_and_committed(stack: Stack, run: QuickCommitRun) -> str:
    """Assert everything both variants share; return the new commit's message."""
    assert run.process.returncode == 0, combined_output(run.process)
    assert commit_count(run.repository, stack) == run.commits_before + 1
    changed = run_git(
        run.repository, "show", "--name-only", "--format=", "HEAD", environment=stack.environment
    )
    assert changed.split() == ["feature.txt"]
    project = stack.project_at(run.repository)
    assert project is not None
    assert Path(project["config_root"]).parent == stack.home / ".artalized" / "projects"
    assert not (run.repository / ".artalized").exists()
    assert_repository_changed_only_by_the_skills(run.repository, run.fingerprint_before, stack)
    return run_git(
        run.repository, "log", "-1", "--format=%B", "HEAD", environment=stack.environment
    ).strip()


def run_explain_scenario(
    stack: Stack, tmp_path: Path, binding_arguments: tuple[str, ...]
) -> tuple[subprocess.CompletedProcess, Path, Path]:
    """``ai explain "<question>"`` from outside every repository; return process, outside, answer."""
    outside = make_directory_outside_every_repository(tmp_path, stack)
    process = stack.ai(
        *binding_arguments,
        "--timeout",
        _RUN_TIMEOUT_ARGUMENT,
        _EXPLAIN,
        _QUESTION,
        cwd=outside,
        extra_environment={"GIT_CEILING_DIRECTORIES": str(tmp_path)},
    )
    answer = Path(stack.home_project()["workspace_path"]) / "answer.md"
    return process, outside, answer


def assert_explain_ran_in_the_home_project(stack: Stack, outside: Path, answer: Path) -> str:
    """Assert everything both variants share; return the run id of the home explain run."""
    home_project = stack.home_project()
    assert home_project["name"] == _HOME_PROJECT_NAME
    runs = stack.run_rows(stack.pipeline_id(home_project, _EXPLAIN))
    assert runs and runs[-1][1] == "completed", runs
    assert sorted(stack.home.rglob("answer.md")) == [answer]
    assert not (outside / "answer.md").exists()
    return runs[-1][0]


_MOCK_BINDING = ("--binding-profile", "mock")


def _holds_user_state(directory: Path) -> bool:
    """Whether ``directory`` or one of its ancestors holds an ``.artalized/`` directory."""
    return any((candidate / ".artalized").is_dir() for candidate in (directory, *directory.parents))


@pytest.fixture(scope="module")
def scratch_root(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """A scratch directory with no ``.artalized/`` in it or above it.

    ``ai`` treats the nearest ancestor of its working directory that holds an ``.artalized/``
    as the project root, and only the HOME it runs under is exempt. The isolated HOME is not
    the operator's real one, so a pytest base directory below the operator's home, which holds
    its own ``.artalized/``, would turn every scenario repository into that home's project and
    skip first-use registration. The pytest base directory is used when it is clean, else a
    temporary directory that is.
    """
    base_directory = tmp_path_factory.getbasetemp()
    parent = next(
        (
            candidate
            for candidate in (base_directory, Path(tempfile.gettempdir()), Path("/var/tmp"))
            if candidate.is_dir() and not _holds_user_state(candidate)
        ),
        None,
    )
    if parent is None:
        pytest.fail(f"no scratch directory free of .artalized/ is available near {base_directory}")
    root = Path(tempfile.mkdtemp(prefix="personal-pipeline-e2e-", dir=parent))
    yield root
    if parent != base_directory:
        shutil.rmtree(root, ignore_errors=True)


@pytest.fixture
def scenario_directory(scratch_root: Path) -> Path:
    """A fresh directory for one scenario's repositories, under :func:`scratch_root`."""
    return Path(tempfile.mkdtemp(prefix="case-", dir=scratch_root))


@pytest.fixture(scope="module")
def mock_stack(scratch_root: Path) -> Iterator[Stack]:
    home = Path(tempfile.mkdtemp(prefix="isolated-home-", dir=scratch_root))
    yield from start_stack(home, keep_credentials=False)


pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")


def test_both_personal_pipelines_are_listed_with_personal_provenance_in_every_project(
    mock_stack: Stack, scenario_directory: Path
) -> None:
    run = run_quick_commit_scenario(mock_stack, scenario_directory, _MOCK_BINDING)
    assert run.process.returncode == 0, combined_output(run.process)
    project = mock_stack.project_at(run.repository)
    assert project is not None
    pack_source = mock_stack.home / ".artalized" / "packs" / _PACK_NAME

    for target in (project, mock_stack.home_project()):
        listed = {entry["name"]: entry for entry in mock_stack.pipelines(target)}
        for name in (_QUICK_COMMIT, _EXPLAIN):
            assert listed[name].get("provenance") == _PERSONAL, (target["name"], name)

    for name in (_QUICK_COMMIT, _EXPLAIN):
        definition = yaml.safe_load((pack_source / "pipelines" / f"{name}.yaml").read_text())
        pipeline = definition["pipeline"]
        agent_nodes = [node for node in pipeline["nodes"].values() if node["type"] == "agent"]
        script_nodes = [node for node in pipeline["nodes"].values() if node["type"] == "script"]
        assert len(agent_nodes) == 1 and script_nodes
        assert pipeline["agent_environment"] == "isolated"
        assert agent_nodes[0]["model"] == "haiku"
        assert agent_nodes[0]["context"] == "fresh"


def test_quick_commit_registers_an_unregistered_repository_and_commits_the_staged_change(
    mock_stack: Stack, scenario_directory: Path
) -> None:
    run = run_quick_commit_scenario(mock_stack, scenario_directory, _MOCK_BINDING)

    message = assert_quick_commit_registered_and_committed(mock_stack, run)

    assert message == _MOCKED_COMMIT_MESSAGE


def test_quick_commit_fails_clearly_when_nothing_is_staged(
    mock_stack: Stack, scenario_directory: Path
) -> None:
    repository = new_repository(scenario_directory, "empty-repo", mock_stack, stage_change=False)
    commits_before = commit_count(repository, mock_stack)

    outcome = mock_stack.ai(
        *_MOCK_BINDING,
        "--no-retry",
        "--timeout",
        _RUN_TIMEOUT_ARGUMENT,
        "--register",
        _QUICK_COMMIT,
        cwd=repository,
    )

    assert outcome.returncode != 0
    assert _EMPTY_DIFF_PHRASE in combined_output(outcome)
    assert commit_count(repository, mock_stack) == commits_before


def test_explain_runs_in_the_home_project_from_outside_every_repository(
    mock_stack: Stack, scenario_directory: Path
) -> None:
    outcome, outside, answer = run_explain_scenario(mock_stack, scenario_directory, _MOCK_BINDING)

    assert outcome.returncode == 0, combined_output(outcome)
    assert_explain_ran_in_the_home_project(mock_stack, outside, answer)
    assert answer.read_text(encoding="utf-8").strip() == _MOCKED_ANSWER


def test_the_mock_variant_needs_no_llm_credentials(mock_stack: Stack) -> None:
    leaked = [name for name in mock_stack.environment if name.startswith(_CREDENTIAL_PREFIXES)]
    assert leaked == []


def test_every_subprocess_call_in_this_module_has_a_timeout() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    unbounded = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and ast.unparse(node.func) == "subprocess.run"
        and "timeout" not in {keyword.arg for keyword in node.keywords}
    ]
    assert unbounded == []


# ---------------------------------------------------------------------------------------------
# Real variant: the same scenarios with a real agent, opt-in, skipped naming the first missing gate.
# ---------------------------------------------------------------------------------------------


def _operator_home_directory() -> Path:
    """The account's real home directory, even when ``HOME`` has been overridden."""
    return Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()


def first_missing_real_gate(
    environ: Mapping[str, str], operator_home: Path | None = None
) -> str | None:
    """Return the skip reason naming the first human-provided gate that is missing, else None.

    The gates are only read here: nothing grants a capability, sets a kill switch or touches the
    sandbox. They are checked in the order a human prepares them.
    """
    real_home_text = environ.get(_REAL_HOME_VARIABLE, "")
    real_home = Path(real_home_text).resolve() if real_home_text else None
    forbidden_home = operator_home if operator_home is not None else _operator_home_directory()

    if environ.get(_REAL_AGENT_FLAG) != "1":
        return f"the real variant needs {_REAL_AGENT_FLAG}=1 (opt-in: it spends tokens)"
    if real_home is None or not real_home.is_dir():
        return f"the real variant needs {_REAL_HOME_VARIABLE} to name a prepared scratch HOME directory"
    if real_home == forbidden_home:
        return f"{_REAL_HOME_VARIABLE} must be a scratch HOME, never the operator's real home"

    config_directory = Path(environ.get(_CONFIG_DIR_VARIABLE) or real_home / ".claude")
    has_credential = (
        bool(environ.get(_OAUTH_TOKEN_VARIABLE))
        or (config_directory / ".credentials.json").is_file()
    )
    if not has_credential:
        return (
            f"no host credential: export {_OAUTH_TOKEN_VARIABLE} or log in so that "
            f"{config_directory / '.credentials.json'} exists"
        )
    if environ.get(_KILL_SWITCH_VARIABLE, "").strip().lower() != "granted":
        return (
            f"the oauth_session kill switch is off: export {_KILL_SWITCH_VARIABLE}=granted "
            "in the shell that runs this test"
        )
    granted_packs = list_capability_grants(
        real_home / ".artalized" / "state.db", _OAUTH_SESSION_CAPABILITY
    )
    if granted_packs is None or not {_PACK_NAME, ""} & set(granted_packs):
        return (
            f"the {_OAUTH_SESSION_CAPABILITY} grant for pack {_PACK_NAME} is missing in "
            f"{real_home}: run `artalized pack grant --capability {_OAUTH_SESSION_CAPABILITY} "
            f"--pack {_PACK_NAME}` against a server started with that HOME"
        )
    return None


@pytest.fixture(scope="module")
def real_stack() -> Iterator[Stack]:
    reason = first_missing_real_gate(os.environ)
    if reason is not None:
        pytest.skip(reason)
    yield from start_stack(Path(os.environ[_REAL_HOME_VARIABLE]).resolve(), keep_credentials=True)


def assert_every_agent_node_recorded_token_usage(stack: Stack, run_id: str, node_ids: set[str]):
    rows = stack.agent_usage_rows(run_id)
    for node_id in node_ids:
        node_rows = [row for row in rows if row[0] == node_id]
        assert node_rows, f"no node_run_usage row for agent node {node_id}"
        assert any(row[1] == 1 and (row[2] or 0) + (row[3] or 0) > 0 for row in node_rows), (
            node_rows
        )


def test_real_agent_quick_commit_writes_a_conventional_commit_and_records_usage(
    real_stack: Stack, scenario_directory: Path
) -> None:
    run = run_quick_commit_scenario(real_stack, scenario_directory, ())

    message = assert_quick_commit_registered_and_committed(real_stack, run)

    assert _CONVENTIONAL_COMMIT_PATTERN.match(message.splitlines()[0]), message
    project = real_stack.project_at(run.repository)
    pipeline_runs = real_stack.run_rows(real_stack.pipeline_id(project, _QUICK_COMMIT))
    assert_every_agent_node_recorded_token_usage(
        real_stack, pipeline_runs[-1][0], {"write_message"}
    )


def test_real_agent_explain_writes_a_non_empty_answer_in_the_home_project_and_records_usage(
    real_stack: Stack, scenario_directory: Path
) -> None:
    home_answer = Path(real_stack.home_project()["workspace_path"]) / "answer.md"
    home_answer.unlink(missing_ok=True)
    try:
        outcome, outside, answer = run_explain_scenario(real_stack, scenario_directory, ())

        assert outcome.returncode == 0, combined_output(outcome)
        run_id = assert_explain_ran_in_the_home_project(real_stack, outside, answer)
        assert answer.read_text(encoding="utf-8").strip() != ""
        assert_every_agent_node_recorded_token_usage(real_stack, run_id, {"answer"})
    finally:
        home_answer.unlink(missing_ok=True)


# Unit tests of the gates: no server, fabricated environments in tmp directories.


def _prepared_scratch_home(tmp_path: Path) -> Path:
    scratch = tmp_path / "scratch-home"
    (scratch / ".claude").mkdir(parents=True)
    (scratch / ".claude" / ".credentials.json").write_text("{}", encoding="utf-8")
    return scratch


def _record_grant_in_scratch_database(scratch: Path, pack: str) -> None:
    """Fabricate a grant row in a scratch state database, for the gate unit tests only."""
    (scratch / ".artalized").mkdir(parents=True, exist_ok=True)
    store = SQLiteStateStore(db_path=scratch / ".artalized" / "state.db")
    store.open()
    try:
        store.grant_pack_capability(pack, PackSandboxCapability(_OAUTH_SESSION_CAPABILITY))
    finally:
        store.close()


def _all_gates_present(tmp_path: Path) -> tuple[dict[str, str], Path]:
    scratch = _prepared_scratch_home(tmp_path)
    _record_grant_in_scratch_database(scratch, _PACK_NAME)
    environ = {
        _REAL_AGENT_FLAG: "1",
        _REAL_HOME_VARIABLE: str(scratch),
        _KILL_SWITCH_VARIABLE: "granted",
    }
    return environ, tmp_path / "operator-home"


def test_the_real_variant_gates_all_pass_when_a_human_provided_every_one(tmp_path: Path) -> None:
    environ, operator_home = _all_gates_present(tmp_path)

    assert first_missing_real_gate(environ, operator_home) is None


def test_the_real_variant_skips_naming_the_opt_in_flag(tmp_path: Path) -> None:
    environ, operator_home = _all_gates_present(tmp_path)
    del environ[_REAL_AGENT_FLAG]

    assert _REAL_AGENT_FLAG in first_missing_real_gate(environ, operator_home)


def test_the_real_variant_skips_naming_the_scratch_home(tmp_path: Path) -> None:
    environ, operator_home = _all_gates_present(tmp_path)
    environ[_REAL_HOME_VARIABLE] = str(tmp_path / "does-not-exist")

    assert _REAL_HOME_VARIABLE in first_missing_real_gate(environ, operator_home)


def test_the_real_variant_refuses_the_operators_real_home(tmp_path: Path) -> None:
    environ, _ = _all_gates_present(tmp_path)

    reason = first_missing_real_gate(environ, Path(environ[_REAL_HOME_VARIABLE]))

    assert "never the operator's real home" in reason


def test_the_real_variant_skips_naming_the_host_credential(tmp_path: Path) -> None:
    environ, operator_home = _all_gates_present(tmp_path)
    (Path(environ[_REAL_HOME_VARIABLE]) / ".claude" / ".credentials.json").unlink()

    assert "host credential" in first_missing_real_gate(environ, operator_home)


def test_the_real_variant_skips_naming_the_kill_switch(tmp_path: Path) -> None:
    environ, operator_home = _all_gates_present(tmp_path)
    del environ[_KILL_SWITCH_VARIABLE]

    assert _KILL_SWITCH_VARIABLE in first_missing_real_gate(environ, operator_home)


def test_the_real_variant_skips_naming_the_oauth_session_grant(tmp_path: Path) -> None:
    scratch = _prepared_scratch_home(tmp_path)
    environ = {
        _REAL_AGENT_FLAG: "1",
        _REAL_HOME_VARIABLE: str(scratch),
        _KILL_SWITCH_VARIABLE: "granted",
    }

    reason = first_missing_real_gate(environ, tmp_path / "operator-home")

    assert f"artalized pack grant --capability {_OAUTH_SESSION_CAPABILITY}" in reason
    assert _PACK_NAME in reason


# Built by concatenation so this module's own pattern is not itself a `pack grant` argv literal.
_PACK_GRANT_ARGUMENT_PATTERN = ["pack", "gr" + "ant"]
_PROTECTED_VARIABLES = {"ARTALIZED_SANDBOX", "ARTALIZED_SANDBOX_OAUTH_SESSION"}
_ENVIRONMENT_WRITE_METHODS = {"setdefault", "pop", "update", "setenv", "delenv", "__setitem__"}


def _protected_variable_writes(tree: ast.AST) -> list[int]:
    """Line numbers where a protected variable is written, removed or set, in any form."""
    offending: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            offending += [
                key.lineno
                for key in node.keys
                if isinstance(key, ast.Constant) and key.value in _PROTECTED_VARIABLES
            ]
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
            if node.slice.value in _PROTECTED_VARIABLES:
                offending.append(node.lineno)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            first_argument = node.args[0] if node.args else None
            if (
                node.func.attr in _ENVIRONMENT_WRITE_METHODS
                and isinstance(first_argument, ast.Constant)
                and first_argument.value in _PROTECTED_VARIABLES
            ):
                offending.append(node.lineno)
        if isinstance(node, ast.Call):
            offending += [
                node.lineno for keyword in node.keywords if keyword.arg in _PROTECTED_VARIABLES
            ]
    return offending


def test_this_module_never_grants_or_changes_a_sandbox_or_kill_switch_setting() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    grant_calls = [
        (node.lineno, enclosing.name)
        for enclosing in ast.walk(tree)
        if isinstance(enclosing, ast.FunctionDef)
        for node in ast.walk(enclosing)
        if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("grant_pack_capability")
    ]

    assert {name for _, name in grant_calls} <= {"_record_grant_in_scratch_database"}
    assert _protected_variable_writes(tree) == []
    pack_grant_invocations = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.List)
        and [element.value for element in node.elts if isinstance(element, ast.Constant)][:2]
        == _PACK_GRANT_ARGUMENT_PATTERN
    ]
    assert pack_grant_invocations == []

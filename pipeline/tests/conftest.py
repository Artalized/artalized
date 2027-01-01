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

"""Shared pytest fixtures and session gates for the pipeline test suite.

Exposes the ``e2e_harness`` fixture: a per-test, headless engine-runtime e2e
harness rooted at ``tmp_path``. See ``tests/e2e/harness.py`` for the driver.

Also enforces the sandbox test-strictness switch. Every behavioural proof of
the sandbox's security properties -- filesystem denial, network denial,
environment clearing, resource-limit termination -- needs a real bubblewrap to
observe, so on a host without one they all skip and the suite still reports
green. That false-green is the failure mode ``ARTALIZED_SANDBOX_TESTS=required``
exists to deny.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from artalized_pipeline import pack_cache, pack_sources, runner
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.sandbox import sandbox_available
from tests._engine_venv import build_non_editable_engine_venv
from tests._helpers import stub_resolved_fragments_for_pack
from tests.delegated_unit import delegated_unit_available
from tests.e2e.harness import E2EHarness

# DEMO_PACKS/REPO_ROOT are the single source of truth for "the shipped demo
# pack corpus" (DEMO_PACKS is parsed from demo/register.sh's own array, never
# a second hand-maintained list -- see that module's docstring). Imported
# here rather than duplicated so `full_demo_workspace` below and
# test_demo_pack_pipelines.py's own fixtures can never disagree about it.
from .test_demo_pack_pipelines import DEMO_PACKS, REPO_ROOT

_DEMO_PIPELINES_SRC = REPO_ROOT / "demo" / "pipelines"

# The pack's script modules shared between node bundles (findings, exercises, budget, medians):
# tests import them standalone, next to the bundle scripts that use them.
sys.path.insert(
    0, str(REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-edit-common" / "scripts")
)

SANDBOX_TESTS_MODE_ENV_VAR = "ARTALIZED_SANDBOX_TESTS"
SANDBOX_TESTS_REQUIRED_VALUE = "required"


PYTEST_TEMPROOT_ENV_VAR = "PYTEST_DEBUG_TEMPROOT"
DISK_TEMPROOT = "/var/tmp"


def _route_pytest_temp_to_disk() -> None:
    """Keep pytest's per-run temp directories off the inode-capped tmpfs ``/tmp``.

    ``/tmp`` is a RAM-backed tmpfs with a hard inode cap, and a full run of a
    suite creates tens of thousands of files under its base temp directory.
    Repeated runs (a verify pass, a merge-base comparison) each leave a copy
    behind and exhaust the cap, after which nothing on the machine can create a
    file in ``/tmp``. pytest's own ``PYTEST_DEBUG_TEMPROOT`` moves its numbered
    ``pytest-N`` directories while keeping their locking and last-3-runs
    retention, so concurrent runs from different worktrees never collide the way
    a fixed ``--basetemp`` path would. An explicit value in the environment, or
    an explicit ``--basetemp``, still wins. The root is ``/var/tmp`` rather than
    a deeper cache directory because tests bind unix sockets under their temp
    directory and the kernel caps a socket path at 108 characters. Where
    ``/var/tmp`` is absent or unwritable the default ``/tmp`` stays. The same
    helper sits in the sibling packages' ``tests/conftest.py`` because each suite
    runs from its own package root and cannot import a shared module.
    """
    if PYTEST_TEMPROOT_ENV_VAR in os.environ:
        return
    if os.path.isdir(DISK_TEMPROOT) and os.access(DISK_TEMPROOT, os.W_OK):
        os.environ[PYTEST_TEMPROOT_ENV_VAR] = DISK_TEMPROOT


def _use_private_run_scratch_root() -> None:
    """Give this pytest process a run scratch root of its own.

    The per-test cleanup below removes every run directory that appeared during a
    test. Under the shared ``/tmp/artalized`` that includes the directories of
    other pytest processes and of runs on a live server, so a test lost its
    credential copy or ``HOME`` whenever a test elsewhere finished. Replaced
    before any test module is collected, because several import the root by name.
    It stays directly under ``/tmp``, with a short name, because signing sockets
    under it must fit the unix socket path limit.
    """
    runner._NODE_TMP_ROOT = Path(tempfile.mkdtemp(prefix="art-", dir="/tmp"))


def pytest_unconfigure(config: pytest.Config) -> None:
    del config
    shutil.rmtree(runner.run_scratch_root(), ignore_errors=True)


def pytest_configure(config: pytest.Config) -> None:
    """Ensure the running interpreter's own ``bin/`` is on ``PATH`` for the session.

    A bare ``.venv/bin/pytest`` invocation (the pattern every test-plan
    Verification Command uses) does NOT itself activate the venv, so ``PATH``
    lacks ``.venv/bin`` even though ``sys.executable`` already resolves inside
    it. A handful of tests (the pipeline-improver measurement runner among
    them) spawn the ``artalized-engine`` CLI as a subprocess and rely on a
    plain ``PATH`` lookup to find it -- without this, they fail with
    ``FileNotFoundError: artalized-engine`` even though nothing is actually
    broken, since the venv the test needs is the very one already running it.
    Mirrors the sibling-of-interpreter resolution `server/artalized_server/
    pipeline_fn.py::resolve_executable` already uses for the same CLI in
    production, applied here at session scope so no individual test has to
    know about it. A test that deliberately restricts ``PATH`` (e.g. via
    ``monkeypatch.setenv``) still overrides this for its own duration.
    """
    _route_pytest_temp_to_disk()
    _use_private_run_scratch_root()
    # Deliberately NOT `.resolve()`-d: `sys.executable` (`.venv/bin/python3`) is
    # itself a symlink into uv's shared toolchain directory, which holds no
    # console scripts at all -- resolving it would land PATH on the wrong
    # directory and miss `artalized-engine`, which lives only in `.venv/bin`.
    config.addinivalue_line(
        "markers",
        "no_claude_session: run the test with no variable that could authenticate "
        "a Claude Code node, so the pre-spawn session check refuses it",
    )
    venv_bin = str(Path(sys.executable).parent)
    current_path = os.environ.get("PATH", "")
    if venv_bin not in current_path.split(os.pathsep):
        os.environ["PATH"] = os.pathsep.join(filter(None, [venv_bin, current_path]))


def pytest_sessionstart(session: pytest.Session) -> None:
    """Refuse to run under required mode when the sandbox proofs cannot execute.

    Failing here rather than per-test makes the signal unmissable and immune to
    the natural "fix" for a red suite on a bwrap-less host -- widening the skip
    guard until everything is green again.
    """
    if os.environ.get(SANDBOX_TESTS_MODE_ENV_VAR) != SANDBOX_TESTS_REQUIRED_VALUE:
        return
    if sandbox_available():
        if delegated_unit_available():
            return
        raise pytest.UsageError(
            f"{SANDBOX_TESTS_MODE_ENV_VAR}={SANDBOX_TESTS_REQUIRED_VALUE} is set, but no "
            f"transient unit with Delegate=yes can be started through the systemd user manager, "
            f"so every test of the real-memory limit would skip."
        )
    raise pytest.UsageError(
        f"{SANDBOX_TESTS_MODE_ENV_VAR}={SANDBOX_TESTS_REQUIRED_VALUE} is set, but "
        f"this host has no usable bubblewrap sandbox, so every behavioural "
        f"sandbox security test would skip. Install bubblewrap and enable "
        f"unprivileged user namespaces (see scripts/check-sandbox.py), or unset "
        f"{SANDBOX_TESTS_MODE_ENV_VAR} to accept a run that proves nothing about "
        f"confinement."
    )


@pytest.fixture(autouse=True)
def _claude_session_reachable(request, monkeypatch):
    """Give every test an authenticating variable so the pre-spawn session check passes.

    A Claude Code node is refused before it spawns when nothing can
    authenticate it. Tests drive stubbed processes through such nodes, so each
    one starts with a placeholder API key (inherited by engine subprocesses
    too). A test that is about the missing login carries the
    ``no_claude_session`` marker, which instead removes every variable that
    could authenticate.
    """
    if request.node.get_closest_marker("no_claude_session") is None:
        monkeypatch.setenv("ANTHROPIC_API_KEY", "artalized-test-placeholder")
        return
    for name in (
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "ARTALIZED_SANDBOX_OAUTH_SESSION",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def _remove_run_homes_created_by_the_test():
    """Remove the run-scoped home directories a test caused the runner to create.

    Every execution policy gets a ``HOME`` under ``<run scratch root>/<run_id>/``
    (the runner creates it lazily; a real run's driver removes it when the run
    ends). A test that builds a policy or executes a node for some run id has no
    such driver, so any run directory that appeared during the test is cleaned
    here rather than left for the next test to find.
    """
    from artalized_pipeline.runner import _NODE_TMP_ROOT, cleanup_run_home_dirs

    def run_ids() -> set[str]:
        return (
            {entry.name for entry in _NODE_TMP_ROOT.iterdir()} if _NODE_TMP_ROOT.is_dir() else set()
        )

    before = run_ids()
    yield
    for run_id in run_ids() - before | {"test-run"}:
        cleanup_run_home_dirs(run_id)


@pytest.fixture(autouse=True)
def _no_owner_git_identity(monkeypatch):
    """Keep the git name and email of the machine that runs the tests out of every step.

    A step then gets the same grants on every machine. ``test_git_identity.py`` puts the
    real lookup back.
    """
    monkeypatch.setattr(runner, "owner_git_identity", lambda _repository: {})


@pytest.fixture(autouse=True)
def _isolated_pack_cache(tmp_path, monkeypatch):
    """Point the shared pack cache (REQ-PLATFORM-040) at a private per-test directory.

    Without this, `fetch_pack` would read and write the real machine-wide
    cache (`~/.cache/artalized/packs` by default) during every test that
    fetches a pack -- polluting a developer's actual cache with test
    fixtures, and letting a content identity reused across tests (e.g. the
    fixed `_VALID_COMMIT` / `_VALID_DIGEST` sentinels in `test_pack_sources.py`)
    produce a cross-test cache hit that silently skips the very fetch path a
    later test means to exercise. Autouse, so every test gets an empty cache
    of its own with no per-test opt-in to remember.
    """
    monkeypatch.setenv(pack_cache.PACK_CACHE_ENV_VAR, str(tmp_path / "pack-cache"))


@pytest.fixture
def local_artifact_origins(monkeypatch):
    """Let one test reach a pack artifact over `file://` or `http://`.

    The production allowlist is HTTPS-only (REQ-PLATFORM-025, arch-001), which no
    test can serve without a certificate. This is the explicit, test-only seam
    for reaching a local origin: a test opts into it by name, so the widening is
    visible in the test that needs it and can never leak back into the shipped
    allowlist.
    """
    monkeypatch.setattr(pack_sources, "_ARTIFACT_URL_SCHEMES", ("https", "http", "file"))


@pytest.fixture
def local_git_origins(monkeypatch):
    """Let one test clone a pack from a repository on the local filesystem.

    The production allowlist is HTTPS-only for a git origin too (REQ-PLATFORM-025,
    arch-003), which no test can serve without a certificate and a host. This is
    the explicit, test-only seam for cloning a local repository: a test opts into
    it by name, so the widening — including the sandbox read grant that a local
    repository needs — is visible in the test that needs it and can never leak
    back into the shipped allowlist. The empty scheme stands for a bare path.
    """
    monkeypatch.setattr(pack_sources, "_GIT_URL_SCHEMES", ("https", "file", ""))


@pytest.fixture
def e2e_harness(tmp_path):
    """Return a fresh :class:`E2EHarness` rooted at a per-test workspace.

    The harness builds its workspace under ``tmp_path`` and owns its own
    SQLite state DB, so tests are fully isolated and require no server.
    """
    return E2EHarness(workspace_root=tmp_path / "workspace")


@pytest.fixture(scope="module")
def full_demo_workspace(tmp_path_factory):
    """Deploy the demo's packs AND its workspace-level scenario pipelines.

    REQ-PIPELINE-071: shared by `test_stub_run_shipped_pipelines.py` and
    `test_stub_coverage_artifacts_up_to_date.py`. Defined here (module-scoped
    conftest fixture) rather than in one test module and imported into the
    other: a fixture used as a pytest parameter name in a second file, if
    merely imported there, reads to a linter as a shadowed/unused import
    (ruff F811) even though the injection is exactly the intended pytest
    mechanism -- conftest.py is the idiomatic place a fixture genuinely
    shared across modules belongs, matching `e2e_harness` above.

    Mirrors demo/setup.sh's layout: pack pipelines (deploy_pack) coexist with
    the workspace-level scenario pipelines under `.artalized/pipelines`
    (preserving the `development/tests/` subdirectory setup.sh also
    creates), plus the mock workflows, bindings, contracts, and the two
    config files `when:` gates and model resolution read. Git-sandbox
    seeding is intentionally skipped -- no demo/pipelines/*.yaml pipeline is
    a git-ops scenario (those are pack pipelines with their own sandbox
    needs, tested in the git-ops repository, Artalized/git-ops).

    A pack's own artifacts are NOT additionally flattened into
    `.artalized/pipelines/`, `.artalized/bindings/` or `.artalized/contracts/`,
    which is what `demo/setup.sh` does too: `deploy_pack` deliberately never
    touches those three workspace-owned directories, and nothing needs it to.
    A pipeline reached through a `type: pipeline` node resolves through the
    shared pack-layer resolver (`pack_resolution.resolve_pipeline_reference`)
    and carries its owning pack forward, so a nested pack pipeline resolves
    its own bindings and contracts from that pack. The flat copies this
    fixture used to make existed only to compensate for a lookup that could
    not see a pack layer at all.
    """
    workspace = tmp_path_factory.mktemp("full-demo-workspace")
    artalized = workspace / ".artalized"
    pipelines_dir = artalized / "pipelines"
    bindings_dir = artalized / "bindings"
    contracts_dir = artalized / "contracts"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    bindings_dir.mkdir(parents=True, exist_ok=True)
    contracts_dir.mkdir(parents=True, exist_ok=True)
    for pack in DEMO_PACKS:
        deploy_pack(REPO_ROOT, pack, workspace)
        stub_resolved_fragments_for_pack(workspace, REPO_ROOT / "packs" / pack)
    shutil.copytree(REPO_ROOT / "demo" / "scripts", workspace / "demo" / "scripts")

    # Every *.yaml is copied, not just the standalone-test subset: a filtered
    # subpipeline-only config (e.g. sub-validate.yaml) still has to be on
    # disk for its parent's nested-pipeline reference to resolve, even
    # though it is never itself parametrized as a standalone test case. The
    # Test Runner test-case files under development/tests/ are harmless to
    # copy too -- nothing resolves a reference to them. A pipeline's sibling
    # `<pl>.config.json` (REQ-PIPELINE-055's per-pipeline settings file,
    # REQ-EXTENSION-034's `when: config.<key>` gate source) is copied
    # alongside it -- mirroring demo/setup.sh, which does the same -- so a
    # workspace-level pipeline whose `when:` gate reads its own declared
    # config settings validates the same way it does in the real demo
    # workspace instead of failing startup for a missing key.
    for rel in (p.relative_to(_DEMO_PIPELINES_SRC) for p in _DEMO_PIPELINES_SRC.glob("**/*.yaml")):
        target = pipelines_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(_DEMO_PIPELINES_SRC / rel, target)
        config_src = _DEMO_PIPELINES_SRC / rel.with_suffix("").with_suffix(".config.json")
        if config_src.exists():
            shutil.copy(config_src, target.with_suffix("").with_suffix(".config.json"))

    # REQ-PIPELINE-153: the companion repository demo/setup.sh declares as reference-companion. The reference
    # pack's example-repositories pipeline names it, and startup refuses that pipeline without the declaration.
    companion = tmp_path_factory.mktemp("reference-companion")
    subprocess.run(["git", "init", "-q", str(companion)], check=True)
    (artalized / "repositories.json").write_text(
        json.dumps({"repositories": [{"name": "reference-companion", "path": str(companion)}]})
    )

    for src_dir, dest_dir, pattern in (
        (REPO_ROOT / "demo" / "mock-workflows", artalized / "mock-workflows", "*.yaml"),
        (REPO_ROOT / "demo" / "bindings", artalized / "bindings", "*.yaml"),
        (REPO_ROOT / "demo" / "contracts", artalized / "contracts", "*.json"),
    ):
        dest_dir.mkdir(parents=True, exist_ok=True)
        for f in src_dir.glob(pattern):
            shutil.copy(f, dest_dir / f.name)

    # REQ-PIPELINE-076: mirrors demo/setup.sh's node-bundle copy step -- the
    # `node-usage` pipeline's `default` binding resolves `narrate`/`analyse`
    # bare (see demo/bindings/node-usage.default.binding.yaml), which needs
    # these empty stub bundles under `.artalized/nodes/` to satisfy the
    # engine's workflow-directory validation.
    nodes_src = REPO_ROOT / "demo" / "nodes"
    if nodes_src.is_dir():
        shutil.copytree(nodes_src, artalized / "nodes", dirs_exist_ok=True)

    # REQ-PIPELINE-125: mirrors demo/setup.sh's reference-document copy step -- the
    # `script-reference` pipeline's script node names a file under
    # `.artalized/references/`, which startup refuses when it is missing.
    references_src = REPO_ROOT / "demo" / "references"
    if references_src.is_dir():
        shutil.copytree(references_src, artalized / "references", dirs_exist_ok=True)

    # REQ-PLATFORM-077: mirrors demo/setup.sh's generator seeding -- the workspace declares the
    # reference pack and holds the generator's declared input and runtime path, so the nested
    # `reference-generated:hello` call of `example-generated-pack` resolves.
    (artalized / "dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    # deploy_pack copies no generator directory, and the extension's own files are what runs.
    shutil.copytree(
        REPO_ROOT / "packs" / "reference" / "generator",
        artalized / "packs-fetched" / "reference" / "generator",
    )
    generator_inputs = workspace / ".artalized" / "reference-generator"
    (generator_inputs / "runtime").mkdir(parents=True)
    generator_fixtures = REPO_ROOT / "packs" / "reference" / "generator" / "fixtures"
    shutil.copy(generator_fixtures / "input.json", generator_inputs / "input.json")
    shutil.copy(generator_fixtures / "greet.sh", generator_inputs / "runtime" / "greet.sh")

    shutil.copy(REPO_ROOT / "demo" / "config.json", artalized / "config.json")
    shutil.copy(
        REPO_ROOT / "demo" / "llm_model_mapping.json",
        artalized / "llm_model_mapping.json",
    )
    return workspace


@pytest.fixture(scope="session")
def non_editable_engine_bin(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The ``bin/`` of one throwaway, non-editable ``artalized-engine`` venv, built once per session.

    A build failure errors every test that requests this fixture; it never skips
    (REQ-SECURITY-010 AC-007).
    """
    return build_non_editable_engine_venv(tmp_path_factory.mktemp("non-editable-engine") / "venv")

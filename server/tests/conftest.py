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

"""Shared fixtures for the server test suite."""

import os
import shutil
import tempfile
from pathlib import Path

import pytest

from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR, PERSONAL_PACK_SOURCE_ENV_VAR
from tests.real_model_opt_in import MARKER_NAME, OPT_IN_ENV_VAR, real_model_skip_reason

# Variables a server or engine launcher exports that change how the code under
# test behaves: the sandbox kill switch, the pack-source override and the
# checkout a PYTHONPATH points at.
HARNESS_ENVIRONMENT_VARIABLES = ("ARTALIZED_SANDBOX", "ARTALIZED_PACK_SOURCE", "PYTHONPATH")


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


SESSION_HOME_KEY = pytest.StashKey[Path]()
USER_LOCATION_ENV_VARS = ("XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME")


def _confine_home_to_session_directory(config: pytest.Config) -> None:
    """Point HOME at a throwaway directory for the whole pytest process.

    The server resolves ``~/.artalized/registered-service.json``, ``state.db`` and
    ``config.toml`` from HOME, several of them into module constants at import time, and
    a server started with ``--config-dir`` on a git workspace *writes* its pinned
    endpoint into that record. A test that launched one without its own HOME therefore
    rewrote the owner's real record (and broke the owner's ``artalized`` CLI). Setting
    HOME here, before any ``artalized_*`` module is imported (collection comes after
    ``pytest_configure``), confines the import-time constants as well as every
    subprocess a test starts, which inherits this environment. The per-test
    ``isolated_home`` fixture narrows it further.
    """
    session_home = Path(tempfile.mkdtemp(prefix="artalized-test-home-", dir=_temp_root()))
    os.environ["HOME"] = str(session_home)
    for variable in USER_LOCATION_ENV_VARS:
        os.environ.pop(variable, None)
    config.stash[SESSION_HOME_KEY] = session_home


def _temp_root() -> str | None:
    """The disk temp root of :func:`_route_pytest_temp_to_disk` (short, so socket paths fit)."""
    return os.environ.get(PYTEST_TEMPROOT_ENV_VAR)


def pytest_unconfigure(config: pytest.Config) -> None:
    """Remove the session HOME created by :func:`_confine_home_to_session_directory`."""
    session_home = config.stash.get(SESSION_HOME_KEY, None)
    if session_home is not None:
        shutil.rmtree(session_home, ignore_errors=True)


def pytest_configure(config: pytest.Config) -> None:
    """Register the markers this suite uses and confine HOME."""
    _route_pytest_temp_to_disk()
    _confine_home_to_session_directory(config)
    config.addinivalue_line(
        "markers",
        "no_claude_session: run the test with no variable that could authenticate "
        "a Claude Code node, so the pre-spawn session check refuses it",
    )
    config.addinivalue_line(
        "markers",
        f"{MARKER_NAME}: the test invokes a real AI model (costs money per run); skipped "
        f"unless {OPT_IN_ENV_VAR}=1 is set",
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Skip every ``real_model_e2e`` test unless the operator opted in."""
    skip_reason = real_model_skip_reason(os.environ)
    if skip_reason is None:
        return
    for item in items:
        if item.get_closest_marker(MARKER_NAME) is not None:
            item.add_marker(pytest.mark.skip(reason=skip_reason))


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
def isolated_home(tmp_path_factory, monkeypatch) -> Path:
    """Give every test its own empty HOME, so nothing it starts shares or reads a real one.

    Subprocesses (servers, engines, the CLI) inherit it, so a pinned server's
    registered-service record, a ``dev.json`` or a ``config.toml`` lands under this
    directory. The session-wide HOME of ``pytest_configure`` backs the module constants
    computed at import; this one isolates tests from each other.
    """
    test_home = tmp_path_factory.mktemp("home")
    monkeypatch.setenv("HOME", str(test_home))
    for variable in USER_LOCATION_ENV_VARS:
        monkeypatch.delenv(variable, raising=False)
    return test_home


@pytest.fixture(autouse=True)
def isolated_platform_pack_source(tmp_path_factory, monkeypatch):
    """Point first-party pack resolution at an empty pack source.

    The server resolves first-party packs by walking up from its own module,
    which in a development checkout lands on the repository's real `packs/`.
    A test asserting on a temporary workspace's packs would then see five packs
    it never created -- and, worse, would silently pass or fail on whatever the
    repository happens to ship that day.

    Every test therefore starts from "the platform ships nothing", and a test
    that is *about* platform resolution points the variable at its own fixture
    pack source (or at the repository's) explicitly.
    """
    empty_source = tmp_path_factory.mktemp("empty-pack-source")
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(empty_source))


@pytest.fixture(autouse=True)
def isolated_personal_pack_source(tmp_path_factory, monkeypatch):
    """Point the personal pack source at an empty directory.

    The default source is `~/.artalized/packs/`, so a developer's own personal packs
    would otherwise appear in every listing a test makes. A test about the personal
    source points the variable at its own fixture source explicitly.
    """
    empty_source = tmp_path_factory.mktemp("empty-personal-pack-source")
    monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(empty_source))


@pytest.fixture
def isolated_environment(tmp_path, monkeypatch):
    """Pin the ambient environment so a test passes under any caller's shell.

    Side effects only: deletes the harness variables (an agent shell under a
    server that disabled the sandbox inherits them) and points HOME at an empty
    directory under ``tmp_path``, so the owner's ``~/.artalized`` (``dev.json``,
    ``registered-service.json``) is never read. A test that needs the resulting
    environment as a dict, to pass to a subprocess as ``env=``, requests
    ``isolated_environment_snapshot`` instead.
    """
    for variable in HARNESS_ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    isolated_home = tmp_path / "isolated-home"
    isolated_home.mkdir()
    monkeypatch.setenv("HOME", str(isolated_home))


@pytest.fixture
def isolated_environment_snapshot(isolated_environment):
    """Return the isolated environment as a dict, for a subprocess ``env=``."""
    return dict(os.environ)

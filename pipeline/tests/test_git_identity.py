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

"""A sandboxed step commits with the name and email of the owner's global git config."""

import subprocess
import uuid
from pathlib import Path

import pytest

from artalized_pipeline import runner
from artalized_pipeline.git_identity import owner_git_identity, write_identity_config
from artalized_pipeline.runner import (
    _extension_policy,
    _run_git_identity_dir,
    cleanup_run_home_dirs,
)
from artalized_pipeline.sandbox import run_extension, sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(), reason="host lacks a usable bubblewrap sandbox"
)
COMMIT = "git commit -q --allow-empty -m test && git log -1 --format='%an <%ae>'"


@pytest.fixture
def run_id():
    generated = f"test-git-identity-{uuid.uuid4()}"
    yield generated
    cleanup_run_home_dirs(generated)


@pytest.fixture
def owner_home(tmp_path: Path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(runner, "owner_git_identity", owner_git_identity)
    for name in ("GIT_CONFIG_GLOBAL", "XDG_CONFIG_HOME", "ARTALIZED_SANDBOX"):
        monkeypatch.delenv(name, raising=False)
    return home


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    path = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    return path.resolve()


def _configure(home: Path, text: str) -> None:
    (home / ".gitconfig").write_text(text)


def _commit_in_sandbox(repository: Path, run_id: str) -> str:
    policy = _extension_policy(workspace_root=repository, exec_cwd=repository, run_id=run_id)
    result = run_extension(["bash", "-c", COMMIT], policy, enforced=True)
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


@requires_sandbox
def test_a_step_commits_as_the_owner(owner_home, repository, run_id):
    _configure(owner_home, '[user]\n\tname = Ann "A" Smith; Jr\n\temail = ann@example.com\n')
    expected = owner_git_identity(repository)

    author = _commit_in_sandbox(repository, run_id)

    assert author == f"{expected['user.name']} <ann@example.com>"


@requires_sandbox
def test_the_identity_of_the_repository_wins(owner_home, repository, run_id):
    _configure(owner_home, "[user]\n\tname = Ann\n\temail = ann@example.com\n")
    for key, value in (("user.name", "Work Ann"), ("user.email", "ann@work.example")):
        subprocess.run(["git", "-C", str(repository), "config", key, value], check=True)

    assert _commit_in_sandbox(repository, run_id) == "Work Ann <ann@work.example>"


def test_only_the_name_and_the_email_are_read(owner_home, repository, run_id):
    _configure(
        owner_home,
        "[user]\n\tname = Ann\n\tsigningkey = SECRET\n"
        '[url "https://token@example.com"]\n\tinsteadOf = https://example.com\n',
    )

    policy = _extension_policy(workspace_root=repository, exec_cwd=repository, run_id=run_id)

    config = Path(policy.sandbox_env()["GIT_CONFIG_SYSTEM"]).read_text()
    assert config == '[user]\n\tname = "Ann"\n'


def test_an_include_for_the_place_of_the_repository_applies(owner_home, repository):
    (owner_home / "work.inc").write_text("[user]\n\temail = ann@work.example\n")
    _configure(
        owner_home,
        "[user]\n\temail = ann@example.com\n"
        f'[includeIf "gitdir:{repository.parent}/"]\n\tpath = {owner_home}/work.inc\n',
    )

    assert owner_git_identity(repository) == {"user.email": "ann@work.example"}


def test_no_identity_leaves_the_step_as_it_is(owner_home, repository, run_id):
    policy = _extension_policy(workspace_root=repository, exec_cwd=repository, run_id=run_id)

    assert "GIT_CONFIG_SYSTEM" not in policy.sandbox_env()


def test_the_file_goes_with_the_run(owner_home, repository, run_id):
    _configure(owner_home, "[user]\n\tname = Ann\n")
    _extension_policy(workspace_root=repository, exec_cwd=repository, run_id=run_id)

    cleanup_run_home_dirs(run_id)

    assert not (_run_git_identity_dir(run_id) / "gitconfig").exists()


@pytest.mark.parametrize("name", ['quote " and \\ slash', "tab\there", " padded ", "a # b ; c"])
def test_a_written_name_reads_back_unchanged(tmp_path, name):
    config = write_identity_config(tmp_path, {"user.name": name})

    read = subprocess.run(
        ["git", "config", "--file", str(config), "-z", "user.name"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.rstrip("\0")
    assert read == name

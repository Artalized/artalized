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

"""The remembered key: one computation per request, no file read while the fingerprint holds."""

import argparse
import os
import time
from pathlib import Path

import pytest

from artalized_pipeline import generation_key, pack_resolution
from artalized_pipeline.cli import _stub_coverage_generate_command
from artalized_pipeline.generated_packs import (
    compute_generation_key,
    generation_key_scope,
    remembered_generation_key,
)
from tests.test_generated_pack_resolution import (
    GENERATED_NAME,
    PLATFORM_PACKS,
    _publish,
    _workspace,
)
from tests.test_generated_packs_store import (
    GENERATOR_SOURCE,
    INPUT_PATH,
    _make_extension,
    _make_owner,
    _make_workspace,
    _write_input,
)

REGISTRATIONS = 30
SCRIPT_NODES_ADDED = 10
NESTED_WORKTREES = 12
GIT_DATA_FILES = 5000


@pytest.fixture(autouse=True)
def forget_remembered_keys():
    generation_key._KEY_MEMO.clear()
    yield
    generation_key._KEY_MEMO.clear()


@pytest.fixture
def owner(tmp_path: Path):
    return _make_owner(_make_extension(tmp_path))


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return _make_workspace(tmp_path)


@pytest.fixture
def digested(monkeypatch) -> list[Path]:
    """Every path whose content is read for the key, in order."""
    reads: list[Path] = []
    original = generation_key._file_digest

    def counting(path: Path) -> str:
        reads.append(path)
        return original(path)

    monkeypatch.setattr(generation_key, "_file_digest", counting)
    return reads


@pytest.fixture
def computations(monkeypatch) -> list[Path]:
    """The workspace of every call to compute_generation_key."""
    calls: list[Path] = []
    original = generation_key.compute_generation_key

    def counting(workspace_root, *arguments, **keywords):
        calls.append(workspace_root)
        return original(workspace_root, *arguments, **keywords)

    monkeypatch.setattr(generation_key, "compute_generation_key", counting)
    return calls


@pytest.fixture
def statuses(monkeypatch) -> list[Path]:
    """Every path whose status the fingerprint reads."""
    calls: list[Path] = []
    original = generation_key._file_status

    def counting(path: Path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(generation_key, "_file_status", counting)
    return calls


def test_the_remembered_key_equals_the_content_key(owner, workspace):
    assert remembered_generation_key(workspace, owner) == compute_generation_key(workspace, owner)


def test_a_scope_computes_the_key_once_however_often_it_is_resolved(owner, workspace, computations):
    with generation_key_scope():
        keys = {remembered_generation_key(workspace, owner) for _ in range(REGISTRATIONS * 2)}

    assert len(keys) == 1
    assert len(computations) == 1


def test_an_unchanged_fingerprint_reads_no_file(owner, workspace, digested):
    first = remembered_generation_key(workspace, owner)
    reads_of_the_first = len(digested)

    second = remembered_generation_key(workspace, owner)

    assert reads_of_the_first > 0
    assert second == first
    assert len(digested) == reads_of_the_first


def test_a_changed_input_changes_the_remembered_key(owner, workspace):
    before = remembered_generation_key(workspace, owner)
    _write_input(workspace, {"mode": "ok", "greeting": "changed"})

    assert remembered_generation_key(workspace, owner) != before


def test_a_changed_generator_file_changes_the_remembered_key(owner, workspace):
    before = remembered_generation_key(workspace, owner)
    (owner.pack_root / "generator" / "extra.py").write_text("x = 1\n")

    assert remembered_generation_key(workspace, owner) != before


def test_a_removed_input_changes_the_remembered_key(owner, workspace):
    before = remembered_generation_key(workspace, owner)
    (workspace / INPUT_PATH).unlink()

    assert remembered_generation_key(workspace, owner) != before


def test_a_file_as_young_as_the_fingerprint_is_read_again(owner, workspace, digested):
    future = time.time() + 3600
    os.utime(workspace / INPUT_PATH, (future, future))
    remembered_generation_key(workspace, owner)
    reads_of_the_first = len(digested)

    remembered_generation_key(workspace, owner)

    assert len(digested) > reads_of_the_first


def test_a_rewrite_that_keeps_size_and_time_is_missed_by_the_memo_but_not_by_a_run_start(
    owner, workspace
):
    target = workspace / INPUT_PATH
    old_time = time.time() - 3600
    os.utime(target, (old_time, old_time))
    remembered = remembered_generation_key(workspace, owner)
    size = target.stat().st_size
    target.write_text(target.read_text().replace("hello", "jello"))
    os.utime(target, (old_time, old_time))

    assert target.stat().st_size == size
    assert remembered_generation_key(workspace, owner) == remembered

    with generation_key_scope(trust_memo=False):
        content_key = remembered_generation_key(workspace, owner)

    assert content_key == compute_generation_key(workspace, owner)
    assert content_key != remembered


def _make_large_checkout(owner) -> list[Path]:
    """Give the extension a heavy `.git/` and nested worktrees that each copy the generator."""
    pack_root = owner.pack_root
    git_data = pack_root / ".git" / "objects"
    git_data.mkdir(parents=True)
    for index in range(GIT_DATA_FILES):
        (git_data / f"object-{index}").write_text(str(index))
    nested: list[Path] = []
    for index in range(NESTED_WORKTREES):
        worktree = pack_root / ".worktrees" / f"wt-{index}"
        (worktree / "generator").mkdir(parents=True)
        (worktree / ".git").write_text("gitdir: elsewhere\n")
        (worktree / "generator" / "generate.py").write_text(GENERATOR_SOURCE)
        (worktree / "manifest.json").write_text("{}")
        nested.append(worktree)
    return [git_data.parent, *nested]


def test_a_large_checkout_is_bounded_by_counts_not_by_registrations(
    owner, workspace, digested, statuses, monkeypatch
):
    # The walk applies where the checkout is not a git work tree of its own.
    monkeypatch.setattr(generation_key, "_git_listed_paths", lambda directory: None)
    excluded = _make_large_checkout(owner)

    def listing(registrations: int) -> None:
        with generation_key_scope():
            for _ in range(registrations):
                remembered_generation_key(workspace, owner)

    listing(REGISTRATIONS)
    first_reads = list(digested)
    first_statuses = len(statuses)

    assert first_reads
    assert not [path for path in first_reads if any(path.is_relative_to(root) for root in excluded)]
    assert len(first_reads) == len(set(first_reads))

    digested.clear()
    statuses.clear()
    listing(REGISTRATIONS)

    assert digested == []
    second_statuses = len(statuses)
    statuses.clear()
    listing(1)

    assert len(statuses) == second_statuses
    assert second_statuses == first_statuses


def test_stub_coverage_generation_computes_the_generated_pack_key_once_per_command(
    tmp_path, monkeypatch
):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    reference_workspace = _workspace(tmp_path)
    _, key_directory = _publish(reference_workspace)
    pipeline_path = key_directory / "pipelines" / "hello.yaml"
    scripts_directory = key_directory / "scripts"
    scripts_directory.mkdir()
    for index in range(SCRIPT_NODES_ADDED):
        (scripts_directory / f"step_{index}.sh").write_text(f"echo {index}\n")
    extra_nodes = "".join(
        f"    extra_{index}:\n"
        "      type: script\n"
        f"      script: {GENERATED_NAME}:scripts/step_{index}.sh\n"
        "      input:\n"
        '        upstream_output: "${nodes.begin.output}"\n'
        for index in range(SCRIPT_NODES_ADDED)
    )
    pipeline_path.write_text(pipeline_path.read_text() + extra_nodes)
    collections: list[Path] = []
    original = generation_key.collect_digest_set

    def counting(workspace_root, owner):
        collections.append(workspace_root)
        return original(workspace_root, owner)

    monkeypatch.setattr(generation_key, "collect_digest_set", counting)
    arguments = argparse.Namespace(
        pipeline=str(pipeline_path),
        workspace=str(reference_workspace),
        binding_profile=None,
        format="json",
        output=str(tmp_path / "coverage.json"),
    )

    with pytest.raises(SystemExit) as exit_info:
        _stub_coverage_generate_command(arguments)

    assert exit_info.value.code == 0
    assert GENERATED_NAME in pipeline_path.read_text()
    assert 1 <= len(collections) <= 2


def test_listed_generator_files_keep_the_order_their_paths_sort_in(tmp_path, monkeypatch):
    # The key digests the files in this order: another order would change every published key.
    entries = ["a/b.py", "a-b/x.py", "a.py", "a/a/c.py", "B.py", "a_b.py"]
    for entry in entries:
        (tmp_path / entry).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / entry).write_text("x")
    monkeypatch.setattr(generation_key, "_git_listed_paths", lambda directory: list(entries))

    assert generation_key._generator_files(tmp_path) == sorted(
        tmp_path / entry for entry in entries
    )

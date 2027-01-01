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

"""The server's watcher behind the remembered generated-pack key, on a real observer and real files."""

import json
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_pipeline import generation_key
from artalized_pipeline.generated_packs import (
    compute_generation_key,
    remembered_generation_key,
)
from artalized_pipeline.pack_generator import GeneratorDeclaration, GeneratorOwner
from artalized_server.generation_key_watcher import GenerationKeyWatcher
from artalized_server.pack_key_scope import listing_resolution_scope, run_start_resolution_scope

INPUT_PATH = ".artalized/synthetic/input.json"
SETTLE_SECONDS = 10.0
POLL_SECONDS = 0.02


@pytest.fixture(autouse=True)
def forget_remembered_keys():
    generation_key._KEY_MEMO.clear()
    yield
    generation_key._KEY_MEMO.clear()


@pytest.fixture
def owner(tmp_path: Path) -> GeneratorOwner:
    extension = tmp_path / "extension"
    (extension / "generator").mkdir(parents=True)
    (extension / "generator" / "generate.py").write_text("print('generate')\n")
    (extension / "manifest.json").write_text("{}")
    declaration = GeneratorDeclaration(
        pack="synthetic-generated",
        command=("python", "generator/generate.py", "--output", "{output}"),
        input_paths=(INPUT_PATH,),
        input_settings=(),
        runtime_paths=(),
        executables=(),
    )
    return GeneratorOwner("synthetic-extension", declaration, extension)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    (root / INPUT_PATH).parent.mkdir(parents=True)
    (root / INPUT_PATH).write_text(json.dumps({"greeting": "hello"}))
    return root


@pytest.fixture
def watcher():
    started = GenerationKeyWatcher()
    started.start()
    yield started
    started.stop()


@pytest.fixture
def collections(monkeypatch) -> list[Path]:
    """The workspace of every collection of the digest set, which a served memo never makes."""
    calls: list[Path] = []
    original = generation_key.collect_digest_set

    def counting(workspace_root, owner):
        calls.append(workspace_root)
        return original(workspace_root, owner)

    monkeypatch.setattr(generation_key, "collect_digest_set", counting)
    return calls


def _wait_for(condition: Callable[[], bool]) -> bool:
    deadline = time.monotonic() + SETTLE_SECONDS
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(POLL_SECONDS)
    return condition()


def _listing_key(workspace: Path, owner: GeneratorOwner) -> str:
    with listing_resolution_scope():
        return remembered_generation_key(workspace, owner)


def test_a_watched_key_is_served_without_collecting_the_digest_set(
    watcher, owner, workspace, collections
):
    first = _listing_key(workspace, owner)
    collected = len(collections)

    assert all(_listing_key(workspace, owner) == first for _ in range(50))
    assert len(collections) == collected


def test_an_edited_generator_file_invalidates_the_remembered_key(
    watcher, owner, workspace, collections
):
    before = _listing_key(workspace, owner)

    (owner.pack_root / "generator" / "generate.py").write_text("print('edited')\n")

    assert _wait_for(lambda: _listing_key(workspace, owner) != before)
    assert _listing_key(workspace, owner) == compute_generation_key(workspace, owner)


def test_an_edited_declared_input_invalidates_the_remembered_key(watcher, owner, workspace):
    before = _listing_key(workspace, owner)

    (workspace / INPUT_PATH).write_text(json.dumps({"greeting": "changed"}))

    assert _wait_for(lambda: _listing_key(workspace, owner) != before)


def test_a_declared_input_created_later_invalidates_the_remembered_key(watcher, owner, workspace):
    (workspace / INPUT_PATH).unlink()
    before = _listing_key(workspace, owner)

    (workspace / INPUT_PATH).write_text(json.dumps({"greeting": "created"}))

    assert _wait_for(lambda: _listing_key(workspace, owner) != before)
    assert _listing_key(workspace, owner) == compute_generation_key(workspace, owner)


def test_reading_the_files_for_the_key_does_not_invalidate_it(
    watcher, owner, workspace, collections
):
    _listing_key(workspace, owner)

    for _ in range(5):
        compute_generation_key(workspace, owner)
        time.sleep(0.05)
    collected = len(collections)

    assert _listing_key(workspace, owner)
    assert len(collections) == collected


def test_a_run_start_scope_reads_contents_while_the_watch_is_healthy(watcher, owner, workspace):
    remembered = _listing_key(workspace, owner)
    target = workspace / INPUT_PATH
    original_time = target.stat().st_mtime_ns
    target.write_text(json.dumps({"greeting": "jello"}))

    with run_start_resolution_scope():
        run_start_key = remembered_generation_key(workspace, owner)

    assert run_start_key == compute_generation_key(workspace, owner)
    assert run_start_key != remembered
    assert original_time <= target.stat().st_mtime_ns


def test_a_stopped_watcher_leaves_the_per_request_check(owner, workspace, collections):
    watcher = GenerationKeyWatcher()
    watcher.start()
    first = _listing_key(workspace, owner)
    watcher.stop()
    collected = len(collections)

    assert _listing_key(workspace, owner) == first
    assert len(collections) == collected + 1


def test_a_watcher_at_its_limit_leaves_the_per_request_check(owner, workspace, collections):
    watcher = GenerationKeyWatcher(max_watched_roots=0)
    watcher.start()
    try:
        first = _listing_key(workspace, owner)
        collected = len(collections)

        assert _listing_key(workspace, owner) == first
        assert len(collections) == collected + 1
    finally:
        watcher.stop()


def test_a_dead_observer_leaves_the_per_request_check(watcher, owner, workspace, collections):
    first = _listing_key(workspace, owner)
    watcher._observer.stop()
    watcher._observer.join()
    collected = len(collections)

    assert _listing_key(workspace, owner) == first
    assert len(collections) == collected + 1


def test_a_removed_watched_directory_leaves_the_per_request_check(
    watcher, owner, workspace, collections, tmp_path
):
    first = _listing_key(workspace, owner)
    inputs = workspace / ".artalized"
    for path in sorted(inputs.rglob("*"), reverse=True):
        path.unlink() if path.is_file() else path.rmdir()
    inputs.rmdir()

    assert _wait_for(lambda: _listing_key(workspace, owner) != first)
    assert _listing_key(workspace, owner) == compute_generation_key(workspace, owner)

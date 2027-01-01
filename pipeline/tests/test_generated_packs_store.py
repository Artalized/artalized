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
"""Content key, per-key store, sandboxed generation, validation and atomic publish."""

import json
import shutil
import subprocess
import textwrap
import threading
import types
from pathlib import Path

import pytest

from artalized_pipeline import authoring, generated_packs, generation_key
from artalized_pipeline.config_root import bind_config_root, config_root, unbind_config_root
from artalized_pipeline.generated_packs import (
    GenerationError,
    compute_generation_key,
    ensure_generated_pack,
    generated_pack_directory,
    generated_pack_store,
)
from artalized_pipeline.pack_generator import GeneratorDeclaration, GeneratorOwner
from artalized_pipeline.sandbox import sandbox_available

PACK_NAME = "synthetic-generated"
EXTENSION_NAME = "synthetic-extension"
INPUT_PATH = ".artalized/synthetic/input.json"
SETTINGS_PATH = ".artalized/synthetic-config.json"

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(), reason="host lacks a usable bubblewrap sandbox"
)

# A generator driven entirely by its one declared input file, so a test selects a behaviour
# by writing the input and nothing else.
GENERATOR_SOURCE = textwrap.dedent(
    """
    import json
    import os
    import pathlib
    import socket
    import sys
    import time

    workspace = pathlib.Path(os.environ["ARTALIZED_GENERATOR_WORKSPACE"])
    output = pathlib.Path(os.environ["ARTALIZED_GENERATOR_OUTPUT"])
    settings = json.loads(os.environ["ARTALIZED_GENERATOR_SETTINGS"])
    request = json.loads((workspace / ".artalized/synthetic/input.json").read_text())
    mode = request.get("mode", "ok")

    if mode == "fail":
        print("synthetic generator exploded", file=sys.stderr)
        sys.exit(3)
    if mode == "sleep":
        time.sleep(30)
    if mode == "network":
        socket.create_connection(("192.0.2.1", 9), timeout=2)
    if mode == "read-undeclared":
        (output / "leak.txt").write_text((workspace / "undeclared.txt").read_text())
    if mode == "write-outside":
        (workspace / "escaped.txt").write_text("escaped")
    if mode == "import-path":
        import artalized_pipeline
        (output / "imported.txt").write_text(artalized_pipeline.__file__)
    if mode == "authoring":
        from artalized_pipeline import authoring
        (output / "authoring.txt").write_text(authoring.AUTHORING_VERSION)

    name = "synthetic-generated"
    (output / "manifest.json").write_text(json.dumps({"name": name, "version": "0.1.0"}))
    (output / "pipelines").mkdir()
    node_type = "no-such-node-type" if mode == "invalid" else "script"
    (output / "pipelines" / "hello.yaml").write_text(
        "pipeline:\\n"
        "  id: hello\\n"
        "  nodes:\\n"
        "    begin:\\n"
        "      type: start\\n"
        "      run_lane: main\\n"
        "    greet:\\n"
        f"      type: {node_type}\\n"
        f"      script: echo {request.get('greeting', 'hi')}-{settings['synthetic.greeting']}\\n"
        "      input:\\n"
        "        upstream: ${nodes.begin.output}\\n"
    )
    """
)

VALID_INPUT = {"mode": "ok", "greeting": "hello"}


def _write_input(workspace: Path, payload: dict) -> None:
    target = workspace / INPUT_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload))


def _make_extension(root: Path) -> Path:
    extension = root / "extension"
    (extension / "generator").mkdir(parents=True)
    (extension / "generator" / "generate.py").write_text(GENERATOR_SOURCE)
    (extension / "manifest.json").write_text(
        json.dumps(
            {
                "name": EXTENSION_NAME,
                "config_sources": {"files": [SETTINGS_PATH], "settings": {}},
            }
        )
    )
    return extension


def _make_owner(extension: Path) -> GeneratorOwner:
    declaration = GeneratorDeclaration(
        pack=PACK_NAME,
        command=("python", "generator/generate.py", "--output", "{output}"),
        input_paths=(INPUT_PATH,),
        input_settings=("synthetic.greeting",),
        runtime_paths=(),
        executables=(),
    )
    return GeneratorOwner(EXTENSION_NAME, declaration, extension)


def _make_workspace(root: Path, name: str = "workspace", payload: dict | None = None) -> Path:
    workspace = root / name
    workspace.mkdir()
    _write_input(workspace, payload or VALID_INPUT)
    (workspace / SETTINGS_PATH).write_text(json.dumps({"synthetic": {"greeting": "world"}}))
    (workspace / "undeclared.txt").write_text("secret")
    return workspace


@pytest.fixture
def extension(tmp_path: Path) -> GeneratorOwner:
    return _make_owner(_make_extension(tmp_path))


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return _make_workspace(tmp_path)


class TestContentKey:
    def test_key_is_stable_across_workspace_copies_at_different_paths(
        self, tmp_path, extension, workspace
    ):
        copied = tmp_path / "elsewhere" / "deeper" / "copy"
        shutil.copytree(workspace, copied)

        assert compute_generation_key(workspace, extension) == compute_generation_key(
            copied, extension
        )

    def test_key_changes_with_a_declared_input(self, extension, workspace):
        before = compute_generation_key(workspace, extension)
        _write_input(workspace, {"mode": "ok", "greeting": "changed"})

        assert compute_generation_key(workspace, extension) != before

    def test_creating_a_missing_declared_input_changes_the_key(self, tmp_path, extension):
        bare = tmp_path / "bare"
        bare.mkdir()
        before = compute_generation_key(bare, extension)
        _write_input(bare, VALID_INPUT)

        assert compute_generation_key(bare, extension) != before

    def test_key_changes_with_a_declared_setting(self, extension, workspace):
        before = compute_generation_key(workspace, extension)
        (workspace / SETTINGS_PATH).write_text(json.dumps({"synthetic": {"greeting": "moon"}}))

        assert compute_generation_key(workspace, extension) != before

    def test_unset_setting_differs_from_an_empty_string_setting(self, extension, workspace):
        config = workspace / SETTINGS_PATH
        config.write_text("{}")
        unset_key = compute_generation_key(workspace, extension)
        config.write_text(json.dumps({"synthetic": {"greeting": ""}}))

        assert compute_generation_key(workspace, extension) != unset_key

    def test_key_changes_with_a_generator_file(self, extension, workspace):
        before = compute_generation_key(workspace, extension)
        (extension.pack_root / "generator" / "extra.py").write_text("x = 1\n")

        assert compute_generation_key(workspace, extension) != before

    def test_bytecode_caches_do_not_change_the_key(self, extension, workspace):
        before = compute_generation_key(workspace, extension)
        cache = extension.pack_root / "generator" / "__pycache__"
        cache.mkdir()
        (cache / "generate.cpython-312.pyc").write_bytes(b"\x00")

        assert compute_generation_key(workspace, extension) == before

    def test_version_control_data_and_nested_checkouts_do_not_change_the_key(
        self, monkeypatch, extension, workspace
    ):
        monkeypatch.setattr(generation_key, "_git_listed_paths", lambda directory: None)
        pack_root = extension.pack_root
        (pack_root / ".git").mkdir()
        (pack_root / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
        worktree = pack_root / ".worktrees" / "feature"
        (worktree / "generator").mkdir(parents=True)
        (worktree / ".git").write_text("gitdir: elsewhere\n")
        (worktree / "generator" / "generate.py").write_text("x = 1\n")
        (pack_root / "vendored").mkdir()
        (pack_root / "vendored" / ".git").write_text("gitdir: stray\n")
        (pack_root / "vendored" / "module.py").write_text("v = 1\n")
        before = compute_generation_key(workspace, extension)

        (pack_root / ".git" / "HEAD").write_text("ref: refs/heads/other\n")
        (pack_root / ".git" / "objects").mkdir()
        (pack_root / ".git" / "objects" / "pack-1").write_text("blob")
        (worktree / "generator" / "generate.py").write_text("x = 2\n")
        (pack_root / "vendored" / ".git").write_text("gitdir: changed\n")
        (pack_root / "vendored" / "module.py").write_text("v = 2\n")

        assert compute_generation_key(workspace, extension) == before

        (pack_root / "generator" / "generate.py").write_text(GENERATOR_SOURCE + "\n# edit\n")

        assert compute_generation_key(workspace, extension) != before

    def test_a_declared_input_directory_skips_git_entries_and_nested_checkouts(
        self, tmp_path, extension
    ):
        workspace = tmp_path / "directory-input"
        inputs = workspace / ".artalized" / "synthetic"
        (inputs / "nested").mkdir(parents=True)
        (inputs / "input.json").write_text("{}")
        (inputs / "nested" / ".git").write_text("gitdir: x\n")
        (inputs / "nested" / "other.json").write_text("{}")
        (inputs / ".git").mkdir()
        (inputs / ".git" / "HEAD").write_text("a")
        owner = GeneratorOwner(
            EXTENSION_NAME,
            GeneratorDeclaration(
                pack=PACK_NAME,
                command=extension.declaration.command,
                input_paths=(".artalized/synthetic",),
                input_settings=(),
                runtime_paths=(),
                executables=(),
            ),
            extension.pack_root,
        )
        before = compute_generation_key(workspace, owner)

        (inputs / "nested" / "other.json").write_text('{"changed": true}')
        (inputs / ".git" / "HEAD").write_text("b")

        assert compute_generation_key(workspace, owner) == before

        (inputs / "input.json").write_text('{"changed": true}')

        assert compute_generation_key(workspace, owner) != before

    @pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
    def test_inside_a_git_work_tree_ignored_files_leave_the_key_and_untracked_ones_stay(
        self, extension, workspace
    ):
        pack_root = extension.pack_root
        subprocess.run(["git", "init", "-q"], cwd=pack_root, check=True)
        (pack_root / ".gitignore").write_text(".pytest_cache/\n.venv/\n")
        subprocess.run(["git", "add", "."], cwd=pack_root, check=True)
        worktree = pack_root / ".worktrees" / "feature"
        (worktree / "generator").mkdir(parents=True)
        (worktree / ".git").write_text("gitdir: elsewhere\n")
        (worktree / "generator" / "generate.py").write_text("x = 1\n")
        (pack_root / ".pytest_cache").mkdir()
        (pack_root / ".pytest_cache" / "state").write_text("one")
        before = compute_generation_key(workspace, extension)

        (pack_root / ".git" / "extra").write_text("changed")
        (worktree / "generator" / "generate.py").write_text("x = 2\n")
        (pack_root / ".pytest_cache" / "state").write_text("two")
        (pack_root / ".venv").mkdir()
        (pack_root / ".venv" / "pyvenv.cfg").write_text("home = x")

        assert compute_generation_key(workspace, extension) == before

        (pack_root / "generator" / "generate.py").write_text(GENERATOR_SOURCE + "\n# tracked\n")
        tracked_edit = compute_generation_key(workspace, extension)

        assert tracked_edit != before

        (pack_root / "generator" / "untracked.py").write_text("y = 1\n")

        assert compute_generation_key(workspace, extension) != tracked_edit

    @pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
    def test_a_declared_input_is_never_filtered_by_ignore_rules(self, extension, workspace):
        pack_root = extension.pack_root
        subprocess.run(["git", "init", "-q"], cwd=pack_root, check=True)
        (workspace / ".gitignore").write_text(".artalized/\n")
        before = compute_generation_key(workspace, extension)

        _write_input(workspace, {"mode": "ok", "greeting": "changed"})

        assert compute_generation_key(workspace, extension) != before

    def test_key_changes_with_the_authoring_version(self, monkeypatch, extension, workspace):
        before = compute_generation_key(workspace, extension)
        monkeypatch.setattr(generation_key, "AUTHORING_VERSION", "99.0.0")

        assert compute_generation_key(workspace, extension) != before

    def test_undeclared_workspace_file_does_not_change_the_key(self, extension, workspace):
        before = compute_generation_key(workspace, extension)
        (workspace / "undeclared.txt").write_text("changed")
        (workspace / "another.txt").write_text("new")

        assert compute_generation_key(workspace, extension) == before

    def test_glob_input_covers_every_match(self, tmp_path, extension, workspace):
        glob_owner = GeneratorOwner(
            EXTENSION_NAME,
            GeneratorDeclaration(
                pack=PACK_NAME,
                command=extension.declaration.command,
                input_paths=(".artalized/synthetic/*.json",),
                input_settings=(),
                runtime_paths=(),
                executables=(),
            ),
            extension.pack_root,
        )
        before = compute_generation_key(workspace, glob_owner)
        (workspace / ".artalized/synthetic/second.json").write_text("{}")

        assert compute_generation_key(workspace, glob_owner) != before

    def test_key_is_a_32_character_hex_prefix(self, extension, workspace):
        key = compute_generation_key(workspace, extension)

        assert len(key) == 32 and int(key, 16) >= 0


class TestStoreLocation:
    def test_store_lives_under_the_config_root(self, workspace):
        assert generated_pack_store(workspace) == config_root(workspace) / "packs-generated"

    def test_pack_directory_is_store_pack_key(self, workspace):
        directory = generated_pack_directory(workspace, PACK_NAME, "abc")

        assert directory == generated_pack_store(workspace) / PACK_NAME / "abc"

    def test_shared_config_root_keeps_both_keys(self, tmp_path, extension):
        shared = tmp_path / "shared-config"
        shared.mkdir()
        first = _make_workspace(tmp_path, "first", {"mode": "ok", "greeting": "one"})
        second = _make_workspace(tmp_path, "second", {"mode": "ok", "greeting": "two"})
        bind_config_root(first, shared)
        bind_config_root(second, shared)
        try:
            first_directory = ensure_generated_pack(first, extension)
            second_directory = ensure_generated_pack(second, extension)

            assert first_directory != second_directory
            assert first_directory.is_dir() and second_directory.is_dir()
            assert first_directory.parent == second_directory.parent
            assert first_directory.is_relative_to(shared)
            assert "one" in (first_directory / "pipelines" / "hello.yaml").read_text()
            assert "two" in (second_directory / "pipelines" / "hello.yaml").read_text()
        finally:
            unbind_config_root(first)
            unbind_config_root(second)


class TestGeneration:
    def test_generation_publishes_the_pack_under_its_key(self, extension, workspace):
        directory = ensure_generated_pack(workspace, extension)

        key = compute_generation_key(workspace, extension)
        assert directory == generated_pack_directory(workspace, PACK_NAME, key)
        assert json.loads((directory / "manifest.json").read_text())["name"] == PACK_NAME
        assert "hello-world" in (directory / "pipelines" / "hello.yaml").read_text()

    def test_second_call_reuses_the_published_directory(self, monkeypatch, extension, workspace):
        first = ensure_generated_pack(workspace, extension)
        monkeypatch.setattr(
            generated_packs,
            "_run_generator",
            lambda *args: pytest.fail("generator ran for a published key"),
        )

        assert ensure_generated_pack(workspace, extension) == first

    def test_no_staging_or_partial_directory_is_left_behind(self, extension, workspace):
        directory = ensure_generated_pack(workspace, extension)

        leftovers = [
            entry.name for entry in directory.parent.iterdir() if entry.name.startswith(".staging-")
        ]
        assert leftovers == []

    def test_generation_failure_carries_the_generator_stderr(self, extension, workspace):
        _write_input(workspace, {"mode": "fail"})

        with pytest.raises(GenerationError) as raised:
            ensure_generated_pack(workspace, extension)

        assert "synthetic generator exploded" in raised.value.reason
        assert raised.value.pack == PACK_NAME
        assert raised.value.extension == EXTENSION_NAME
        assert EXTENSION_NAME in str(raised.value)

    def test_time_limit_refuses_a_slow_generator(self, monkeypatch, extension, workspace):
        monkeypatch.setattr(generated_packs, "GENERATION_WALL_CLOCK_SECONDS", 1)
        _write_input(workspace, {"mode": "sleep"})

        with pytest.raises(GenerationError, match="wall-clock"):
            ensure_generated_pack(workspace, extension)

    def test_invalid_output_is_refused_and_the_key_directory_does_not_exist(
        self, extension, workspace
    ):
        _write_input(workspace, {"mode": "invalid"})
        key = compute_generation_key(workspace, extension)

        with pytest.raises(GenerationError) as raised:
            ensure_generated_pack(workspace, extension)

        assert "hello.yaml" in raised.value.reason
        assert not generated_pack_directory(workspace, PACK_NAME, key).exists()

    def test_output_naming_another_pack_is_refused(self, extension, workspace, tmp_path):
        renamed = tmp_path / "renamed-extension"
        shutil.copytree(extension.pack_root, renamed)
        script = renamed / "generator" / "generate.py"
        script.write_text(
            script.read_text().replace('name = "synthetic-generated"', 'name = "some-other-pack"')
        )
        owner = GeneratorOwner(EXTENSION_NAME, extension.declaration, renamed)

        with pytest.raises(GenerationError, match="some-other-pack"):
            ensure_generated_pack(workspace, owner)

    def test_generator_imports_the_authoring_module_from_the_platform_environment(
        self, extension, workspace
    ):
        _write_input(workspace, {"mode": "authoring"})

        directory = ensure_generated_pack(workspace, extension)

        assert (directory / "authoring.txt").read_text() == authoring.AUTHORING_VERSION

    def test_validate_generated_output_reports_a_missing_manifest(self, tmp_path, workspace):
        staged = tmp_path / "staged"
        (staged / "pipelines").mkdir(parents=True)

        problems = generated_packs.validate_generated_output(workspace, PACK_NAME, staged)

        assert any("manifest.json" in problem for problem in problems)


class TestGeneratorImportPath:
    """The generator imports the `artalized_pipeline` the launching process imported (REQ-BUG-036)."""

    @staticmethod
    def _launch_from_a_decoy_copy(monkeypatch, tmp_path: Path) -> Path:
        """Make the launching process look as if it imported a copy of the package at a new path."""
        package = tmp_path / "launched-with" / "artalized_pipeline"
        package.mkdir(parents=True)
        (package / "__init__.py").write_text("")
        stand_in = types.SimpleNamespace(__file__=str(package / "__init__.py"))
        monkeypatch.setattr(generated_packs, "artalized_pipeline", stand_in)
        return package / "__init__.py"

    def _imported_by_the_generator(self, extension, workspace) -> str:
        _write_input(workspace, {"mode": "import-path"})
        directory = ensure_generated_pack(workspace, extension)
        return (directory / "imported.txt").read_text()

    def test_the_policy_names_the_directory_holding_the_launching_package(
        self, tmp_path, monkeypatch, extension, workspace
    ):
        launched = self._launch_from_a_decoy_copy(monkeypatch, tmp_path)
        staging = tmp_path / "staging"
        (staging / "output").mkdir(parents=True)

        policy = generated_packs._generation_policy(
            workspace, extension, staging, staging / "output", {}
        )

        assert policy.env.get("PYTHONPATH") == str(launched.parent.parent)

    def test_unconfined_generator_imports_the_launching_package(
        self, tmp_path, monkeypatch, extension, workspace
    ):
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        launched = self._launch_from_a_decoy_copy(monkeypatch, tmp_path)

        assert self._imported_by_the_generator(extension, workspace) == str(launched)

    @requires_sandbox
    def test_sandboxed_generator_imports_the_launching_package(
        self, tmp_path, monkeypatch, extension, workspace
    ):
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        launched = self._launch_from_a_decoy_copy(monkeypatch, tmp_path)

        assert self._imported_by_the_generator(extension, workspace) == str(launched)

    def test_generator_imports_the_real_package_when_it_was_not_substituted(
        self, monkeypatch, extension, workspace
    ):
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

        imported = self._imported_by_the_generator(extension, workspace)

        assert imported == generated_packs.artalized_pipeline.__file__


@requires_sandbox
class TestGeneratorConfinement:
    def test_generator_has_no_network(self, extension, workspace):
        _write_input(workspace, {"mode": "network"})

        with pytest.raises(GenerationError) as raised:
            ensure_generated_pack(workspace, extension)

        assert "OSError" in raised.value.reason or "unreachable" in raised.value.reason.lower()

    def test_generator_cannot_read_an_undeclared_workspace_file(self, extension, workspace):
        _write_input(workspace, {"mode": "read-undeclared"})

        with pytest.raises(GenerationError) as raised:
            ensure_generated_pack(workspace, extension)

        assert "undeclared.txt" in raised.value.reason

    def test_generator_cannot_write_outside_its_output(self, extension, workspace):
        _write_input(workspace, {"mode": "write-outside"})

        try:
            ensure_generated_pack(workspace, extension)
        except GenerationError:
            pass  # a refused write and a write into the private namespace both leave the host intact

        assert not (workspace / "escaped.txt").exists()


class TestConcurrency:
    def test_two_callers_for_one_key_run_the_generator_once(
        self, monkeypatch, extension, workspace
    ):
        invocations: list[str] = []
        original = generated_packs._run_generator

        def counting(*args):
            invocations.append("run")
            return original(*args)

        monkeypatch.setattr(generated_packs, "_run_generator", counting)
        results: list[Path] = []
        failures: list[BaseException] = []
        barrier = threading.Barrier(2)

        def call() -> None:
            try:
                barrier.wait()
                results.append(ensure_generated_pack(workspace, extension))
            except BaseException as error:  # noqa: BLE001 - surfaced by the assertion below
                failures.append(error)

        threads = [threading.Thread(target=call) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert failures == []
        assert len(invocations) == 1
        assert len(set(results)) == 1

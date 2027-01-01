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
"""The reference generator on its own: output shape, determinism and schema validity."""

import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import jsonschema
import pytest
import yaml

from artalized_pipeline import generated_packs
from artalized_pipeline.authoring import NODE_EXECUTABLE_ALLOWLIST
from artalized_pipeline.pack_generator import GeneratorOwner, parse_generator
from artalized_pipeline.sandbox import sandbox_available

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_PACK = REPOSITORY_ROOT / "packs" / "reference"
GENERATOR_FIXTURES = REFERENCE_PACK / "generator" / "fixtures"
PIPELINE_SCHEMA = (
    REPOSITORY_ROOT / "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json"
)
DECLARED_INPUT = ".artalized/reference-generator/input.json"
DECLARED_RUNTIME = ".artalized/reference-generator/runtime/greet.sh"
GREETING_SETTING = "reference_generator.greeting"


def _seed_workspace(root: Path, pipelines: list[str] | None = None) -> Path:
    workspace = root / "workspace"
    (workspace / ".artalized/reference-generator/runtime").mkdir(parents=True)
    request = json.loads((GENERATOR_FIXTURES / "input.json").read_text())
    if pipelines is not None:
        request["pipelines"] = pipelines
    (workspace / DECLARED_INPUT).write_text(json.dumps(request))
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", workspace / DECLARED_RUNTIME)
    return workspace


def _generate(workspace: Path, output: Path, greeting: str | None = "ahoy") -> None:
    settings = {GREETING_SETTING: greeting}
    environment = {
        "PATH": os.environ["PATH"],
        "ARTALIZED_GENERATOR_WORKSPACE": str(workspace),
        "ARTALIZED_GENERATOR_SETTINGS": json.dumps(settings),
    }
    subprocess.run(
        [sys.executable, "generator/generate.py", "--output", str(output)],
        cwd=REFERENCE_PACK,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )


def _schema_errors(pipeline_path: Path) -> list[jsonschema.ValidationError]:
    schema = json.loads(PIPELINE_SCHEMA.read_text())
    document = yaml.safe_load(pipeline_path.read_text())
    return list(jsonschema.Draft202012Validator(schema).iter_errors(document))


def test_manifest_declares_the_generator():
    manifest = json.loads((REFERENCE_PACK / "manifest.json").read_text())

    declaration = parse_generator(manifest)

    assert declaration is not None
    assert declaration.pack == "reference-generated"
    assert declaration.input_paths == (DECLARED_INPUT,)
    assert declaration.input_settings == (GREETING_SETTING,)
    assert declaration.runtime_paths == (DECLARED_RUNTIME,)
    assert declaration.executables == ("reference-greet",)
    assert "line_of_work" in manifest


def test_declared_executable_is_outside_the_platform_allowlist():
    assert "reference-greet" not in NODE_EXECUTABLE_ALLOWLIST


def test_generator_writes_manifest_and_one_pipeline_per_input_entry(tmp_path):
    workspace = _seed_workspace(tmp_path, ["hello", "farewell"])
    output = tmp_path / "output"

    _generate(workspace, output)

    manifest = json.loads((output / "manifest.json").read_text())
    reference = json.loads((REFERENCE_PACK / "manifest.json").read_text())
    assert manifest["name"] == "reference-generated"
    assert manifest["supported_artalized_version"] == reference["supported_artalized_version"]
    assert sorted(path.name for path in (output / "pipelines").iterdir()) == [
        "farewell.yaml",
        "hello.yaml",
    ]


def test_generated_pipeline_runs_the_runtime_path_and_declares_the_executable(tmp_path):
    workspace = _seed_workspace(tmp_path)
    output = tmp_path / "output"

    _generate(workspace, output, greeting="ahoy")

    pipeline = yaml.safe_load((output / "pipelines" / "hello.yaml").read_text())["pipeline"]
    runtime_node = pipeline["nodes"]["runtime_greeting"]
    executable_node = pipeline["nodes"]["declared_executable"]
    assert DECLARED_RUNTIME in runtime_node["script"]
    assert "ahoy" in runtime_node["script"]
    assert executable_node["capabilities"]["executables"] == ["reference-greet"]


def test_generated_pipeline_passes_the_pipeline_schema(tmp_path):
    workspace = _seed_workspace(tmp_path)
    output = tmp_path / "output"

    _generate(workspace, output)

    errors = _schema_errors(output / "pipelines" / "hello.yaml")

    assert [error.message for error in errors] == []


def test_greeting_with_shell_and_yaml_metacharacters_stays_one_value(tmp_path):
    workspace = _seed_workspace(tmp_path)
    output = tmp_path / "output"
    greeting = 'it\'s: a "test" $(echo no)'

    _generate(workspace, output, greeting=greeting)

    pipeline = yaml.safe_load((output / "pipelines" / "hello.yaml").read_text())["pipeline"]
    script = pipeline["nodes"]["runtime_greeting"]["script"]
    assert shlex.split(script)[-1] == greeting


def test_unset_greeting_falls_back_to_the_default(tmp_path):
    workspace = _seed_workspace(tmp_path)
    output = tmp_path / "output"

    _generate(workspace, output, greeting=None)

    assert "hello" in (output / "pipelines" / "hello.yaml").read_text()


def test_output_is_deterministic_and_free_of_absolute_paths(tmp_path):
    workspace = _seed_workspace(tmp_path)
    first = tmp_path / "first"
    second = tmp_path / "second"

    _generate(workspace, first)
    _generate(workspace, second)

    for relative in ("manifest.json", "pipelines/hello.yaml"):
        content = (first / relative).read_bytes()
        assert content == (second / relative).read_bytes()
        assert str(tmp_path).encode() not in content
    assert b"\r" not in (first / "pipelines" / "hello.yaml").read_bytes()


def test_runtime_fixture_prints_the_greeting(tmp_path):
    workspace = _seed_workspace(tmp_path)

    completed = subprocess.run(
        ["sh", DECLARED_RUNTIME, "ahoy"],
        cwd=workspace,
        capture_output=True,
        text=True,
        check=True,
    )

    assert completed.stdout.strip() == "ahoy"


@pytest.mark.parametrize("missing", [DECLARED_INPUT])
def test_generator_fails_when_a_declared_input_is_missing(tmp_path, missing):
    workspace = _seed_workspace(tmp_path)
    (workspace / missing).unlink()

    with pytest.raises(subprocess.CalledProcessError):
        _generate(workspace, tmp_path / "output")


requires_sandbox = pytest.mark.skipif(
    not sandbox_available(), reason="host lacks a usable bubblewrap sandbox"
)


def _reference_owner(extension_directory: Path = REFERENCE_PACK) -> GeneratorOwner:
    manifest = json.loads((extension_directory / "manifest.json").read_text())
    return GeneratorOwner("reference", parse_generator(manifest), extension_directory)


def _sandboxed_generate(workspace: Path, owner: GeneratorOwner, staging: Path) -> Path:
    output = staging / "output"
    output.mkdir(parents=True)
    generated_packs._run_generator(workspace, owner, staging, output)
    return output


def _tree(directory: Path) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


@requires_sandbox
def test_sandboxed_generation_is_byte_identical_across_workspace_locations(tmp_path):
    first_workspace = _seed_workspace(tmp_path / "first")
    second_workspace = _seed_workspace(tmp_path / "a" / "deeper" / "second")
    owner = _reference_owner()

    first = _sandboxed_generate(first_workspace, owner, tmp_path / "staging-first")
    second = _sandboxed_generate(second_workspace, owner, tmp_path / "staging-second")

    assert _tree(first) == _tree(second)
    assert "manifest.json" in _tree(first)


@requires_sandbox
def test_generator_reading_an_undeclared_file_fails_under_the_sandbox(tmp_path):
    workspace = _seed_workspace(tmp_path)
    (workspace / "undeclared.txt").write_text("secret")
    variant = tmp_path / "variant-extension"
    shutil.copytree(REFERENCE_PACK, variant)
    generator = variant / "generator" / "generate.py"
    source = generator.read_text()
    header = "def generate(workspace: Path, output: Path) -> None:\n"
    assert header in source
    generator.write_text(
        source.replace(header, header + '    (workspace / "undeclared.txt").read_text()\n')
    )

    with pytest.raises(generated_packs.GenerationError) as raised:
        _sandboxed_generate(workspace, _reference_owner(variant), tmp_path / "staging")

    assert "undeclared.txt" in raised.value.reason


def test_changing_an_undeclared_workspace_file_leaves_the_key_unchanged(tmp_path):
    workspace = _seed_workspace(tmp_path)
    owner = _reference_owner()
    (workspace / "undeclared.txt").write_text("first")
    before = generated_packs.compute_generation_key(workspace, owner)

    (workspace / "undeclared.txt").write_text("second")
    (workspace / "another-undeclared.txt").write_text("new")

    assert generated_packs.compute_generation_key(workspace, owner) == before

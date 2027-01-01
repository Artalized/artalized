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

"""Generator declaration parser, manifest schema and generating-extension discovery."""

import json
from pathlib import Path

import jsonschema
import pytest

import artalized_pipeline
from artalized_pipeline import deploy
from artalized_pipeline.pack_generator import (
    GeneratorDeclaration,
    GeneratorDeclarationError,
    generating_extensions,
    load_pack_generator,
    parse_generator,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = (
    Path(artalized_pipeline.__file__).resolve().parent
    / "templates"
    / "artalized"
    / "schemas"
    / "manifest.schema.json"
)


def _declaration(**overrides) -> dict:
    base = {
        "pack": "demo-generated",
        "command": ["python", "generator/generate.py", "--output", "{output}"],
        "inputs": {"paths": ["docs/*.md", "src"], "settings": ["demo.flavour"]},
        "runtime_paths": ["data/*.json"],
        "executables": ["git", "tar"],
    }
    base.update(overrides)
    return base


def _parse(declaration: dict) -> GeneratorDeclaration | None:
    return parse_generator({"name": "demo", "generator": declaration})


def test_absent_declaration_is_none():
    assert parse_generator({"name": "demo"}) is None


def test_valid_declaration_parses():
    parsed = _parse(_declaration())
    assert parsed == GeneratorDeclaration(
        pack="demo-generated",
        command=("python", "generator/generate.py", "--output", "{output}"),
        input_paths=("docs/*.md", "src"),
        input_settings=("demo.flavour",),
        runtime_paths=("data/*.json",),
        executables=("git", "tar"),
    )


def test_optional_fields_default_to_empty():
    parsed = _parse({"pack": "demo-generated", "command": ["gen", "{output}"]})
    assert parsed.input_paths == ()
    assert parsed.input_settings == ()
    assert parsed.runtime_paths == ()
    assert parsed.executables == ()


MALFORMED = {
    "missing pack": ({"pack": None}, "generator.pack"),
    "non-list command": ({"command": "gen {output}"}, "generator.command"),
    "empty command": ({"command": []}, "generator.command"),
    "missing output placeholder": ({"command": ["gen"]}, "generator.command"),
    "repeated output placeholder": (
        {"command": ["gen", "{output}", "{output}"]},
        "generator.command",
    ),
    "absolute input path": ({"inputs": {"paths": ["/etc/passwd"]}}, "generator.inputs.paths[0]"),
    "dotdot input path": ({"inputs": {"paths": ["a/../b"]}}, "generator.inputs.paths[0]"),
    "absolute runtime path": ({"runtime_paths": ["/etc"]}, "generator.runtime_paths[0]"),
    "dotdot runtime path": ({"runtime_paths": ["../x"]}, "generator.runtime_paths[0]"),
    "path-like executable": ({"executables": ["bin/git"]}, "generator.executables[0]"),
    "duplicate executable": ({"executables": ["git", "git"]}, "generator.executables[1]"),
    "non-dotted setting": ({"inputs": {"settings": ["bad name"]}}, "generator.inputs.settings[0]"),
    "unknown key": ({"surprise": 1}, "generator.surprise"),
    "unknown inputs key": ({"inputs": {"files": []}}, "generator.inputs.files"),
    "self-named pack": ({"pack": "demo"}, "generator.pack"),
    "path-like pack": ({"pack": "a/b"}, "generator.pack"),
}


@pytest.mark.parametrize("label", sorted(MALFORMED))
def test_malformed_declaration_names_the_field(label):
    overrides, field_path = MALFORMED[label]
    declaration = _declaration(**overrides)
    declaration = {key: value for key, value in declaration.items() if value is not None}
    with pytest.raises(GeneratorDeclarationError) as raised:
        _parse(declaration)
    assert field_path in str(raised.value)
    assert str(raised.value).startswith("Invalid ")


def test_non_object_declaration_is_refused():
    with pytest.raises(GeneratorDeclarationError, match="generator"):
        parse_generator({"name": "demo", "generator": ["x"]})


def _write_pack(pack_dir: Path, manifest: dict) -> None:
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def test_load_pack_generator_names_the_pack(tmp_path):
    pack_dir = tmp_path / "demo"
    _write_pack(pack_dir, {"name": "demo", "generator": {"pack": "demo", "command": ["x"]}})
    with pytest.raises(GeneratorDeclarationError, match="Pack 'demo'"):
        load_pack_generator(pack_dir, "demo")


def test_load_pack_generator_without_manifest_is_none(tmp_path):
    assert load_pack_generator(tmp_path / "missing", "missing") is None


def test_load_pack_generator_reads_the_declaration(tmp_path):
    pack_dir = tmp_path / "demo"
    _write_pack(pack_dir, {"name": "demo", "generator": _declaration()})
    assert load_pack_generator(pack_dir, "demo").pack == "demo-generated"


def _schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text())


def test_every_shipped_manifest_validates_against_the_schema():
    manifests = sorted((REPOSITORY_ROOT / "packs").glob("*/manifest.json"))
    assert manifests
    schema = _schema()
    for manifest_path in manifests:
        jsonschema.validate(json.loads(manifest_path.read_text()), schema)


def test_schema_accepts_a_valid_generator():
    jsonschema.validate(
        {"name": "demo", "version": "0.1.0", "generator": _declaration()}, _schema()
    )


@pytest.mark.parametrize(
    "bad",
    [
        {"pack": "x"},
        {"pack": "x", "command": "gen"},
        {"pack": "x", "command": ["gen"], "surprise": 1},
        {"pack": "x", "command": ["gen"], "executables": "git"},
    ],
)
def test_schema_rejects_a_malformed_generator(bad):
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"name": "demo", "generator": bad}, _schema())


def _declare_in_workspace(workspace: Path, names: list[str]) -> None:
    config = workspace / ".artalized"
    config.mkdir(exist_ok=True)
    (config / "dependencies.json").write_text(json.dumps({"packs": names}))


def _authored_pack(workspace: Path, name: str, generator: dict | None) -> None:
    manifest = {"name": name, "version": "0.1.0"}
    if generator is not None:
        manifest["generator"] = generator
    _write_pack(workspace / ".artalized" / "packs" / name, manifest)


def test_generating_extensions_without_dependencies_file_is_empty_and_creates_nothing(tmp_path):
    assert generating_extensions(tmp_path) == {}
    assert not (tmp_path / ".artalized").exists()


def test_generating_extensions_with_no_declared_packs_is_empty(tmp_path):
    _declare_in_workspace(tmp_path, [])
    assert generating_extensions(tmp_path) == {}


def test_generating_extensions_maps_generated_name_to_owner(tmp_path):
    _authored_pack(tmp_path, "ext", {"pack": "ext-generated", "command": ["gen", "{output}"]})
    _authored_pack(tmp_path, "plain", None)
    _declare_in_workspace(tmp_path, ["ext", "plain"])
    owners = generating_extensions(tmp_path)
    assert list(owners) == ["ext-generated"]
    assert owners["ext-generated"].extension == "ext"
    assert owners["ext-generated"].declaration.command == ("gen", "{output}")


def test_two_extensions_generating_one_name_are_refused_naming_both(tmp_path):
    generator = {"pack": "shared-generated", "command": ["gen", "{output}"]}
    _authored_pack(tmp_path, "first", generator)
    _authored_pack(tmp_path, "second", generator)
    _declare_in_workspace(tmp_path, ["first", "second"])
    with pytest.raises(GeneratorDeclarationError) as raised:
        generating_extensions(tmp_path)
    message = str(raised.value)
    assert "shared-generated" in message
    assert "first" in message
    assert "second" in message


def test_deploy_refuses_malformed_generator_and_writes_nothing(tmp_path):
    source = tmp_path / "pack"
    (source / "pipelines").mkdir(parents=True)
    (source / "manifest.json").write_text(
        json.dumps(
            {
                "name": "lowpack",
                "version": "1.0.0",
                "supported_artalized_version": ">=0.0.0",
                "generator": {"pack": "lowpack-generated", "command": ["gen"]},
            }
        )
    )
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(deploy.PackGeneratorError, match="generator.command"):
        deploy.deploy_pack_from_source(source, "lowpack", workspace)
    assert not (workspace / ".artalized" / "packs-fetched" / "lowpack").exists()

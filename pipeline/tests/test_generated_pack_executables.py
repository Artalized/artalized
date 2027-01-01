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

"""A generating extension's declared executables: valid for its pack, conveyed only on an exact grant."""

import json
import shutil
import sqlite3
import stat
from pathlib import Path

import jsonschema
import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import pack_resolution, runner
from artalized_pipeline.config_root import config_root
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.engine_config import EXERCISE_GENERATED_EXECUTABLES_ENV_VAR
from artalized_pipeline.entry_plan_adapter import PROBE_ALWAYS, build_entry_plan
from artalized_pipeline.exercise_run import _grant_operator_generated_executables
from artalized_pipeline.generated_packs import ensure_generated_pack, generated_pack_directory
from artalized_pipeline.models import NodeCapabilities, NodeType, PipelineNode
from artalized_pipeline.node_capabilities import (
    CapabilityDeclarationError,
    parse_node_capabilities,
)
from artalized_pipeline.pack_capability_grants import (
    GENERATED_EXECUTABLES_CAPABILITY,
    pack_holds_exact_capability,
)
from artalized_pipeline.pack_generator import generating_extensions
from artalized_pipeline.runner import NodeExecutionError, execute_script_node
from tests.test_script_interpreter import build_console_script_venv, requires_sandbox

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
PIPELINE_SCHEMA = (
    REPOSITORY_ROOT / "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json"
)
GENERATED_NAME = "reference-generated"
DECLARED = "reference-greet"
KEY = "d" * 32


@pytest.fixture(autouse=True)
def platform_pack_source(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    config_root(root).mkdir(parents=True, exist_ok=True)
    config_root(root).joinpath("dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    h.write_model_mapping(root)
    return root


def _seed_reference_generator_input(workspace: Path) -> None:
    """Give the workspace the declared input and runtime file the reference generator reads."""
    fixtures = PLATFORM_PACKS / "reference" / "generator" / "fixtures"
    runtime = workspace / ".artalized/reference-generator/runtime"
    runtime.mkdir(parents=True)
    (workspace / ".artalized/reference-generator/input.json").write_text(
        (fixtures / "input.json").read_text()
    )
    shutil.copy(fixtures / "greet.sh", runtime / "greet.sh")


def _pipeline_document() -> dict:
    return {
        "pipeline": {
            "id": "hello",
            "nodes": {
                "greet": {
                    "type": "script",
                    "script": f"{DECLARED} hi",
                    "capabilities": {"executables": [DECLARED]},
                }
            },
        }
    }


def _generated_pipeline_path(workspace: Path) -> Path:
    directory = generated_pack_directory(workspace, GENERATED_NAME, KEY)
    (directory / "pipelines").mkdir(parents=True)
    path = directory / "pipelines" / "hello.yaml"
    path.write_text(yaml.dump(_pipeline_document()))
    return path


class TestSchemaAndParsing:
    def test_the_schema_accepts_a_declared_name_and_refuses_a_malformed_one(self):
        schema = json.loads(PIPELINE_SCHEMA.read_text())
        validator = jsonschema.Draft202012Validator(schema)
        malformed = _pipeline_document()
        malformed["pipeline"]["nodes"]["greet"]["capabilities"]["executables"] = ["bad name!"]

        assert list(validator.iter_errors(_pipeline_document())) == []
        assert list(validator.iter_errors(malformed)) != []

    def test_the_parser_refuses_a_declared_name_without_the_extensions_declaration(self):
        with pytest.raises(CapabilityDeclarationError, match=DECLARED):
            parse_node_capabilities("greet", {"executables": [DECLARED]})

    def test_the_parser_accepts_a_name_the_generating_extension_declares(self):
        parsed = parse_node_capabilities(
            "greet", {"executables": [DECLARED, "git"]}, frozenset({DECLARED})
        )

        assert parsed is not None
        assert parsed.executables == (DECLARED, "git")

    def test_the_extension_declaration_never_widens_a_pipeline_of_another_pack(self, workspace):
        path = workspace / "hello.yaml"
        path.write_text(yaml.dump(_pipeline_document()))

        with pytest.raises(PipelineStartupError, match=DECLARED):
            load_pipeline_config(path, workspace_root=workspace)

    def test_a_pipeline_of_the_generated_pack_loads_with_the_declared_name(self, workspace):
        path = _generated_pipeline_path(workspace)

        config = load_pipeline_config(path, workspace_root=workspace)

        greet = next(node for node in config.nodes if node.id == "greet")
        assert greet.capabilities == NodeCapabilities(executables=(DECLARED,))

    def test_the_extensions_own_pipelines_load_with_the_declared_name(self, workspace):
        extension = workspace / ".artalized/packs/greeter"
        (extension / "pipelines").mkdir(parents=True)
        generator = {
            "pack": "greeter-generated",
            "command": ["true", "{output}"],
            "executables": [DECLARED],
        }
        (extension / "manifest.json").write_text(json.dumps({"generator": generator}))
        config_root(workspace).joinpath("dependencies.json").write_text(
            json.dumps({"packs": ["reference", "greeter"]})
        )
        path = extension / "pipelines" / "hello.yaml"
        path.write_text(yaml.dump(_pipeline_document()))

        config = load_pipeline_config(path, workspace_root=workspace)

        assert config.nodes[0].capabilities == NodeCapabilities(executables=(DECLARED,))


@pytest.fixture
def stub_binary(tmp_path, monkeypatch) -> Path:
    binary_directory = tmp_path / "bin"
    binary_directory.mkdir()
    binary = binary_directory / DECLARED
    binary.write_text("#!/bin/sh\nexit 0\n")
    binary.chmod(binary.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", f"{binary_directory}:/usr/bin:/bin")
    return binary


@pytest.fixture
def conveyed_policies(monkeypatch) -> list:
    """Capture the sandbox policy of each dispatched script instead of spawning it."""
    policies: list = []

    async def fake_stream(script, policy, *arguments, **keywords):
        policies.append(policy)
        return 0, "", ""

    monkeypatch.setattr(runner, "_stream_script", fake_stream)
    return policies


def _database_with_grants(tmp_path: Path, grants: list[tuple[str, str]]) -> Path:
    path = tmp_path / "grants.db"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE pack_capability_grants (pack TEXT, capability TEXT)")
    connection.executemany("INSERT INTO pack_capability_grants VALUES (?, ?)", grants)
    connection.commit()
    connection.close()
    return path


def _dispatch(workspace: Path, database: Path, pack: str = GENERATED_NAME) -> None:
    node = PipelineNode(
        id="greet",
        type=NodeType.SCRIPT,
        script=f"{DECLARED} hi",
        capabilities=NodeCapabilities(executables=(DECLARED,)),
    )
    execute_script_node(node, workspace, db_path=database, pipeline_pack=pack)


class TestExactGrant:
    def test_dispatch_without_a_grant_is_refused_naming_the_executable_pack_and_command(
        self, tmp_path, workspace, stub_binary, conveyed_policies
    ):
        database = _database_with_grants(tmp_path, [])

        with pytest.raises(NodeExecutionError) as refusal:
            _dispatch(workspace, database)

        message = str(refusal.value)
        assert DECLARED in message
        assert GENERATED_NAME in message
        assert (
            f"artalized pack grant --capability {GENERATED_EXECUTABLES_CAPABILITY} "
            f"--pack {GENERATED_NAME}"
        ) in message
        assert conveyed_policies == []

    def test_an_exact_grant_conveys_the_declared_executable(
        self, tmp_path, workspace, stub_binary, conveyed_policies
    ):
        database = _database_with_grants(
            tmp_path, [(GENERATED_NAME, GENERATED_EXECUTABLES_CAPABILITY)]
        )

        _dispatch(workspace, database)

        assert len(conveyed_policies) == 1
        assert conveyed_policies[0].executables[DECLARED] == stub_binary

    @pytest.mark.parametrize(
        "granted_pack",
        ["reference", "another-generated", ""],
        ids=["the-extension", "another-pack", "unqualified"],
    )
    def test_a_grant_to_any_other_target_conveys_nothing(
        self, tmp_path, workspace, stub_binary, conveyed_policies, granted_pack
    ):
        database = _database_with_grants(
            tmp_path, [(granted_pack, GENERATED_EXECUTABLES_CAPABILITY)]
        )

        with pytest.raises(NodeExecutionError, match=DECLARED):
            _dispatch(workspace, database)

        assert conveyed_policies == []

    def test_a_node_outside_any_pack_is_refused_too(
        self, tmp_path, workspace, stub_binary, conveyed_policies
    ):
        database = _database_with_grants(tmp_path, [("", GENERATED_EXECUTABLES_CAPABILITY)])
        node = PipelineNode(
            id="greet",
            type=NodeType.SCRIPT,
            script=f"{DECLARED} hi",
            capabilities=NodeCapabilities(executables=(DECLARED,)),
        )

        with pytest.raises(NodeExecutionError, match=DECLARED):
            execute_script_node(node, workspace, db_path=database, pipeline_pack=None)

    def test_allowlisted_names_keep_their_behaviour(self, tmp_path, workspace, conveyed_policies):
        database = _database_with_grants(tmp_path, [])
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script="git --version",
            capabilities=NodeCapabilities(executables=("git",)),
        )

        execute_script_node(node, workspace, db_path=database, pipeline_pack=GENERATED_NAME)

        assert "git" in conveyed_policies[0].executables

    def test_a_state_probe_runs_under_the_grants_of_the_state_database(
        self, tmp_path, workspace, stub_binary, monkeypatch
    ):
        _seed_reference_generator_input(workspace)

        async def fake_stream(script, policy, *arguments, **keywords):
            report = {"schema_version": 1, "nodes": {"greet": {"state": "not_done"}}}
            return 0, json.dumps(report | {"contradictions": []}), ""

        monkeypatch.setattr(runner, "_stream_script", fake_stream)
        path = _generated_pipeline_path(workspace)
        document = _pipeline_document()
        document["pipeline"]["state_probe"] = {
            "script": f"{DECLARED} probe",
            "capabilities": {"executables": [DECLARED]},
        }
        path.write_text(yaml.dump(document))
        database = _database_with_grants(
            tmp_path, [(GENERATED_NAME, GENERATED_EXECUTABLES_CAPABILITY)]
        )

        plan = build_entry_plan(
            workspace_root=workspace,
            pipeline_path=path,
            exec_root=workspace,
            inputs={},
            invocation_context=None,
            probe_mode=PROBE_ALWAYS,
            db_path=database,
        )

        assert plan.consulted_probe

    def test_an_exercise_grants_the_declared_executables_only_on_the_operators_opt_in(
        self, tmp_path, workspace
    ):
        database = tmp_path / "exercise.db"
        opted_in = {EXERCISE_GENERATED_EXECUTABLES_ENV_VAR: "granted"}

        def granted(pack: str) -> bool:
            return pack_holds_exact_capability(database, pack, GENERATED_EXECUTABLES_CAPABILITY)

        _grant_operator_generated_executables(database, workspace, {})
        assert not granted(GENERATED_NAME)

        _grant_operator_generated_executables(database, workspace, opted_in)
        assert granted(GENERATED_NAME) and granted("reference")

    def test_the_lookup_matches_the_pack_exactly(self, tmp_path):
        database = _database_with_grants(
            tmp_path, [("", GENERATED_EXECUTABLES_CAPABILITY), ("alpha", "oauth_session")]
        )

        assert not pack_holds_exact_capability(database, "alpha", GENERATED_EXECUTABLES_CAPABILITY)
        assert not pack_holds_exact_capability(database, "", GENERATED_EXECUTABLES_CAPABILITY)
        assert not pack_holds_exact_capability(None, "alpha", GENERATED_EXECUTABLES_CAPABILITY)


class TestStartupImportProbe:
    @requires_sandbox
    def test_the_probe_holds_the_executables_the_run_grants(self, tmp_path, workspace, monkeypatch):
        """REQ-PIPELINE-139: a granted generated executable is visible to the startup probe."""
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        _seed_reference_generator_input(workspace)
        source = build_console_script_venv(tmp_path / "tool-venv", DECLARED)
        monkeypatch.setenv("PATH", f"{tmp_path / 'tool-venv' / 'bin'}:/usr/bin:/bin")
        script = workspace / "scripts" / "probe.py"
        script.parent.mkdir()
        script.write_text(source)
        script.chmod(0o755)
        path = _generated_pipeline_path(workspace)
        document = _pipeline_document()
        document["pipeline"]["nodes"]["greet"]["script"] = "scripts/probe.py"
        path.write_text(yaml.dump(document))
        database = _database_with_grants(
            tmp_path, [(GENERATED_NAME, GENERATED_EXECUTABLES_CAPABILITY)]
        )

        validate_pipeline_startup(workspace, path, db_path=database)


class TestReferencePackGeneratesEndToEnd:
    def test_the_reference_generator_runs_and_its_pipeline_validates(self, tmp_path, workspace):
        _seed_reference_generator_input(workspace)
        owner = generating_extensions(workspace)[GENERATED_NAME]

        key_directory = ensure_generated_pack(workspace, owner)

        generated = key_directory / "pipelines" / "hello.yaml"
        assert generated.is_file()
        config = validate_pipeline_startup(workspace, generated)
        declared = next(node for node in config.nodes if node.id == "declared_executable")
        assert declared.capabilities == NodeCapabilities(executables=(DECLARED,))

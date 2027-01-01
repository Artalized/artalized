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

"""Declaration parsing, handler dereferencing and the fail-fast install gate."""

import json
import stat
from pathlib import Path

import pytest

from artalized_pipeline.deploy import ARTALIZED_VERSION, deploy_pack
from artalized_pipeline.pack_capabilities import (
    CAPABILITIES_FILENAME,
    DEFAULT_CAPABILITY_BINDING_PROFILE,
    CapabilityDeclarationError,
    CapabilityKind,
    HandlerType,
    PackManifestError,
    WatchType,
    find_pack_capability,
    implicit_handler_reference,
    list_capability_binding_profiles,
    load_pack_capabilities,
    pack_manifest_ai_tool,
    parse_capabilities_document,
    read_capabilities_file,
    resolve_handler_binding,
    resolve_handler_contract,
    resolve_handler_script,
    resolve_handler_workflow,
    validate_pack_capabilities,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _query(**overrides) -> dict:
    entry = {
        "name": "branch-graph",
        "kind": "query",
        "handler": {"type": "script", "path": "scripts/branch-graph.py"},
    }
    entry.update(overrides)
    return entry


def _subscribe(**overrides) -> dict:
    entry = {
        "name": "branch-graph-live",
        "kind": "subscribe",
        "handler": {"type": "script", "path": "scripts/branch-graph.py"},
        "watch": {"type": "git.refs"},
    }
    entry.update(overrides)
    return entry


def _document(*entries: dict) -> dict:
    return {"capabilities": list(entries)}


def _make_pack(
    root: Path, name: str, document: dict | None, *, scripts=("branch-graph.py",)
) -> Path:
    """Write a pack source tree with a manifest, scripts and an optional declaration."""
    pack_dir = root / "packs" / name
    pack_dir.mkdir(parents=True, exist_ok=True)
    (pack_dir / "manifest.json").write_text(
        json.dumps({"name": name, "supported_artalized_version": ARTALIZED_VERSION})
    )
    if scripts:
        scripts_dir = pack_dir / "scripts"
        scripts_dir.mkdir(exist_ok=True)
        for script in scripts:
            path = scripts_dir / script
            path.write_text("#!/usr/bin/env python3\nprint('{}')\n")
            path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    if document is not None:
        (pack_dir / CAPABILITIES_FILENAME).write_text(json.dumps(document))
    return pack_dir


def _write_contract(pack_dir: Path, name: str) -> None:
    contracts_dir = pack_dir / "contracts"
    contracts_dir.mkdir(exist_ok=True)
    (contracts_dir / f"{name}.json").write_text(json.dumps({"name": name}))


def _write_manifest_ai_tool(pack_dir: Path, ai_tool: str) -> None:
    """Add the pack-level `ai_tool` an implicitly resolved capability reads."""
    manifest_path = pack_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["ai_tool"] = ai_tool
    manifest_path.write_text(json.dumps(manifest))


def _write_binding(pack_dir: Path, capability: str, contract: str) -> None:
    bindings_dir = pack_dir / "bindings"
    bindings_dir.mkdir(exist_ok=True)
    filename = f"{capability}.{DEFAULT_CAPABILITY_BINDING_PROFILE}.binding.yaml"
    (bindings_dir / filename).write_text(
        "binding:\n"
        f"  pipeline: {capability}\n"
        f"  profile: {DEFAULT_CAPABILITY_BINDING_PROFILE}\n"
        "  ai_tool: claude\n"
        "  resolve:\n"
        f"    {contract}: atlas:{contract}\n"
    )


def _write_binding_profile(pack_dir: Path, capability: str, profile: str) -> None:
    """Ship a binding for *capability* under *profile*, mapping no contract."""
    bindings_dir = pack_dir / "bindings"
    bindings_dir.mkdir(exist_ok=True)
    (bindings_dir / f"{capability}.{profile}.binding.yaml").write_text(
        f"binding:\n  pipeline: {capability}\n  profile: {profile}\n  ai_tool: claude\n"
    )


def _errors_of(exc_info) -> str:
    return "\n".join(exc_info.value.errors)


# ---------------------------------------------------------------------------
# Parsing the happy path
# ---------------------------------------------------------------------------


class TestParsingAcceptsWellFormedDeclarations:
    def test_a_query_capability_parses_with_its_script_handler(self) -> None:
        [capability] = parse_capabilities_document(_document(_query()), "atlas")
        assert capability.name == "branch-graph"
        assert capability.kind is CapabilityKind.QUERY
        assert capability.handler.type is HandlerType.SCRIPT
        assert capability.handler.path == "scripts/branch-graph.py"
        assert capability.handler.contract is None
        assert capability.watch is None

    def test_a_subscribe_capability_parses_with_its_watch_condition(self) -> None:
        [capability] = parse_capabilities_document(_document(_subscribe()), "atlas")
        assert capability.kind is CapabilityKind.SUBSCRIBE
        assert capability.watch is not None
        assert capability.watch.type is WatchType.GIT_REFS
        assert capability.watch.path is None

    def test_an_fs_change_watch_carries_its_glob(self) -> None:
        [capability] = parse_capabilities_document(
            _document(_subscribe(watch={"type": "fs.change", "path": "docs/**/*.md"})), "atlas"
        )
        assert capability.watch.type is WatchType.FS_CHANGE
        assert capability.watch.path == "docs/**/*.md"

    def test_an_agent_handler_parses_with_its_contract(self) -> None:
        [capability] = parse_capabilities_document(
            _document(_query(handler={"type": "agent", "contract": "summarise"})), "atlas"
        )
        assert capability.handler.type is HandlerType.AGENT
        assert capability.handler.contract == "summarise"
        assert capability.handler.path is None

    def test_a_description_is_carried_through(self) -> None:
        [capability] = parse_capabilities_document(
            _document(_query(description="The branch graph.")), "atlas"
        )
        assert capability.description == "The branch graph."

    def test_declaration_order_is_preserved(self) -> None:
        capabilities = parse_capabilities_document(_document(_subscribe(), _query()), "atlas")
        assert [c.name for c in capabilities] == ["branch-graph-live", "branch-graph"]

    def test_an_empty_capabilities_array_is_valid(self) -> None:
        assert parse_capabilities_document(_document(), "atlas") == []

    def test_the_wire_projection_names_kind_handler_and_watch(self) -> None:
        [capability] = parse_capabilities_document(
            _document(_subscribe(description="Live graph.")), "atlas"
        )
        assert capability.to_dict() == {
            "name": "branch-graph-live",
            "kind": "subscribe",
            "handler_type": "script",
            "description": "Live graph.",
            "watch_type": "git.refs",
        }

    def test_the_wire_projection_omits_absent_optional_fields(self) -> None:
        [capability] = parse_capabilities_document(_document(_query()), "atlas")
        assert capability.to_dict() == {
            "name": "branch-graph",
            "kind": "query",
            "handler_type": "script",
        }


# ---------------------------------------------------------------------------
# Parsing rejections
# ---------------------------------------------------------------------------


class TestParsingRejectsMalformedDeclarations:
    def test_a_non_object_document_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document([], "atlas")
        assert "must contain a JSON object" in _errors_of(exc_info)

    def test_a_missing_capabilities_array_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document({}, "atlas")
        assert "'capabilities' is required" in _errors_of(exc_info)

    def test_a_non_array_capabilities_value_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document({"capabilities": {}}, "atlas")
        assert "must be an array" in _errors_of(exc_info)

    def test_an_unknown_top_level_key_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document({"capabilities": [], "capabilties": []}, "atlas")
        assert "unknown top-level key(s): capabilties" in _errors_of(exc_info)

    def test_a_non_object_entry_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document("branch-graph"), "atlas")
        assert "capability[0] must be an object" in _errors_of(exc_info)

    def test_a_misspelled_entry_key_is_rejected_rather_than_ignored(self) -> None:
        entry = _query()
        entry["hanlder"] = entry.pop("handler")
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(entry), "atlas")
        assert "unknown key(s): hanlder" in _errors_of(exc_info)

    def test_a_missing_name_is_rejected(self) -> None:
        entry = _query()
        del entry["name"]
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(entry), "atlas")
        assert "'name' is required" in _errors_of(exc_info)

    @pytest.mark.parametrize("name", ["../escape", "with/slash", "-leading-dash", "with space", ""])
    def test_an_unsafe_name_is_rejected(self, name: str) -> None:
        with pytest.raises(CapabilityDeclarationError):
            parse_capabilities_document(_document(_query(name=name)), "atlas")

    def test_a_duplicate_name_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(), _query()), "atlas")
        assert "declared more than once" in _errors_of(exc_info)

    def test_an_unrecognised_kind_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(kind="mutate")), "atlas")
        assert "'mutate' is not recognised" in _errors_of(exc_info)

    def test_a_missing_handler_is_rejected(self) -> None:
        entry = _query()
        del entry["handler"]
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(entry), "atlas")
        assert "'handler' is required" in _errors_of(exc_info)

    def test_an_unrecognised_handler_type_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_query(handler={"type": "binary", "path": "x"})), "atlas"
            )
        assert "'binary' is not recognised" in _errors_of(exc_info)

    def test_a_script_handler_without_a_path_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(handler={"type": "script"})), "atlas")
        assert "requires a non-empty 'path'" in _errors_of(exc_info)

    @pytest.mark.parametrize("path", ["../outside.py", "/etc/passwd", "a/../../b.py"])
    def test_a_script_handler_path_that_escapes_the_pack_is_rejected(self, path: str) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_query(handler={"type": "script", "path": path})), "atlas"
            )
        assert "must be relative to the pack root" in _errors_of(exc_info)

    def test_a_script_handler_declaring_a_contract_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_query(handler={"type": "script", "path": "s.py", "contract": "c"})),
                "atlas",
            )
        assert "must not declare 'contract'" in _errors_of(exc_info)

    def test_an_agent_handler_without_a_contract_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(handler={"type": "agent"})), "atlas")
        assert "requires a non-empty 'contract'" in _errors_of(exc_info)

    def test_an_agent_handler_declaring_a_path_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_query(handler={"type": "agent", "contract": "c", "path": "s.py"})),
                "atlas",
            )
        assert "must not declare 'path'" in _errors_of(exc_info)

    def test_an_unknown_handler_key_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_query(handler={"type": "script", "path": "s.py", "args": []})),
                "atlas",
            )
        assert "handler has unknown key(s): args" in _errors_of(exc_info)

    def test_a_subscribe_capability_without_a_watch_is_rejected(self) -> None:
        entry = _subscribe()
        del entry["watch"]
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(entry), "atlas")
        assert "requires a 'watch' condition" in _errors_of(exc_info)

    def test_a_query_capability_declaring_a_watch_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(watch={"type": "git.refs"})), "atlas")
        assert "must not declare 'watch'" in _errors_of(exc_info)

    def test_an_unrecognised_watch_type_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_subscribe(watch={"type": "git.commit"})), "atlas"
            )
        assert "'git.commit' is not recognised" in _errors_of(exc_info)

    def test_an_fs_change_watch_without_a_path_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_subscribe(watch={"type": "fs.change"})), "atlas")
        assert "requires a non-empty 'path' glob" in _errors_of(exc_info)

    def test_an_fs_change_watch_path_that_escapes_the_workspace_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_subscribe(watch={"type": "fs.change", "path": "../**"})), "atlas"
            )
        assert "must be relative to the workspace root" in _errors_of(exc_info)

    def test_a_git_refs_watch_declaring_a_path_is_rejected(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(_subscribe(watch={"type": "git.refs", "path": ".git/**"})), "atlas"
            )
        assert "must not declare 'path'" in _errors_of(exc_info)

    def test_every_problem_is_reported_in_one_pass(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(
                _document(
                    _query(name="first", kind="mutate"),
                    _query(name="second", handler={"type": "script"}),
                    _subscribe(name="third", watch={"type": "fs.change"}),
                ),
                "atlas",
            )
        assert len(exc_info.value.errors) == 3
        assert exc_info.value.pack_name == "atlas"

    def test_the_rendered_message_names_the_pack_and_lists_every_error(self) -> None:
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            parse_capabilities_document(_document(_query(kind="mutate")), "atlas")
        message = str(exc_info.value)
        assert "Pack 'atlas' has invalid capability declarations:" in message
        assert "  - " in message


# ---------------------------------------------------------------------------
# Reading a declaration file
# ---------------------------------------------------------------------------


class TestReadingTheDeclarationFile:
    def test_a_pack_that_ships_no_file_declares_no_capabilities(self, tmp_path: Path) -> None:
        assert read_capabilities_file(tmp_path, "atlas") == []

    def test_a_shipped_file_is_parsed(self, tmp_path: Path) -> None:
        (tmp_path / CAPABILITIES_FILENAME).write_text(json.dumps(_document(_query())))
        [capability] = read_capabilities_file(tmp_path, "atlas")
        assert capability.name == "branch-graph"

    def test_invalid_json_is_an_error_not_a_silent_skip(self, tmp_path: Path) -> None:
        (tmp_path / CAPABILITIES_FILENAME).write_text("{not json")
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            read_capabilities_file(tmp_path, "atlas")
        assert "is not valid JSON" in _errors_of(exc_info)


# ---------------------------------------------------------------------------
# Handler dereferencing
# ---------------------------------------------------------------------------


class TestHandlerDereferencing:
    def test_a_shipped_script_resolves_to_its_file(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", _document(_query()))
        [capability] = read_capabilities_file(pack_dir, "atlas")
        resolved = resolve_handler_script(pack_dir, capability)
        assert resolved == pack_dir / "scripts" / "branch-graph.py"

    def test_a_missing_script_resolves_to_none(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", _document(_query()), scripts=())
        [capability] = read_capabilities_file(pack_dir, "atlas")
        assert resolve_handler_script(pack_dir, capability) is None

    def test_an_agent_handler_has_no_script(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path, "atlas", _document(_query(handler={"type": "agent", "contract": "c"}))
        )
        [capability] = read_capabilities_file(pack_dir, "atlas")
        assert resolve_handler_script(pack_dir, capability) is None

    def test_a_contract_resolves_in_the_pack_source_layout(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        (pack_dir / "contracts").mkdir()
        (pack_dir / "contracts" / "summarise.json").write_text("{}")
        [capability] = read_capabilities_file(pack_dir, "atlas")
        assert resolve_handler_contract(pack_dir, capability) is not None

    def test_a_contract_resolves_in_the_deployed_layout(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        node_dir = pack_dir / "nodes" / "summarise"
        node_dir.mkdir(parents=True)
        (node_dir / "contract.json").write_text("{}")
        [capability] = read_capabilities_file(pack_dir, "atlas")
        assert resolve_handler_contract(pack_dir, capability) is not None

    def test_lookup_by_name_finds_a_declared_capability(self, tmp_path: Path) -> None:
        capabilities = parse_capabilities_document(_document(_query(), _subscribe()), "atlas")
        assert (
            find_pack_capability(capabilities, "branch-graph-live").kind is CapabilityKind.SUBSCRIBE
        )
        assert find_pack_capability(capabilities, "absent") is None


# ---------------------------------------------------------------------------
# The fail-fast install gate
# ---------------------------------------------------------------------------


class TestFailFastValidation:
    def test_a_pack_whose_handlers_all_resolve_is_accepted(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", _document(_query(), _subscribe()))
        assert [c.name for c in validate_pack_capabilities(pack_dir, "atlas")] == [
            "branch-graph",
            "branch-graph-live",
        ]

    def test_a_dangling_script_handler_is_rejected(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", _document(_query()), scripts=())
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")
        assert "does not exist in pack 'atlas'" in _errors_of(exc_info)

    def test_a_non_executable_script_handler_is_rejected(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", _document(_query()))
        script = pack_dir / "scripts" / "branch-graph.py"
        script.chmod(0o644)
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")
        assert "is not executable" in _errors_of(exc_info)

    def test_a_dangling_agent_handler_is_rejected(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path, "atlas", _document(_query(handler={"type": "agent", "contract": "absent"}))
        )
        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")
        assert "is not shipped by pack 'atlas'" in _errors_of(exc_info)

    def test_an_agent_handler_with_no_binding_and_no_manifest_tool_is_rejected(
        self, tmp_path: Path
    ) -> None:
        """Neither route to a workflow is available, so the gate still refuses."""
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        message = _errors_of(exc_info)
        assert "resolves contract 'summarise' implicitly to 'atlas:summarise'" in message
        assert "declares no non-empty 'ai_tool'" in message

    def test_an_agent_handler_with_no_binding_resolves_through_the_manifest(
        self, tmp_path: Path
    ) -> None:
        """A zero-binding pack gains an agent capability without identity boilerplate."""
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_manifest_ai_tool(pack_dir, "claude")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert resolve_handler_binding(pack_dir, capability) is None
        assert implicit_handler_reference("atlas", capability) == "atlas:summarise"
        assert pack_manifest_ai_tool(pack_dir) == "claude"

    def test_a_corrupt_manifest_is_reported_as_corrupt_not_as_a_missing_key(
        self, tmp_path: Path
    ) -> None:
        """A truncated manifest must not be diagnosed as a missing declaration.

        Telling an operator to declare an `ai_tool` they can see is already
        there sends them looking in the wrong file entirely.
        """
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        (pack_dir / "manifest.json").write_text('{"name": "atlas", "ai_to')

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        message = _errors_of(exc_info)
        assert "is not valid JSON" in message
        assert "declares no non-empty 'ai_tool'" not in message

    def test_a_manifest_that_is_not_an_object_is_reported_as_such(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        (pack_dir / "manifest.json").write_text('["atlas"]')

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        message = _errors_of(exc_info)
        assert "must contain a JSON object, got list" in message
        assert "declares no non-empty 'ai_tool'" not in message

    def test_the_manifest_reader_raises_rather_than_returning_none_when_corrupt(
        self, tmp_path: Path
    ) -> None:
        """`None` stays reserved for 'absent, or the key is missing'."""
        pack_dir = _make_pack(tmp_path, "atlas", None)
        (pack_dir / "manifest.json").write_text("{not json")

        with pytest.raises(PackManifestError):
            pack_manifest_ai_tool(pack_dir)

    def test_an_absent_manifest_reads_as_no_declaration(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", None)
        (pack_dir / "manifest.json").unlink()

        assert pack_manifest_ai_tool(pack_dir) is None

    def test_a_dangling_contract_is_still_refused_with_a_manifest_tool(
        self, tmp_path: Path
    ) -> None:
        """Implicit resolution never invents a contract the pack does not ship."""
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "absent"})),
        )
        _write_manifest_ai_tool(pack_dir, "claude")

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        assert "is not shipped by pack 'atlas'" in _errors_of(exc_info)

    def test_an_agent_handler_with_contract_and_binding_is_accepted(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "summarise")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert capability.handler.type is HandlerType.AGENT
        assert resolve_handler_binding(pack_dir, capability) is not None

    def test_a_binding_omitting_the_handler_contract_is_accepted(self, tmp_path: Path) -> None:
        """A binding may carry only `ai_tool`, exactly as a pipeline binding may.

        The identity `resolve` entry this requirement removes for pipelines must
        not survive for capabilities, so the gate accepts the binding and the
        contract falls through to the implicit reference.
        """
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "an-unrelated-contract")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert (
            resolve_handler_workflow("atlas", capability, {"an-unrelated-contract": "atlas:other"})
            == "atlas:summarise"
        )

    def test_an_explicit_resolve_entry_wins_over_the_implicit_reference(
        self, tmp_path: Path
    ) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "summarise")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert (
            resolve_handler_workflow("atlas", capability, {"summarise": "other-pack:condense"})
            == "other-pack:condense"
        )

    def test_a_pack_shipping_only_a_non_default_profile_is_refused_at_install(
        self, tmp_path: Path
    ) -> None:
        """The gate sees every profile the pack ships, not just the default one.

        Probing only `<capability>.default.binding.yaml` classified this pack as
        implicitly resolving and accepted it, leaving every invocation to fail
        on the profile it does not ship. The gate now refuses it here.
        """
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding_profile(pack_dir, "branch-graph", "mock")
        _write_manifest_ai_tool(pack_dir, "claude")

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        message = _errors_of(exc_info)
        assert "does not ship binding profile 'default'" in message
        assert "['mock']" in message

    def test_the_refusal_never_asks_for_a_binding_the_pack_already_ships(
        self, tmp_path: Path
    ) -> None:
        """The mirror-image of the divergence: wrong advice, not just a wrong gate."""
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding_profile(pack_dir, "branch-graph", "mock")

        with pytest.raises(CapabilityDeclarationError) as exc_info:
            validate_pack_capabilities(pack_dir, "atlas")

        message = _errors_of(exc_info)
        assert "ships no bindings/" not in message
        assert "declares no non-empty 'ai_tool'" not in message

    def test_every_shipped_profile_is_enumerated(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "summarise")
        _write_binding_profile(pack_dir, "branch-graph", "mock")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert list_capability_binding_profiles(pack_dir, capability) == [
            "default",
            "mock",
        ]

    def test_a_workspace_binding_overrides_the_one_the_pack_ships(self, tmp_path: Path) -> None:
        """REQ-PLATFORM-031 AC-003 reaches capability bindings, not just pipeline ones.

        The workspace-global directory is passed in rather than derived from the
        pack root: for a platform-resolved pack the derivation walked into the
        platform tree and the operator's override was never consulted.
        """
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "summarise")
        workspace = tmp_path / "ws"
        override = workspace / ".artalized" / "bindings"
        override.mkdir(parents=True)
        override_file = override / "branch-graph.default.binding.yaml"
        override_file.write_text("binding:\n  ai_tool: codex\n")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert (
            resolve_handler_binding(pack_dir, capability, workspace_root=workspace) == override_file
        )
        # Without a workspace the pack's own file still answers.
        assert resolve_handler_binding(pack_dir, capability) == (
            pack_dir / "bindings" / "branch-graph.default.binding.yaml"
        )

    def test_a_workspace_only_profile_is_enumerated(self, tmp_path: Path) -> None:
        """A profile the workspace adds must be offered, not silently missing."""
        pack_dir = _make_pack(
            tmp_path,
            "atlas",
            _document(_query(handler={"type": "agent", "contract": "summarise"})),
        )
        _write_contract(pack_dir, "summarise")
        _write_binding(pack_dir, "branch-graph", "summarise")
        workspace = tmp_path / "ws"
        override = workspace / ".artalized" / "bindings"
        override.mkdir(parents=True)
        (override / "branch-graph.staging.binding.yaml").write_text("binding:\n  ai_tool: codex\n")

        [capability] = validate_pack_capabilities(pack_dir, "atlas")

        assert list_capability_binding_profiles(pack_dir, capability, workspace_root=workspace) == [
            "default",
            "staging",
        ]

    def test_a_pack_declaring_nothing_validates_trivially(self, tmp_path: Path) -> None:
        pack_dir = _make_pack(tmp_path, "atlas", None)
        assert validate_pack_capabilities(pack_dir, "atlas") == []


# ---------------------------------------------------------------------------
# The gate as it runs during deployment
# ---------------------------------------------------------------------------


class TestDeploymentGate:
    def test_a_valid_declaration_is_deployed_into_the_pack_namespace(self, tmp_path: Path) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack(artalized_root, "atlas", _document(_query(), _subscribe()))

        deploy_pack(artalized_root, "atlas", workspace)

        deployed = workspace / ".artalized" / "packs-fetched" / "atlas" / CAPABILITIES_FILENAME
        assert deployed.is_file()
        assert [c.name for c in load_pack_capabilities(workspace, "atlas")] == [
            "branch-graph",
            "branch-graph-live",
        ]

    def test_a_malformed_declaration_refuses_the_install(self, tmp_path: Path) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack(artalized_root, "atlas", _document(_query(kind="mutate")))

        with pytest.raises(CapabilityDeclarationError):
            deploy_pack(artalized_root, "atlas", workspace)

    def test_a_dangling_handler_refuses_the_install(self, tmp_path: Path) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack(artalized_root, "atlas", _document(_query()), scripts=())

        with pytest.raises(CapabilityDeclarationError):
            deploy_pack(artalized_root, "atlas", workspace)

    def test_a_refused_install_writes_nothing_into_the_workspace(self, tmp_path: Path) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack(artalized_root, "atlas", _document(_query()), scripts=())

        with pytest.raises(CapabilityDeclarationError):
            deploy_pack(artalized_root, "atlas", workspace)

        assert not (workspace / ".artalized" / "packs-fetched" / "atlas").exists()

    def test_a_refused_reinstall_leaves_the_previous_deployment_intact(
        self, tmp_path: Path
    ) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = _make_pack(artalized_root, "atlas", _document(_query()))
        deploy_pack(artalized_root, "atlas", workspace)

        # The pack's next release drops the script its declaration still names.
        (pack_dir / "scripts" / "branch-graph.py").unlink()
        with pytest.raises(CapabilityDeclarationError):
            deploy_pack(artalized_root, "atlas", workspace)

        assert [c.name for c in load_pack_capabilities(workspace, "atlas")] == ["branch-graph"]
        assert (
            workspace / ".artalized" / "packs-fetched" / "atlas" / "scripts" / "branch-graph.py"
        ).is_file()

    def test_a_pack_without_a_declaration_deploys_no_capabilities_file(
        self, tmp_path: Path
    ) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        _make_pack(artalized_root, "atlas", None)

        deploy_pack(artalized_root, "atlas", workspace)

        pack_root = workspace / ".artalized" / "packs-fetched" / "atlas"
        assert not (pack_root / CAPABILITIES_FILENAME).exists()
        assert load_pack_capabilities(workspace, "atlas") == []

    def test_every_shipped_pack_passes_the_gate(self) -> None:
        """No pack in this repository may ship a declaration that cannot be served.

        The gate runs on every `install-packs`, so a shipped pack that failed it
        would break workspace setup rather than merely failing its own
        capability. Checking the real source tree keeps that impossible to
        introduce unnoticed.
        """
        repo_root = Path(__file__).resolve().parents[2]
        packs = repo_root / "packs"
        checked = 0
        for pack_dir in sorted(packs.iterdir()):
            if not pack_dir.is_dir() or pack_dir.name.startswith("_"):
                continue
            validate_pack_capabilities(pack_dir, pack_dir.name)
            checked += 1
        assert checked > 0

    def test_the_reference_pack_declares_a_query_and_a_subscribe_capability(self) -> None:
        repo_root = Path(__file__).resolve().parents[2]

        capabilities = validate_pack_capabilities(repo_root / "packs" / "reference", "reference")

        kinds = {capability.name: capability.kind for capability in capabilities}
        assert kinds["branch-graph"] is CapabilityKind.QUERY
        assert kinds["branch-graph-live"] is CapabilityKind.SUBSCRIBE

    def test_a_declaration_removed_from_the_source_is_purged_on_reinstall(
        self, tmp_path: Path
    ) -> None:
        artalized_root = tmp_path / "artalized"
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)
        pack_dir = _make_pack(artalized_root, "atlas", _document(_query()))
        deploy_pack(artalized_root, "atlas", workspace)

        (pack_dir / CAPABILITIES_FILENAME).unlink()
        deploy_pack(artalized_root, "atlas", workspace)

        assert load_pack_capabilities(workspace, "atlas") == []

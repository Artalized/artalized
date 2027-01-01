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

"""A pack declares workspace configuration sources and each run resolves from them (REQ-PIPELINE-141).

The fixture pack ``demo`` maps the setting ``mode`` to the dotted key ``tool.mode`` of two
workspace files (the later winning) and lists ``fast`` and ``slow`` as its allowed values.
"""

import json
import shlex
from pathlib import Path
from unittest.mock import patch

import jsonschema
import pytest
import yaml

import artalized_pipeline
from artalized_pipeline.companion_find import find_companion_directory
from artalized_pipeline.config_sources import (
    ConfigSourcesError,
    RunConfigContext,
    parse_config_sources,
    read_source_snapshot,
    registration_problems,
    resolve_settings,
)
from artalized_pipeline.engine import (
    PipelineStartupError,
    _startup_gate_skipped_node_ids,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import (
    ConfigSettingDeclaration,
    ConfigValueType,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.repository_types import ReachScope
from artalized_pipeline.run_continuation_plan import (
    build_continuation_plan,
    continuation_setting_differences,
)
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.when_expr import parse_when_expression

SCHEMA_PATH = (
    Path(artalized_pipeline.__file__).resolve().parent
    / "templates"
    / "artalized"
    / "schemas"
    / "manifest.schema.json"
)
SOURCES = {
    "files": [".tool/a.json", ".tool/b.json"],
    "settings": {"mode": {"key": "tool.mode", "values": ["fast", "slow"]}},
}


#: The layering a tool states for its settings: a project file, a worktree overlay, and a personal
#: file read only when the project does not share its compiled output. The footprint is read from the
#: project file alone, and an absent footprint reads as `local`.
LAYERED_SOURCES = {
    "files": [
        {"file": ".tool/config.json", "scope": "project"},
        {"file": ".tool/overlay.json", "scope": "project"},
        {
            "file": ".tool/user.json",
            "scope": "user",
            "conditions": [
                {
                    "key": "footprint",
                    "op": "!=",
                    "literal": "shared",
                    "operand_files": [".tool/config.json"],
                    "absent_value": "local",
                }
            ],
        },
    ],
    "settings": {"mode": {"key": "tool.mode", "values": ["fast", "slow"]}},
}


FAST = '{"tool": {"mode": "fast"}}'
SLOW = '{"tool": {"mode": "slow"}}'
SHARED_FAST = '{"footprint": "shared", "tool": {"mode": "fast"}}'


def _conditional(path: str, operand_files: list | None, **overrides) -> dict:
    """A file entry with one condition on `footprint`, the condition's fields replaced by *overrides*."""
    condition = {"key": "footprint", "op": "!=", "literal": "shared"}
    if operand_files is not None:
        condition["operand_files"] = operand_files
    condition.update(overrides)
    condition = {key: value for key, value in condition.items() if value is not None}
    return {"file": path, "conditions": [condition]}


def _write_json(path: Path, document: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document))


def _make_pack(
    workspace: Path,
    *,
    sources: dict | None = None,
    when: str | None = None,
    extra_pipelines: dict[str, dict] | None = None,
    defaults: dict | None = None,
) -> Path:
    """Write the ``demo`` pack with pipeline ``p`` and return the path of ``p.yaml``."""
    pack = workspace / ".artalized" / "packs" / "demo"
    (pack / "pipelines").mkdir(parents=True)
    _write_json(pack / "manifest.json", {"name": "demo", "config_sources": sources or SOURCES})
    _write_json(pack / "pipelines" / "p.config.json", defaults or {"mode": "fast"})
    node: dict = {"type": "script", "script": "echo ok", "input": {"mode": "${config.mode}"}}
    if when is not None:
        node["when"] = when
    nodes = {"step": node}
    for name, body in (extra_pipelines or {}).items():
        nodes[f"call_{name}"] = {"type": "pipeline", "pipeline": name}
        (pack / "pipelines" / f"{name}.yaml").write_text(yaml.dump({"pipeline": body}))
    (pack / "pipelines" / "p.yaml").write_text(yaml.dump({"pipeline": {"id": "p", "nodes": nodes}}))
    return pack / "pipelines" / "p.yaml"


def _resolve(workspace: Path, pipeline: Path, **context) -> dict[str, tuple[str, str]]:
    config = validate_pipeline_startup(workspace, pipeline, run_config=RunConfigContext(**context))
    return {key: (value.value, value.origin) for key, value in config.resolved_config.items()}


class TestDeclaration:
    @pytest.mark.parametrize(
        ("sources", "named"),
        [
            ({"files": ["/etc/tool.json"], "settings": {}}, "/etc/tool.json"),
            ({"files": ["../tool.json"], "settings": {}}, "../tool.json"),
            ({"files": ["a.json"], "settings": {"mode": {"key": "not a key"}}}, "mode"),
            ({"files": ["a.json"], "settings": {"mode": {"key": "a.b", "values": []}}}, "mode"),
            ({"files": ["a.json"], "settings": {"mode": {"key": "a.b", "x": 1}}}, "mode"),
        ],
    )
    def test_a_malformed_entry_is_refused_naming_the_setting_or_path(self, sources, named):
        with pytest.raises(ConfigSourcesError, match=named.replace(".", r"\.")):
            parse_config_sources({"config_sources": sources}, "demo")

    def test_a_valid_declaration_satisfies_the_manifest_schema_and_the_parser(self):
        manifest = {"name": "demo", "config_sources": SOURCES}

        jsonschema.validate(manifest, json.loads(SCHEMA_PATH.read_text()))

        parsed = parse_config_sources(manifest, "demo")
        assert parsed.paths == (".tool/a.json", ".tool/b.json")
        assert parsed.setting("mode").values == ("fast", "slow")


class TestConditionalFiles:
    def test_the_layering_of_a_tool_satisfies_the_schema_and_the_parser(self):
        manifest = {"name": "demo", "config_sources": LAYERED_SOURCES}

        jsonschema.validate(manifest, json.loads(SCHEMA_PATH.read_text()))

        parsed = parse_config_sources(manifest, "demo")
        assert parsed.paths == (".tool/config.json", ".tool/overlay.json", ".tool/user.json")
        assert parsed.files[2].conditions[0].operand_files == (".tool/config.json",)

    @pytest.mark.parametrize(
        ("entry", "named"),
        [
            (_conditional("b.json", ["missing.json"]), "missing.json"),
            (_conditional("b.json", ["b.json"]), "b.json"),
            (_conditional("b.json", None, op="<"), "'<'"),
            (_conditional("b.json", None, literal=None), "literal"),
            (_conditional("b.json", None, op="truthy"), "literal"),
            (_conditional("b.json", None, extra=1), "extra"),
            ("a.json", "declared twice"),
        ],
    )
    def test_a_malformed_condition_or_an_unknown_referenced_file_is_refused_by_name(
        self, entry, named
    ):
        sources = {"files": ["a.json", entry], "settings": {}}
        with pytest.raises(ConfigSourcesError, match=named):
            parse_config_sources({"config_sources": sources}, "demo")

    @pytest.mark.parametrize(
        ("files", "expected", "statuses"),
        [
            # The project file shares its output: the personal file is left out, even a broken one.
            ({"config": SHARED_FAST, "user": SLOW}, ("fast", "workspace"), "I-X"),
            ({"config": SHARED_FAST, "user": "{broken"}, ("fast", "workspace"), "I-X"),
            ({"config": SHARED_FAST}, ("fast", "workspace"), "I-X"),
            ({"config": '{"footprint": "local"}', "user": SLOW}, ("slow", "workspace"), "I-I"),
            # An absent footprint reads as the default `local`.
            ({"config": FAST, "user": SLOW}, ("slow", "workspace"), "I-I"),
            ({"user": SLOW}, ("slow", "workspace"), "--I"),
            # The overlay's footprint never reaches the decision.
            (
                {"config": FAST, "overlay": '{"footprint": "shared"}', "user": SLOW},
                ("slow", "workspace"),
                "III",
            ),
            ({"config": '{"footprint": "shared"}'}, ("fast", "default"), "I-X"),
        ],
    )
    def test_a_file_is_read_only_when_its_conditions_hold_against_the_files_it_names(
        self, tmp_path, files, expected, statuses
    ):
        for name, text in files.items():
            (tmp_path / ".tool").mkdir(exist_ok=True)
            (tmp_path / ".tool" / f"{name}.json").write_text(text)
        pipeline = _make_pack(tmp_path, sources=LAYERED_SOURCES)

        assert _resolve(tmp_path, pipeline) == {"mode": expected}
        report = read_source_snapshot(
            ReachScope.for_workspace(tmp_path),
            parse_config_sources({"config_sources": LAYERED_SOURCES}, "demo"),
        ).files
        letters = {"included": "I", "excluded": "X", "absent": "-"}
        assert "".join(letters[entry["status"]] for entry in report) == statuses
        assert [entry["scope"] for entry in report] == ["project", "project", "user"]

    def test_the_record_says_why_the_conditional_file_was_left_out(self, tmp_path):
        _write_json(tmp_path / ".tool" / "config.json", {"footprint": "shared"})
        _write_json(tmp_path / ".tool" / "user.json", {"tool": {"mode": "slow"}})

        report = read_source_snapshot(
            ReachScope.for_workspace(tmp_path),
            parse_config_sources({"config_sources": LAYERED_SOURCES}, "demo"),
        ).files

        assert report[2]["reason"] == (
            "condition footprint != 'shared' did not hold: footprint is 'shared' "
            "(from .tool/config.json)"
        )


def _located_sources(find: str) -> dict:
    """The layering of a tool that keeps its personal file outside the repository under footprint `none`."""
    return {
        "files": [
            {"file": ".tool/config.json", "scope": "project"},
            {
                "file": ".tool/user.json",
                "scope": "user",
                "external": True,
                "conditions": [
                    {
                        "key": "footprint",
                        "op": "!=",
                        "literal": "shared",
                        "operand_files": [".tool/config.json"],
                        "absent_value": "local",
                    }
                ],
                "locations": [
                    {
                        "footprint": "none",
                        "path": "~/.tool/<repo-key>/user.json",
                        "kind": "companion",
                        "order": 2,
                        "find": find,
                    },
                    {
                        "footprint": "local",
                        "path": ".tool/user.json",
                        "kind": "in-tree",
                        "order": 1,
                    },
                    {"footprint": "none", "path": ".tool/user.json", "kind": "in-tree", "order": 1},
                ],
            },
        ],
        "location_selector": {
            "key": "footprint",
            "operand_files": [".tool/config.json"],
            "absent_value": "local",
        },
        "settings": {"mode": {"key": "tool.mode", "values": ["fast", "slow"]}},
    }


def _print_directory(directory: Path) -> str:
    return f"printf '%s\\n' {shlex.quote(str(directory))}"


class TestLocations:
    @pytest.mark.parametrize(
        ("config", "in_tree", "companion", "expected", "find_runs"),
        [
            # No footprint reads the selector's absent value `local`: the companion is never consulted.
            (None, SLOW, None, ("slow", "I", "in-tree"), 0),
            (None, None, SLOW, ("fast", "-", None), 0),
            ('{"footprint": "local"}', None, SLOW, ("fast", "-", None), 0),
            # Under `none` the in-tree file (order 1) beats the companion one (order 2), declared first.
            ('{"footprint": "none"}', SLOW, FAST, ("slow", "I", "in-tree"), 0),
            ('{"footprint": "none"}', None, SLOW, ("slow", "I", "companion"), 1),
            ('{"footprint": "none"}', None, None, ("fast", "-", None), 1),
            # `shared` declares no location for the file, and its condition leaves it out.
            ('{"footprint": "shared"}', SLOW, SLOW, ("fast", "X", None), 0),
        ],
    )
    def test_the_selector_picks_the_location_set_and_the_first_existing_location_wins(
        self, tmp_path, config, in_tree, companion, expected, find_runs
    ):
        sources = parse_config_sources(
            {"config_sources": _located_sources("tool companion-path")}, "demo"
        )
        companion_directory = tmp_path / "outside"
        for text, path in ((config, "config.json"), (in_tree, "user.json")):
            if text is not None:
                (tmp_path / ".tool").mkdir(exist_ok=True)
                (tmp_path / ".tool" / path).write_text(text)
        if companion is not None:
            companion_directory.mkdir()
            (companion_directory / "user.json").write_text(companion)
        commands: list[str] = []

        def finder(command: str, workspace: Path) -> Path:
            commands.append(command)
            return companion_directory

        snapshot = read_source_snapshot(ReachScope.for_workspace(tmp_path), sources, finder)

        value, letter, kind = expected
        assert snapshot.values.get("mode", "fast") == value
        report = snapshot.files[1]
        assert {"included": "I", "excluded": "X", "absent": "-"}[report["status"]] == letter
        assert report.get("kind") == kind
        if kind == "companion":
            assert report["path"] == str(companion_directory / "user.json")
        elif kind == "in-tree":
            assert report["path"] == ".tool/user.json"
        assert len(commands) == find_runs

    def test_a_declaration_with_locations_satisfies_the_manifest_schema_and_the_parser(self):
        manifest = {"name": "demo", "config_sources": _located_sources("tool companion-path")}

        jsonschema.validate(manifest, json.loads(SCHEMA_PATH.read_text()))

        parsed = parse_config_sources(manifest, "demo")
        assert parsed.location_selector.key == "footprint"
        assert [item.order for item in parsed.files[1].locations] == [2, 1, 1]
        for location in (
            {"footprint": "none", "path": "a.json", "kind": "companion", "order": 1},
            {"footprint": "none", "path": "a.json", "kind": "in-tree", "order": 1, "find": "x"},
        ):
            broken = _located_sources("x")
            broken["files"][1]["locations"] = [location]
            with pytest.raises(jsonschema.ValidationError):
                jsonschema.validate(
                    {"name": "demo", "config_sources": broken}, json.loads(SCHEMA_PATH.read_text())
                )

    def test_a_companion_file_is_found_through_the_pack_declared_command(self, tmp_path):
        companion = tmp_path / "outside"
        _write_json(companion / "user.json", {"tool": {"mode": "slow"}})
        _write_json(tmp_path / "ws" / ".tool" / "config.json", {"footprint": "none"})
        pipeline = _make_pack(
            tmp_path / "ws", sources=_located_sources(_print_directory(companion))
        )

        assert _resolve(tmp_path / "ws", pipeline) == {"mode": ("slow", "workspace")}

    def test_a_failing_find_command_refuses_the_run_before_any_node_is_scheduled(self, tmp_path):
        _write_json(tmp_path / ".tool" / "config.json", {"footprint": "none"})
        pipeline = _make_pack(tmp_path, sources=_located_sources("echo no companion >&2; exit 3"))

        with pytest.raises(PipelineStartupError, match=r"find command.*exited 3: no companion"):
            _resolve(tmp_path, pipeline)

    def test_a_link_to_the_companion_file_is_accepted_and_any_other_escaping_link_is_refused(
        self, tmp_path
    ):
        workspace = tmp_path / "ws"
        companion = tmp_path / "outside"
        elsewhere = tmp_path / "elsewhere"
        _write_json(companion / "user.json", {"tool": {"mode": "slow"}})
        _write_json(elsewhere / "user.json", {"tool": {"mode": "slow"}})
        _write_json(workspace / ".tool" / "config.json", {"footprint": "none"})
        pipeline = _make_pack(workspace, sources=_located_sources(_print_directory(companion)))
        link = workspace / ".tool" / "user.json"

        link.symlink_to(companion / "user.json")
        assert _resolve(workspace, pipeline) == {"mode": ("slow", "workspace")}

        link.unlink()
        link.symlink_to(elsewhere / "user.json")
        with pytest.raises(PipelineStartupError, match="user.json.*resolves outside the workspace"):
            _resolve(workspace, pipeline)

    def test_the_selector_is_found_through_the_link_a_footprint_none_tool_leaves_in_the_tree(
        self, tmp_path
    ):
        workspace = tmp_path / "ws"
        companion = tmp_path / "outside"
        _write_json(companion / "config.json", {"footprint": "none"})
        _write_json(companion / "user.json", {"tool": {"mode": "slow"}})
        (workspace / ".tool").mkdir(parents=True)
        (workspace / ".tool" / "config.json").symlink_to(companion / "config.json")
        sources = _located_sources(_print_directory(companion))
        sources["files"][0]["locations"] = [
            {"footprint": "local", "path": ".tool/config.json", "kind": "in-tree", "order": 1},
            {"footprint": "none", "path": ".tool/config.json", "kind": "in-tree", "order": 1},
            {
                "footprint": "none",
                "path": "~/.tool/<repo-key>/config.json",
                "kind": "companion",
                "order": 2,
                "find": _print_directory(companion),
            },
        ]
        pipeline = _make_pack(workspace, sources=sources)

        assert _resolve(workspace, pipeline) == {"mode": ("slow", "workspace")}

    def test_a_nested_pipeline_of_the_same_pack_does_not_run_the_find_command_again(self, tmp_path):
        companion = tmp_path / "outside"
        _write_json(companion / "user.json", {"tool": {"mode": "slow"}})
        _write_json(tmp_path / ".tool" / "config.json", {"footprint": "none"})
        counter = tmp_path / "find-runs"
        find = f"echo run >> {shlex.quote(str(counter))}; {_print_directory(companion)}"
        child = {"id": "child", "nodes": {"leaf": {"type": "script", "script": "echo"}}}
        pipeline = _make_pack(
            tmp_path, sources=_located_sources(find), extra_pipelines={"child": child}
        )
        _write_json(pipeline.with_name("child.config.json"), {"mode": "fast"})

        assert _resolve(tmp_path, pipeline) == {"mode": ("slow", "workspace")}
        assert counter.read_text().splitlines() == ["run"]

    @pytest.mark.parametrize(
        ("command", "named"),
        [
            ("echo relative/path", "must print one absolute directory path"),
            ("echo /a; echo /b", "must print one absolute directory path"),
            ("true", "must print one absolute directory path"),
            ("sleep 5", "could not run"),
        ],
    )
    def test_a_find_command_that_does_not_print_one_absolute_path_or_overruns_is_refused(
        self, tmp_path, command, named
    ):
        with patch("artalized_pipeline.companion_find.FIND_TIMEOUT_SECONDS", 0.5):
            with pytest.raises(ConfigSourcesError, match=named):
                find_companion_directory(command, tmp_path)

    def test_a_companion_file_that_does_not_parse_refuses_the_run_naming_the_file(self, tmp_path):
        companion = tmp_path / "outside"
        companion.mkdir()
        (companion / "user.json").write_text("{not json")
        _write_json(tmp_path / ".tool" / "config.json", {"footprint": "none"})
        pipeline = _make_pack(tmp_path, sources=_located_sources(_print_directory(companion)))

        with pytest.raises(PipelineStartupError, match=r"user\.json.*does not parse"):
            _resolve(tmp_path, pipeline)

    @pytest.mark.parametrize(
        ("mutation", "named"),
        [
            (lambda files: files[1]["locations"][0].update(path="~/x/"), "name of a JSON file"),
            (
                lambda files: files[1]["locations"][0].update(path="~/x/user.txt"),
                "name of a JSON file",
            ),
            (
                lambda files: files[0].update(
                    locations=[
                        {"footprint": "local", "path": "a.json", "kind": "in-tree", "order": 1},
                        {"footprint": "none", "path": "b.json", "kind": "in-tree", "order": 1},
                    ]
                ),
                "different paths at order 1",
            ),
            (
                lambda files: files[1]["locations"].append(dict(files[1]["locations"][1])),
                "share order",
            ),
        ],
    )
    def test_an_unusable_companion_name_or_an_ambiguous_selector_operand_is_refused_at_registration(
        self, mutation, named
    ):
        sources = _located_sources("x")
        mutation(sources["files"])

        with pytest.raises(ConfigSourcesError, match=named):
            parse_config_sources({"config_sources": sources}, "demo")

    @pytest.mark.parametrize(
        ("location", "named"),
        [
            (
                {"footprint": "none", "path": "~/.tool/user.json", "kind": "companion", "order": 2},
                "needs a 'find'",
            ),
            (
                {"footprint": "none", "path": "~/.tool/user.json", "kind": "in-tree", "order": 2},
                "'~' path",
            ),
            (
                {"footprint": "none", "path": "a.json", "kind": "in-tree", "order": 1, "find": "x"},
                "takes no 'find'",
            ),
        ],
    )
    def test_a_home_relative_path_without_a_find_command_is_refused_at_registration(
        self, location, named
    ):
        sources = _located_sources("x")
        sources["files"][1]["locations"] = [location]

        with pytest.raises(ConfigSourcesError, match=named):
            parse_config_sources({"config_sources": sources}, "demo")

    def test_the_retired_from_and_default_condition_keys_are_refused(self):
        sources = _located_sources("x")
        condition = sources["files"][1]["conditions"][0]
        condition["from"] = condition.pop("operand_files")
        condition["default"] = condition.pop("absent_value")

        with pytest.raises(ConfigSourcesError, match=r"unknown field\(s\) \['default', 'from'\]"):
            parse_config_sources({"config_sources": sources}, "demo")


class TestResolution:
    def test_workspace_value_beats_default_and_the_later_file_wins_per_key(self, tmp_path):
        pipeline = _make_pack(tmp_path)
        assert _resolve(tmp_path, pipeline) == {"mode": ("fast", "default")}  # no file at all

        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "slow"}})
        assert _resolve(tmp_path, pipeline) == {"mode": ("slow", "workspace")}

        _write_json(tmp_path / ".tool" / "b.json", {"tool": {"other": 1}})  # key not held
        assert _resolve(tmp_path, pipeline) == {"mode": ("slow", "workspace")}

        _write_json(tmp_path / ".tool" / "b.json", {"tool": {"mode": "fast"}})
        assert _resolve(tmp_path, pipeline) == {"mode": ("fast", "workspace")}

    def test_a_declared_file_that_does_not_parse_refuses_the_run_naming_the_file(self, tmp_path):
        pipeline = _make_pack(tmp_path)
        (tmp_path / ".tool").mkdir()
        (tmp_path / ".tool" / "a.json").write_text("{not json")

        with pytest.raises(PipelineStartupError, match=r"\.tool/a\.json.*does not parse"):
            _resolve(tmp_path, pipeline)

    @pytest.mark.parametrize(
        ("held", "expected"),
        [("turbo", "not among the allowed values"), ({"depth": 1}, "not a valid string")],
    )
    def test_a_bad_workspace_value_refuses_the_run_naming_setting_key_and_value(
        self, tmp_path, held, expected
    ):
        pipeline = _make_pack(tmp_path)
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": held}})

        with pytest.raises(PipelineStartupError) as refusal:
            _resolve(tmp_path, pipeline)

        assert "'mode'" in str(refusal.value)
        assert "'tool.mode'" in str(refusal.value)
        assert str(held) in str(refusal.value)
        assert expected in str(refusal.value)

    def test_an_override_of_a_sourced_setting_is_refused_and_any_other_still_works(self, tmp_path):
        pipeline = _make_pack(tmp_path)
        _write_json(pipeline.with_name("p.config.json"), {"mode": "fast", "plain": "a"})

        with pytest.raises(PipelineStartupError, match="'mode' is refused.*tool.mode"):
            _resolve(tmp_path, pipeline, overrides={"mode": "slow"})

        resolved = _resolve(tmp_path, pipeline, overrides={"plain": "b"})
        assert resolved == {"mode": ("fast", "default"), "plain": ("b", "override")}


class TestGates:
    def test_a_when_literal_outside_the_allowed_values_is_refused_naming_node_and_literal(
        self, tmp_path
    ):
        pipeline = _make_pack(tmp_path, when="config.mode == 'sloww'")

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline)

        assert "node 'step'" in str(refusal.value)
        assert "'sloww'" in str(refusal.value)

    def test_the_startup_gate_exemption_follows_the_run_values_and_not_the_defaults(self):
        gated = PipelineNode(
            id="gated",
            type=NodeType.AGENT,
            skill="a-skill",
            when=parse_when_expression("config.mode == 'slow'"),
        )
        config = PipelineConfig(
            id="p",
            nodes=[gated],
            declared_config={"mode": ConfigSettingDeclaration("fast", ConfigValueType.STRING)},
        )

        assert _startup_gate_skipped_node_ids(config, Path("."), {"mode": "fast"}) == {"gated"}
        assert _startup_gate_skipped_node_ids(config, Path("."), {"mode": "slow"}) == set()


def _execute(tmp_path: Path, pipeline: Path, store: IdentityStore, run_id: str) -> None:
    with patch("artalized_pipeline.engine.execute_node", return_value=("ok", None)):
        run_pipeline(
            "p",
            pipeline,
            tmp_path,
            SQLiteStateStore(tmp_path / "state.db"),
            run_id=run_id,
            identity_store=store,
        )


class TestConjunctionGate:
    def test_a_conjunction_gate_is_decided_against_the_workspace_resolved_values(self, tmp_path):
        """REQ-PIPELINE-142 with REQ-PIPELINE-141: every clause reads the run's resolved settings."""
        pipeline = _make_pack(
            tmp_path,
            sources={
                "files": [".tool/a.json"],
                "settings": {"mode": {"key": "tool.mode"}, "depth": {"key": "tool.depth"}},
            },
            when="config.mode == 'slow' && config.depth > 3",
            defaults={"mode": "fast", "depth": 1},
        )
        store = IdentityStore(tmp_path / "identity.db")

        def gated_status(workspace_values: dict) -> str:
            _write_json(tmp_path / ".tool" / "a.json", {"tool": workspace_values})
            branch = store.get_or_create_branch("p", "main")
            run = store.create_run(
                pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
            )
            _execute(tmp_path, pipeline, store, run["id"])
            return {nr["node_id"]: nr["status"] for nr in store.list_node_runs(run["id"])}["step"]

        # Both clauses hold only through the workspace values; the defaults (fast, 1) fail both.
        assert gated_status({"mode": "slow", "depth": 7}) == "completed"
        assert gated_status({"mode": "slow", "depth": 2}) == "skipped"


class TestRunRecord:
    def test_a_run_records_value_and_origin_and_a_resume_never_reads_the_files_again(
        self, tmp_path
    ):
        child = {
            "id": "child",
            "nodes": {"leaf": {"type": "script", "script": "echo leaf"}},
        }
        pipeline = _make_pack(
            tmp_path,
            sources={
                "files": [".tool/a.json"],
                "settings": {
                    "mode": {"key": "tool.mode", "values": ["fast", "slow"]},
                    "depth": {"key": "tool.depth"},
                },
            },
            extra_pipelines={"child": child},
        )
        child_config = pipeline.with_name("child.config.json")
        _write_json(child_config, {"mode": "fast", "depth": 1})
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "slow", "depth": 7}})
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )

        _execute(tmp_path, pipeline, store, run["id"])

        recorded = store.get_run_resolved_config(run["id"])
        assert recorded["p"] == {"mode": {"value": "slow", "origin": "workspace"}}
        files = store.get_run_config_record(run["id"])["source_files"]
        assert files == {
            "demo": [{"file": ".tool/a.json", "status": "included", "reason": "no conditions"}]
        }
        assert recorded["child"] == {
            "mode": {"value": "slow", "origin": "workspace"},
            "depth": {"value": "7", "origin": "workspace"},
        }

        # The configuration file breaks while the run is resumed.
        (tmp_path / ".tool" / "a.json").write_text("{broken")
        _execute(tmp_path, pipeline, store, run["id"])

        assert store.get_run_resolved_config(run["id"]) == recorded
        assert store.get_run_config_record(run["id"])["source_files"] == files


class TestContinuation:
    def test_a_continuation_resolves_from_the_source_record_and_the_plan_uses_it(self, tmp_path):
        """`runs.continue` is a new row: it never re-reads the files, and the reuse plan matches."""
        pipeline = _make_pack(tmp_path, when="config.mode == 'slow'")
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "slow"}})
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        source = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        _execute(tmp_path, pipeline, store, source["id"])
        recorded = store.get_run_resolved_config(source["id"])
        assert recorded["p"]["mode"]["value"] == "slow"

        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "fast"}})  # edited since
        plan = build_continuation_plan(
            workspace_root=tmp_path,
            pipeline_path=pipeline,
            state=SQLiteStateStore(tmp_path / "state.db"),
            identity_store=store,
            source_run_id=source["id"],
        )
        assert [(entry["node_id"], entry["decision"]) for entry in plan] == [("step", "reuse")]

        (tmp_path / ".tool" / "a.json").write_text("{broken")  # and now unreadable
        continuation = store.create_run(
            pipeline_id="p",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="s",
            parent_run_id=source["id"],
            is_continuation=True,
        )
        _execute(tmp_path, pipeline, store, continuation["id"])

        assert store.get_run_resolved_config(continuation["id"]) == recorded

    def test_setting_differences_follow_each_sides_inheritance_and_the_carried_gates(
        self, tmp_path
    ):
        """A called pipeline the source run never reached is compared, one the carried gates prune is not."""
        called = {"nodes": {"leaf": {"type": "script", "script": "echo ok"}}}
        pipeline = _make_pack(
            tmp_path,
            extra_pipelines={
                "child": {"id": "child", **called},
                "pruned": {"id": "pruned", **called},
            },
        )
        document = yaml.safe_load(pipeline.read_text())
        document["pipeline"]["nodes"]["call_pruned"]["when"] = "config.mode == 'fast'"
        pipeline.write_text(yaml.dump(document))
        _write_json(pipeline.with_name("child.config.json"), {"mode": "fast", "unrecorded": "x"})
        _write_json(pipeline.with_name("pruned.config.json"), {"mode": "fast"})
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "fast"}})
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        source = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        store.record_run_config(
            source["id"],
            "p",
            {"mode": {"value": "slow", "origin": "workspace"}},
            source_snapshot={"demo": {"mode": "slow"}},
        )

        differences = continuation_setting_differences(
            workspace_root=tmp_path,
            pipeline_path=pipeline,
            identity_store=store,
            source_run_id=source["id"],
        )

        assert differences == [
            {"setting": "mode", "carried": "slow", "current": "fast", "pipelines": ["p", "child"]}
        ]


class TestNestedPipelines:
    def test_the_root_snapshots_the_pack_values_and_refuses_a_nested_when_typo_at_its_start(
        self, tmp_path
    ):
        child = {
            "id": "child",
            "nodes": {
                "leaf": {"type": "script", "script": "echo", "when": "config.mode == 'sloww'"}
            },
        }
        pipeline = _make_pack(tmp_path, extra_pipelines={"child": child})
        _write_json(pipeline.with_name("child.config.json"), {"mode": "fast"})
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "slow"}})
        context = RunConfigContext()

        with pytest.raises(PipelineStartupError, match="child.*'sloww'"):
            validate_pipeline_startup(tmp_path, pipeline, run_config=context)

        assert context.new_source_snapshot == {"demo": {"mode": "slow"}}


class TestResolutionDetails:
    def test_values_are_stored_canonically_and_compared_on_that_form(self):
        sources = parse_config_sources(
            {
                "config_sources": {
                    "files": ["a.json"],
                    "settings": {
                        "flag": {"key": "t.flag"},
                        "size": {"key": "t.size", "values": [2.0, 3]},
                    },
                }
            },
            "demo",
        )
        declared = {
            "flag": ConfigSettingDeclaration("false", ConfigValueType.BOOLEAN),
            "size": ConfigSettingDeclaration("2", ConfigValueType.NUMBER),
        }

        resolved = resolve_settings(declared, sources, {"flag": "Yes", "size": 3.0})

        assert resolved["flag"].value == "true"
        assert resolved["size"].value == "3"

    def test_registration_refuses_a_default_outside_the_allowed_values(self):
        sources = parse_config_sources(
            {
                "config_sources": {
                    "files": ["a.json"],
                    "settings": {"mode": {"key": "t.mode", "values": ["a"]}},
                }
            },
            "demo",
        )

        [problem] = registration_problems(sources, {"mode": ["b"]})

        assert "'mode'" in problem and "'b'" in problem

    def test_a_parent_default_does_not_beat_the_childs_own_workspace_value(self):
        sources = parse_config_sources(
            {"config_sources": {"files": ["a.json"], "settings": {"mode": {"key": "t.mode"}}}},
            "demo",
        )
        declared = {"mode": ConfigSettingDeclaration("x", ConfigValueType.STRING)}
        parent = {"inherited": {"mode": "parent"}, "inherited_origins": {"mode": "default"}}

        assert resolve_settings(declared, sources, {"mode": "ws"}, **parent)["mode"].value == "ws"
        assert resolve_settings(declared, sources, {}, **parent)["mode"].value == "parent"

    def test_recording_merges_per_setting_and_keeps_the_first_value(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        first = {"a": {"value": "1", "origin": "default"}}
        second = {
            "a": {"value": "9", "origin": "workspace"},
            "b": {"value": "2", "origin": "default"},
        }

        store.record_run_config(run["id"], "p", first)
        store.record_run_config(run["id"], "p", second)

        assert store.get_run_resolved_config(run["id"], "p") == {**second, "a": first["a"]}


def _resolve_sources(printed: str, *, files: list | None = None) -> dict:
    """A declaration whose ``resolve`` command prints *printed*, two settings declared."""
    declared = {
        "resolve": f"printf %s {shlex.quote(printed)}",
        "settings": {
            "mode": {"key": "tool.mode", "values": ["fast", "slow"]},
            "retries": {"key": "tool.retries"},
        },
    }
    if files is not None:
        declared["files"] = files
    return declared


class TestResolveCommand:
    def test_a_declaration_with_resolve_and_no_files_satisfies_the_schema_and_the_parser(self):
        manifest = {"name": "demo", "config_sources": _resolve_sources("{}")}

        jsonschema.validate(manifest, json.loads(SCHEMA_PATH.read_text()))

        assert parse_config_sources(manifest, "demo").resolve.startswith("printf")

    def test_the_command_is_the_single_source_and_an_omitted_key_keeps_the_default(self, tmp_path):
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "fast", "retries": 9}})
        sources = _resolve_sources('{"mode": "slow"}', files=[".tool/a.json"])
        pipeline = _make_pack(tmp_path, sources=sources, defaults={"mode": "fast", "retries": 3})

        assert _resolve(tmp_path, pipeline) == {
            "mode": ("slow", "workspace"),
            "retries": ("3", "default"),
        }

    def test_a_key_that_is_no_declared_setting_is_ignored_with_a_warning_naming_it(
        self, tmp_path, caplog
    ):
        sources = _resolve_sources('{"mode": "slow", "stray": 1}')
        pipeline = _make_pack(tmp_path, sources=sources, defaults={"mode": "fast", "retries": 3})

        assert _resolve(tmp_path, pipeline)["mode"] == ("slow", "workspace")
        assert "stray" in caplog.text

    @pytest.mark.parametrize(
        ("printed", "named"),
        [
            ("[1]", "must print one JSON object"),
            ("not json", "must print one JSON object"),
            ('{"mode": "medium"}', "mode"),
            ('{"retries": "many"}', "retries"),
        ],
    )
    def test_a_bad_output_refuses_the_run_naming_the_pack_the_command_and_the_key(
        self, tmp_path, printed, named
    ):
        pipeline = _make_pack(
            tmp_path, sources=_resolve_sources(printed), defaults={"mode": "fast", "retries": 3}
        )

        with pytest.raises(PipelineStartupError, match=rf"demo.*printf.*{named}"):
            _resolve(tmp_path, pipeline)

    def test_a_failing_command_refuses_the_run_and_never_falls_back_to_the_files(self, tmp_path):
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "slow"}})
        sources = _resolve_sources("{}", files=[".tool/a.json"])
        sources["resolve"] = "echo broken >&2; exit 3"
        pipeline = _make_pack(tmp_path, sources=sources, defaults={"mode": "fast", "retries": 3})

        with pytest.raises(PipelineStartupError, match=r"demo.*exit 3.*exited 3: broken"):
            _resolve(tmp_path, pipeline)


class TestResolveCommandPackRootAndRecord:
    def test_the_command_reads_a_file_of_its_own_pack_through_the_pack_root(self, tmp_path):
        sources = _resolve_sources("")
        sources["resolve"] = (
            'printf \'{"mode": "%s"}\' "$(cat "$ARTALIZED_PACK_ROOT/scripts/mode.txt")"'
        )
        pipeline = _make_pack(tmp_path, sources=sources, defaults={"mode": "fast", "retries": 3})
        scripts = tmp_path / ".artalized" / "packs" / "demo" / "scripts"
        scripts.mkdir()
        (scripts / "mode.txt").write_text("slow")

        assert _resolve(tmp_path, pipeline)["mode"] == ("slow", "workspace")

    def test_a_run_writes_the_resolved_values_to_the_config_root_and_merges_per_pack(
        self, tmp_path
    ):
        config_dir = tmp_path / ".artalized"
        _write_json(
            config_dir / "resolved-config.json", {"other": {"values": {"a": 1}, "run_id": "old"}}
        )
        pipeline = _make_pack(
            tmp_path,
            sources=_resolve_sources('{"mode": "slow"}'),
            defaults={"mode": "fast", "retries": 3},
        )
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )

        _execute(tmp_path, pipeline, store, run["id"])

        target = config_dir / "resolved-config.json"
        document = json.loads(target.read_text())
        assert document["other"]["run_id"] == "old"
        assert document["demo"]["values"] == {"mode": "slow"}
        assert document["demo"]["run_id"] == run["id"]
        assert document["demo"]["resolved_at"]
        assert target.stat().st_mode & 0o777 == 0o600

    def test_a_file_that_cannot_be_written_warns_and_never_fails_the_run(self, tmp_path, caplog):
        (tmp_path / ".artalized" / "resolved-config.json").parent.mkdir(parents=True)
        (tmp_path / ".artalized" / "resolved-config.json").mkdir()  # a directory in its place
        pipeline = _make_pack(
            tmp_path,
            sources=_resolve_sources('{"mode": "slow"}'),
            defaults={"mode": "fast", "retries": 3},
        )
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )

        _execute(tmp_path, pipeline, store, run["id"])

        assert "could not write" in caplog.text

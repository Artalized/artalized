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

"""An agent node's instruction text carries config regions and substitution sites (REQ-PIPELINE-143).

The fixture pack ``demo`` maps the setting ``mode`` to the workspace key ``tool.mode`` with the
allowed values ``strict`` and ``lenient``; ``depth`` is a plain numeric default.
"""

import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from artalized_pipeline import node_support
from artalized_pipeline.engine import (
    PipelineStartupError,
    _validate_prompt_regions,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import ConfigSettingDeclaration, ConfigValueType, PipelineConfig
from artalized_pipeline.prompt_regions import resolve_text
from artalized_pipeline.state import SQLiteStateStore

SOURCES = {
    "files": [".tool/a.json"],
    "settings": {"mode": {"key": "tool.mode", "values": ["strict", "lenient"]}},
}
DECLARED = {
    "mode": ConfigSettingDeclaration("strict", ConfigValueType.STRING),
    "depth": ConfigSettingDeclaration("3", ConfigValueType.NUMBER),
    "git.remote": ConfigSettingDeclaration("github", ConfigValueType.STRING),
}
# Upstream text, verbatim: its marker spelling, its condition grammar (bare dotted keys, quoted
# literals, truthy, `&&`) and its `${key}` sites, beside the platform's `${config.<id>}`.
PROMPT = """Review in ${config.mode} mode on ${git.remote}.
<!-- if: mode == "strict" && depth -->
Reject on any warning.
<!-- elif: mode != "strict" -->
Reject on errors only.
<!-- else -->
Never reached.
<!-- fi -->
Documented as `<!-- if: mode -->` in prose.
"""


def _values(**overrides: str) -> dict[str, str]:
    return {**{key: declaration.value for key, declaration in DECLARED.items()}, **overrides}


def _resolve(text: str, **overrides: str):
    return resolve_text(text, _values(**overrides), "prompt")


def _write_json(path: Path, document: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document))


def _make_pack(workspace: Path, prompt: str, **node_fields: object) -> Path:
    """Write the ``demo`` pack with one inline-prompt agent node and return its pipeline path."""
    pack = workspace / ".artalized" / "packs" / "demo"
    (pack / "pipelines").mkdir(parents=True)
    manifest = {"name": "demo", "ai_tool": "artalized-mock-agent", "config_sources": SOURCES}
    _write_json(pack / "manifest.json", manifest)
    _write_json(
        pack / "pipelines" / "p.config.json", {"mode": "strict", "depth": 3, "git.remote": "github"}
    )
    node = {"type": "agent", "prompt": prompt, **node_fields}
    document = {"pipeline": {"id": "p", "nodes": {"review": node}}}
    (pack / "pipelines" / "p.yaml").write_text(yaml.dump(document))
    return pack / "pipelines" / "p.yaml"


class TestResolution:
    def test_the_first_holding_arm_is_kept_and_every_decision_is_recorded_with_its_reason(self):
        strict = _resolve(PROMPT)
        lenient = _resolve(PROMPT, mode="lenient")

        assert strict.text == (
            "Review in strict mode on github.\n\nReject on any warning.\n\n"
            "Documented as `<!-- if: mode -->` in prose.\n"
        )
        assert [(r["branch"], r["kept"], r["reason"]) for r in strict.regions] == [
            ("if", True, None),
            ("elif", False, "earlier_arm_kept"),
            ("else", False, "earlier_arm_kept"),
        ]
        assert strict.regions[0]["reads"] == {"mode": "strict", "depth": "3"}
        assert "Reject on errors only." in lenient.text
        assert lenient.regions[0]["reason"] == "condition_false"
        assert [s["setting"] for s in strict.substitutions] == ["mode", "git.remote"]

    def test_the_text_is_byte_identical_to_the_upstream_consumer_procedure(self):
        """Frozen from upstream `resolve_instruction` (acme 6f46893a7) on the same input."""
        text = (
            'A ${git.remote}\n\n\n<!-- if: git.remote == "github" && on -->\n  \nGH `${n}`\n'
            "<!-- if: off -->\nx\n<!-- else -->\ninner\n<!-- fi -->\n<!-- elif: n -->\nN\n"
            "<!-- else -->\nE\n<!-- fi -->\n\n\n\nTail ${missing.key} ```\n${n}\n"
            "<!-- if: on -->\n``` end\n"
        )
        values = {"git.remote": "github", "n": "3", "on": "true", "off": "false"}

        assert resolve_text(text, values, "bundle").text == (
            "A github\n\nGH `3`\n\ninner\n\nTail ${missing.key} ```\n${n}\n"
            "<!-- if: on -->\n``` end\n"
        )
        assert resolve_text(
            text, {**values, "git.remote": "gitlab", "on": "false"}, "bundle"
        ).text == ("A gitlab\n\nN\n\nTail ${missing.key} ```\n${n}\n<!-- if: on -->\n``` end\n")

    @pytest.mark.parametrize(
        ("value", "kept"), [("false", False), ("0", False), ("", False), ("x", True)]
    )
    def test_a_bare_key_is_truthy_by_the_upstream_rule(self, value, kept):
        result = resolve_text("<!-- if: flag -->\nYES\n<!-- fi -->", {"flag": value}, "prompt")

        assert ("YES" in result.text) is kept

    def test_a_text_without_region_or_site_passes_through_unchanged(self):
        plain = "No markup here, only $HOME and ${pipeline.value}.\n\n\n  \n"

        result = _resolve(plain)

        assert result.text is plain
        assert not result.applied

    def test_a_recorded_value_is_capped_and_marked_truncated(self):
        result = resolve_text("v ${mode}", {"mode": "x" * 2000}, "prompt")

        assert len(result.substitutions[0]["value"]) == 512
        assert result.substitutions[0]["truncated"] is True
        assert result.text == "v " + "x" * 2000 + "\n"

    def test_a_value_or_a_fenced_example_is_expanded_once_by_the_later_pass(self):
        seen: list[str] = []

        def expand(text: str) -> str:
            seen.append(text)
            return text.replace("${pipeline.x}", "X")

        result = resolve_text(
            "${mode} ${pipeline.x}\n```\n${pipeline.x} ${mode}\n```\n",
            {"mode": "${pipeline.x}"},
            "prompt",
            expand,
        )

        assert result.text == "${pipeline.x} X\n```\n${pipeline.x} ${mode}\n```\n"
        assert "${pipeline.x} ${mode}" not in seen[0]


NESTED = """<!-- if: mode == "strict" -->
Strict.
<!-- if: depth -->
Deep.
<!-- else -->
Shallow.
<!-- fi -->
<!-- else -->
Lenient ${config.depth}.
<!-- if: depth -->
Lenient deep.
<!-- fi -->
<!-- fi -->
"""


class TestNestedRegions:
    def test_the_first_holding_arm_is_kept_at_every_level_and_every_arm_is_recorded(self):
        strict_deep = _resolve(NESTED)
        strict_shallow = _resolve(NESTED, depth="0")
        lenient_deep = _resolve(NESTED, mode="lenient", depth="5")

        assert strict_deep.text == "Strict.\n\nDeep.\n"
        assert strict_shallow.text == "Strict.\n\nShallow.\n"
        assert lenient_deep.text == "Lenient 5.\n\nLenient deep.\n"
        # Region 1 is the outer chain, 2 sits in its `if` arm and 3 in its `else` arm; an arm
        # of a region inside a dropped outer arm is recorded as dropped and substitutes nothing.
        assert [
            (
                r["region"],
                r["parent"] and r["parent"]["branch"],
                r["branch"],
                r["kept"],
                r["reason"],
            )
            for r in strict_deep.regions
        ] == [
            (1, None, "if", True, None),
            (2, "if", "if", True, None),
            (2, "if", "else", False, "earlier_arm_kept"),
            (1, None, "else", False, "earlier_arm_kept"),
            (3, "else", "if", False, "enclosing_arm_dropped"),
        ]
        assert strict_deep.substitutions == ()


class TestMarkupVersion:
    def test_an_export_schema_version_the_engine_does_not_implement_is_refused(self, tmp_path):
        pipeline = _make_pack(tmp_path, "plain")
        document = yaml.safe_load(pipeline.read_text())
        document["pipeline"]["region_markup_version"] = 2
        pipeline.write_text(yaml.dump(document))

        with pytest.raises(PipelineStartupError, match=r"region_markup_version.*2.*\[1\]"):
            validate_pipeline_startup(tmp_path, pipeline)

        document["pipeline"]["region_markup_version"] = 1
        pipeline.write_text(yaml.dump(document))
        validate_pipeline_startup(tmp_path, pipeline)


class TestStartupValidation:
    @pytest.mark.parametrize(
        ("prompt", "named"),
        [
            ('<!-- if: nope == "a" -->\nx\n<!-- fi -->', ["review", "region 1", "nope"]),
            ('<!-- if: mode == "sloppy" -->\nx\n<!-- fi -->', ["review", "mode", "sloppy"]),
            ('<!-- if: mode == "strict" -->\nx\n', ["review", "region 1", "not closed"]),
            (
                "<!-- if: mode -->\n<!-- if: nope -->\nx\n<!-- fi -->\n<!-- fi -->",
                ["region 2", "nope"],
            ),
            ("<!-- if: mode -->\n<!-- if: depth -->\nx\n<!-- fi -->\n", ["region 1"]),
            ("<!-- fi -->", ["review", "no opening"]),
            ("<!-- else -->", ["review", "no opening"]),
            (
                "<!-- if: mode -->a<!-- else -->b<!-- elif: depth -->c<!-- fi -->",
                ["follows an 'else'"],
            ),
            ("<!-- if: mode >= 3 -->a<!-- fi -->", []),
        ],
    )
    def test_a_bad_region_is_refused_naming_the_node_the_region_and_the_setting(
        self, tmp_path, prompt, named
    ):
        pipeline = _make_pack(tmp_path, prompt)

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline)

        for fragment in named:
            assert fragment in str(refusal.value)

    @pytest.mark.parametrize("field", ["additional_context", "prompt"])
    def test_a_logic_nodes_and_an_agents_additional_context_are_validated_too(
        self, tmp_path, field
    ):
        node_type = "agent_router" if field == "additional_context" else "agent"
        pipeline = _make_pack(tmp_path, "plain")
        document = yaml.safe_load(pipeline.read_text())
        document["pipeline"]["nodes"]["review"] = {
            "type": node_type,
            field: "<!-- if: ghost -->\nx\n<!-- fi -->",
        }
        pipeline.write_text(yaml.dump(document))

        with pytest.raises(PipelineStartupError, match=r"node 'review'.*ghost"):
            validate_pipeline_startup(tmp_path, pipeline)

    def test_a_bundle_site_naming_an_undeclared_setting_is_refused(self, tmp_path):
        pipeline = _make_pack(tmp_path, "inline")
        config = validate_pipeline_startup(tmp_path, pipeline)
        node = config.nodes[0]
        bundle = 'Text ${config.ghost} and <!-- if: mode == "strict" -->a<!-- fi -->'
        errors: list[str] = []

        with patch("artalized_pipeline.engine.read_node_bundle_text", return_value=bundle):
            _validate_prompt_regions(
                PipelineConfig(
                    id="p",
                    nodes=[replace(node, skill="demo:thing")],
                    declared_config=config.declared_config,
                ),
                tmp_path,
                set(),
                errors,
            )

        assert len(errors) == 1
        assert "node 'review'" in errors[0] and "${config.ghost}" in errors[0]


class TestRun:
    def test_the_agent_receives_the_resolved_text_and_the_node_run_records_the_decisions(
        self, tmp_path
    ):
        pipeline = _make_pack(tmp_path, PROMPT)
        _write_json(tmp_path / ".tool" / "a.json", {"tool": {"mode": "lenient"}})
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        received: list[str] = []

        def fake_execute(node, *args, **kwargs):
            received.append(node.prompt)
            return ('{"verdict": "ok"}', None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline(
                "p",
                pipeline,
                tmp_path,
                SQLiteStateStore(tmp_path / "state.db"),
                run_id=run["id"],
                identity_store=store,
            )

        assert received[0] == (
            "Review in lenient mode on github.\n\nReject on errors only.\n\n"
            "Documented as `<!-- if: mode -->` in prose.\n"
        )
        recorded = json.loads(store.list_node_runs(run["id"])[0]["prompt_resolution"])
        assert [(r["branch"], r["kept"]) for r in recorded["regions"]] == [
            ("if", False),
            ("elif", True),
            ("else", False),
        ]
        assert [(s["setting"], s["value"]) for s in recorded["substitutions"]] == [
            ("mode", "lenient"),
            ("git.remote", "github"),
        ]
        assert recorded["warnings"] == []

    def test_a_continuation_copies_the_prompt_resolution_of_the_node_run_it_reuses(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")
        branch = store.get_or_create_branch("p", "main")
        source_run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        new_run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        source = store.create_node_run(source_run["id"], "review", short_id="review")
        store.record_node_run_prompt_resolution(source["id"], {"regions": [], "substitutions": []})

        reused = store.create_reused_node_run(new_run["id"], store.get_node_run(source["id"]))

        assert json.loads(reused["prompt_resolution"]) == {"regions": [], "substitutions": []}


class TestBundleText:
    def test_the_bundle_context_resolves_from_the_runs_settings(self, tmp_path):
        config = PipelineConfig(id="p", nodes=[], declared_config=DECLARED)
        node = type("N", (), {"skill": "demo:thing"})()
        bundle = 'Mode ${config.mode}\n<!-- if: mode == "strict" -->\nStrict\n<!-- fi -->\n'

        with patch.object(node_support, "read_node_bundle_text", return_value=bundle):
            resolved = node_support.resolve_node_bundle_text(tmp_path, node, config)

        assert resolved.text == "Mode strict\n\nStrict\n"
        assert resolved.regions[0]["source"] == "bundle"

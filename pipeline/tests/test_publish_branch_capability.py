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

"""The ``publish_branch`` and ``fetch_origin`` node capabilities (REQ-SECURITY-012 AC-001).

Covers the declaration side: parsing, schema acceptance, the script-only rule,
and the operator policy that narrows both kinds. The brokered transfer itself
is covered by ``test_git_publish_broker.py`` and ``test_git_publish_sandbox.py``.
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    _parse_node,
    _validate_node_capabilities,
    _with_resolved_publish_branch,
    run_pipeline,
)
from artalized_pipeline.models import NodeType
from artalized_pipeline.node_capabilities import (
    NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR,
    NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR,
    CapabilityDeclarationError,
    CapabilityPolicy,
    NodeCapabilities,
    PublishBranchRequest,
    branch_name_problem,
    convey,
    load_capability_policy,
    origin_access_refusal,
    parse_node_capabilities,
)
from artalized_pipeline.runner import NodeExecutionError, granted_capability_summary

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCHEMA_COPIES = (
    _REPO_ROOT / "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json",
    _REPO_ROOT / ".artalized/schemas/pipeline.schema.json",
    _REPO_ROOT / "pipeline/.artalized/schemas/pipeline.schema.json",
)
_ORIGIN = "origin (git@host-alias:team/repo.git)"


class TestParsingTheDeclaration:
    def test_a_literal_branch_round_trips_with_force_off(self):
        parsed = parse_node_capabilities("push", {"publish_branch": {"branch": "REQ-A-001"}})

        assert parsed == NodeCapabilities(publish_branch=PublishBranchRequest("REQ-A-001", False))

    def test_a_node_output_reference_is_kept_unresolved(self):
        parsed = parse_node_capabilities(
            "push", {"publish_branch": {"branch": "${nodes.provision_local.TAG}", "force": True}}
        )

        assert parsed.publish_branch == PublishBranchRequest("${nodes.provision_local.TAG}", True)

    def test_a_pipeline_input_reference_is_accepted(self):
        parsed = parse_node_capabilities(
            "push", {"publish_branch": {"branch": "${pipeline.feature_branch}"}}
        )

        assert parsed.publish_branch.branch == "${pipeline.feature_branch}"

    def test_a_list_of_references_names_alternative_producers_in_precedence_order(self):
        parsed = parse_node_capabilities(
            "push",
            {
                "publish_branch": {
                    "branch": ["${nodes.collision.TAG}", "${nodes.provision_local.TAG}"]
                }
            },
        )

        assert parsed.publish_branch == PublishBranchRequest(
            "${nodes.collision.TAG}", False, ("${nodes.provision_local.TAG}",)
        )

    @pytest.mark.parametrize("branch", [[], ["literal-branch"], ["${a.b}", ""], ["${a.b}", 3]])
    def test_a_branch_list_must_hold_references_only(self, branch):
        with pytest.raises(CapabilityDeclarationError):
            parse_node_capabilities("push", {"publish_branch": {"branch": branch}})

    def test_fetch_origin_alone_is_a_valid_request(self):
        parsed = parse_node_capabilities("probe", {"fetch_origin": True})

        assert parsed == NodeCapabilities(fetch_origin=True)
        assert bool(parsed) is True

    @pytest.mark.parametrize(
        "raw, message",
        [
            ({"publish_branch": "main"}, "must be a mapping"),
            ({"publish_branch": {}}, "requires a 'branch'"),
            ({"publish_branch": {"branch": ""}}, "non-empty string"),
            ({"publish_branch": {"branch": "main", "refspec": "x"}}, "unknown key"),
            ({"publish_branch": {"branch": "main", "force": "yes"}}, "must be a boolean"),
            ({"publish_branch": {"branch": "refs/heads/main"}}, "refs/"),
            ({"publish_branch": {"branch": "feature/*"}}, "wildcard"),
            ({"publish_branch": {"branch": "a b"}}, "not a valid branch name"),
            ({"publish_branch": {"branch": "spec/${nodes.a.B}"}}, "single reference"),
            ({"fetch_origin": "yes"}, "must be a boolean"),
        ],
    )
    def test_a_malformed_declaration_is_refused_naming_the_node(self, raw, message):
        with pytest.raises(CapabilityDeclarationError, match=message) as raised:
            parse_node_capabilities("push", raw)

        assert "Node 'push'" in str(raised.value)

    def test_fetch_origin_false_alone_declares_nothing(self):
        with pytest.raises(CapabilityDeclarationError, match="declares nothing"):
            parse_node_capabilities("probe", {"fetch_origin": False})

    @pytest.mark.parametrize(
        "name, problem_fragment",
        [
            ("REQ-SECURITY-012", None),
            ("feature/branch-1", None),
            ("refs/heads/main", "refs/"),
            ("refs/tags/v1", "refs/"),
            ("feature/*", "wildcard"),
            ("a?b", "wildcard"),
            ("a[0]", "wildcard"),
            ("", "empty"),
            ("-x", "start with"),
            ("a..b", "not a valid"),
            ("a.lock", "not a valid"),
            ("a b", "not a valid"),
            ("a~1", "not a valid"),
        ],
    )
    def test_branch_name_rules(self, name, problem_fragment):
        problem = branch_name_problem(name)

        if problem_fragment is None:
            assert problem is None
        else:
            assert problem_fragment in problem


class TestSchemaDeclaresBothKeys:
    @pytest.mark.parametrize(
        "schema_path", _SCHEMA_COPIES, ids=lambda path: str(path.parent.parent)
    )
    def test_every_schema_copy_declares_publish_branch_and_fetch_origin(self, schema_path):
        schema = json.loads(schema_path.read_text(encoding="utf-8"))
        capability_properties = _find_capabilities(schema)["properties"]

        assert set(capability_properties["publish_branch"]["properties"]) == {"branch", "force"}
        assert capability_properties["publish_branch"]["required"] == ["branch"]
        assert capability_properties["fetch_origin"]["type"] == "boolean"


def _find_capabilities(tree):
    if isinstance(tree, dict):
        declaration = tree.get("capabilities")
        if isinstance(declaration, dict) and "properties" in declaration:
            return declaration
        for value in tree.values():
            found = _find_capabilities(value)
            if found is not None:
                return found
    if isinstance(tree, list):
        for value in tree:
            found = _find_capabilities(value)
            if found is not None:
                return found
    return None


class TestOnlyScriptNodesMayDeclare:
    @staticmethod
    def _errors(node_type: str, capabilities: dict) -> list[str]:
        raw: dict = {"type": node_type, "capabilities": capabilities}
        if node_type == "agent":
            raw["prompt"] = "do the work"
        elif node_type == "agent_router":
            raw.update({"prompt": "decide", "branches": {"a": "x"}})
        elif node_type == "script":
            raw["script"] = "true"
        node = _parse_node("the_node", raw)
        errors: list[str] = []
        _validate_node_capabilities(node, errors)
        return errors

    @pytest.mark.parametrize(
        "capabilities",
        [{"publish_branch": {"branch": "main"}}, {"fetch_origin": True}],
        ids=["publish_branch", "fetch_origin"],
    )
    def test_a_script_node_may_declare_each_kind(self, capabilities):
        assert self._errors("script", capabilities) == []

    @pytest.mark.parametrize("node_type", ["agent", "agent_router"])
    @pytest.mark.parametrize(
        "capabilities",
        [{"publish_branch": {"branch": "main"}}, {"fetch_origin": True}],
        ids=["publish_branch", "fetch_origin"],
    )
    def test_every_other_node_type_is_refused_naming_the_node(self, node_type, capabilities):
        errors = self._errors(node_type, capabilities)

        assert len(errors) == 1
        assert "node 'the_node'" in errors[0]
        assert "script" in errors[0]


class TestOperatorPolicy:
    def test_both_kinds_default_to_allow(self, monkeypatch):
        monkeypatch.delenv(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, raising=False)
        monkeypatch.delenv(NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR, raising=False)

        policy = load_capability_policy()

        assert policy.allow_publish is True
        assert policy.allow_publish_force is True

    def test_an_empty_value_is_treated_as_unset(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, "")

        assert load_capability_policy().allow_publish is True

    def test_deny_withholds_publication(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, "deny")

        assert load_capability_policy().allow_publish is False

    def test_deny_force_withholds_only_the_force_form(self, monkeypatch):
        monkeypatch.setenv(NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR, "deny")

        policy = load_capability_policy()

        assert policy.allow_publish is True
        assert policy.allow_publish_force is False

    @pytest.mark.parametrize(
        "env_var",
        [NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR],
    )
    def test_a_mistyped_mode_raises_rather_than_silently_allowing(self, monkeypatch, env_var):
        monkeypatch.setenv(env_var, "enabled")

        with pytest.raises(ValueError, match="must be one of"):
            load_capability_policy()


class TestConveyance:
    def test_an_undeclared_node_receives_neither_kind(self):
        conveyed = convey(None, CapabilityPolicy())

        assert conveyed.publish_branch is None
        assert conveyed.fetch_origin is False
        assert conveyed.reads_origin is False

    def test_a_granted_publish_declaration_is_conveyed_and_implies_reading(self):
        conveyed = convey(
            NodeCapabilities(publish_branch=PublishBranchRequest("b", False)), CapabilityPolicy()
        )

        assert conveyed.publish_branch == PublishBranchRequest("b", False)
        assert conveyed.reads_origin is True
        assert conveyed.withheld == ()

    def test_a_fetch_only_declaration_reads_but_publishes_nothing(self):
        conveyed = convey(NodeCapabilities(fetch_origin=True), CapabilityPolicy())

        assert conveyed.publish_branch is None
        assert conveyed.fetch_origin is True
        assert conveyed.reads_origin is True

    def test_deny_withholds_both_declarations_and_says_why(self):
        conveyed = convey(
            NodeCapabilities(publish_branch=PublishBranchRequest("b", False), fetch_origin=True),
            CapabilityPolicy(allow_publish=False),
        )

        assert conveyed.publish_branch is None
        assert conveyed.fetch_origin is False
        assert conveyed.reads_origin is False
        assert any("publish_branch b" in entry for entry in conveyed.withheld)
        assert any("fetch_origin" in entry for entry in conveyed.withheld)

    def test_deny_force_keeps_the_push_but_drops_force(self):
        conveyed = convey(
            NodeCapabilities(publish_branch=PublishBranchRequest("b", True)),
            CapabilityPolicy(allow_publish_force=False),
        )

        assert conveyed.publish_branch == PublishBranchRequest("b", False)
        assert conveyed.publish_force_withheld is True
        assert any("force" in entry for entry in conveyed.withheld)

    def test_an_undeclared_force_is_not_reported_as_withheld(self):
        conveyed = convey(
            NodeCapabilities(publish_branch=PublishBranchRequest("b", False)),
            CapabilityPolicy(allow_publish_force=False),
        )

        assert conveyed.publish_force_withheld is False
        assert conveyed.withheld == ()


class TestRefusalNamesNodeBranchRemoteAndReason:
    def test_an_undeclared_node_is_refused_naming_the_missing_declaration(self):
        conveyed = convey(None, CapabilityPolicy())

        message = origin_access_refusal("publish_node", _ORIGIN, None, conveyed)

        assert "publish_node" in message
        assert _ORIGIN in message
        assert "branch" in message
        assert "capabilities.publish_branch" in message
        assert "capabilities.fetch_origin" in message

    def test_a_policy_withheld_declaration_is_refused_naming_branch_and_policy(self):
        capabilities = NodeCapabilities(publish_branch=PublishBranchRequest("REQ-A-001", False))
        conveyed = convey(capabilities, CapabilityPolicy(allow_publish=False))

        message = origin_access_refusal("publish_node", _ORIGIN, capabilities, conveyed)

        assert "publish_node" in message
        assert "REQ-A-001" in message
        assert _ORIGIN in message
        assert NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR in message

    def test_a_granted_declaration_has_no_refusal(self):
        capabilities = NodeCapabilities(publish_branch=PublishBranchRequest("b", False))
        conveyed = convey(capabilities, CapabilityPolicy())

        assert origin_access_refusal("n", _ORIGIN, capabilities, conveyed) is None

    def test_a_fetch_only_grant_has_no_read_refusal(self):
        capabilities = NodeCapabilities(fetch_origin=True)
        conveyed = convey(capabilities, CapabilityPolicy())

        assert origin_access_refusal("n", _ORIGIN, capabilities, conveyed) is None


class TestBranchReferenceResolvesAtDispatch:
    def test_the_engine_resolves_the_reference_before_the_node_executes(self, tmp_path):

        workspace = tmp_path / "ws"
        workspace.mkdir()
        pipeline_path = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "publish": {
                        "type": "script",
                        "script": "true",
                        "capabilities": {
                            "publish_branch": {"branch": "${pipeline.target_branch}"},
                        },
                    }
                },
                variables={"target_branch": "REQ-RESOLVED-001"},
            ),
        )
        dispatched = []

        def capture(node, *_args, **_kwargs):
            dispatched.append(node)
            return ("out", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=capture):
            run_pipeline("test-pipeline", pipeline_path, workspace, h.make_store(workspace))

        assert dispatched[0].capabilities.publish_branch == PublishBranchRequest(
            "REQ-RESOLVED-001", False
        )

    def test_a_literal_branch_and_an_undeclared_node_are_returned_unchanged(self):

        literal = _parse_node(
            "n",
            {
                "type": "script",
                "script": "true",
                "capabilities": {"publish_branch": {"branch": "b"}},
            },
        )
        plain = _parse_node("p", {"type": "script", "script": "true"})

        assert _with_resolved_publish_branch(literal, lambda _: "x") is literal
        assert _with_resolved_publish_branch(plain, lambda _: "x") is plain

    def test_the_first_non_empty_alternative_wins_and_an_unresolvable_one_is_skipped(self):
        node = _parse_node(
            "n",
            {
                "type": "script",
                "script": "true",
                "capabilities": {
                    "publish_branch": {
                        "branch": ["${nodes.collision.TAG}", "${nodes.provision_local.TAG}"]
                    }
                },
            },
        )
        values = {"${nodes.collision.TAG}": "", "${nodes.provision_local.TAG}": "REQ-X-001"}

        resolved = _with_resolved_publish_branch(node, values.__getitem__)

        assert resolved.capabilities.publish_branch == PublishBranchRequest("REQ-X-001", False)

        values["${nodes.collision.TAG}"] = "REQ-X-001-renamed"
        renamed = _with_resolved_publish_branch(node, values.__getitem__)
        assert renamed.capabilities.publish_branch.branch == "REQ-X-001-renamed"

    def test_when_no_alternative_resolves_the_branch_is_left_empty_for_the_runner_to_refuse(self):
        node = _parse_node(
            "n",
            {
                "type": "script",
                "script": "true",
                "capabilities": {"publish_branch": {"branch": "${nodes.a.B}"}},
            },
        )

        def unresolvable(_expression):
            raise NodeExecutionError("cannot resolve")

        resolved = _with_resolved_publish_branch(node, unresolvable)

        assert resolved.capabilities.publish_branch.branch == ""

    def test_the_resolved_value_keeps_the_declared_force(self):

        node = _parse_node(
            "n",
            {
                "type": "script",
                "script": "true",
                "capabilities": {"publish_branch": {"branch": "${pipeline.b}", "force": True}},
            },
        )

        resolved = _with_resolved_publish_branch(node, lambda _: "  resolved  ")

        assert resolved.capabilities.publish_branch == PublishBranchRequest("resolved", True)


class TestGrantedCapabilitySummary:
    def test_a_script_node_lists_the_origin_access_it_holds(self, tmp_path, monkeypatch):

        monkeypatch.delenv(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, raising=False)

        publishing = granted_capability_summary(
            NodeType.SCRIPT,
            tmp_path,
            None,
            "p",
            node_capabilities=NodeCapabilities(publish_branch=PublishBranchRequest("b", False)),
        )
        fetching = granted_capability_summary(
            NodeType.SCRIPT,
            tmp_path,
            None,
            "p",
            node_capabilities=NodeCapabilities(fetch_origin=True),
        )

        assert publishing == ("publish_branch", "fetch_origin")
        assert fetching == ("fetch_origin",)

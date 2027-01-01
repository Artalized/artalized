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

"""Unit coverage for the pipeline-reference grammar and resolver (REQ-CLI-020).

Asserts AC-001 (the ``<pack>:<pipeline>`` grammar and its malformed-reference
rejections), AC-002 (a bare name resolves implicitly with no alias configured),
AC-003 (a cross-pack bare-name tie fails fast naming every contributor), AC-004
(user-owned precedence, and the qualified form still reaching a shadowed pack
pipeline), and AC-005 (alias resolution runs first and never chains).
"""

import pytest

from artalized_cli.pipeline_reference import (
    PipelineReferenceError,
    ResolutionLayer,
    parse_pipeline_reference,
    pipeline_origin,
    resolve_pipeline,
)


def _user_pipeline(name: str, pipeline_id: str) -> dict:
    return {
        "id": pipeline_id,
        "name": name,
        "pipeline_config": f".artalized/pipelines/{name}.yaml",
    }


def _pack_pipeline(pack: str, name: str, pipeline_id: str) -> dict:
    return {
        "id": pipeline_id,
        "name": name,
        "pipeline_config": f"{pack}:pipelines/{name}.yaml",
    }


class TestReferenceGrammar:
    """AC-001: the named reference contract, reusing the node-reference form."""

    def test_bare_reference_has_no_pack(self) -> None:
        assert parse_pipeline_reference("git-commit") == (None, "git-commit")

    def test_qualified_reference_splits_on_the_single_colon(self) -> None:
        assert parse_pipeline_reference("git-ops:git-commit") == (
            "git-ops",
            "git-commit",
        )

    @pytest.mark.parametrize(
        "reference",
        ["", "   ", ":git-commit", "git-ops:", "a:b:c", "::"],
    )
    def test_malformed_reference_is_rejected(self, reference: str) -> None:
        with pytest.raises(PipelineReferenceError) as excinfo:
            parse_pipeline_reference(reference)
        assert excinfo.value.code == "invalid_pipeline_reference"
        # The error names the expected form so the fix is obvious from the message.
        assert "'<pipeline>' or '<pack>:<pipeline>'" in str(excinfo.value)


class TestOriginClassification:
    """AC-004: ownership is derived from the already-returned config path."""

    def test_pack_path_is_owned_by_its_pack(self) -> None:
        origin = pipeline_origin("git-ops:pipelines/git-commit.yaml")
        assert origin.pack == "git-ops"
        assert origin.is_user_owned is False

    def test_project_pipelines_path_is_user_owned(self) -> None:
        origin = pipeline_origin(".artalized/pipelines/development.yaml")
        assert origin.pack is None
        assert origin.is_user_owned is True

    @pytest.mark.parametrize(
        "config_path",
        [
            "",
            ".artalized/packs/git-ops/nodes/git-commit.yaml",
            ".artalized/packs/git-ops/pipelines/nested/git-commit.yaml",
        ],
    )
    def test_unrecognised_pack_layout_is_user_owned(self, config_path: str) -> None:
        # Ownership is binary: anything not shaped like a `<pack>:<relative>`
        # pack address belongs to the project, so it never joins a pack tie --
        # including a workspace-relative path that merely sits under a pack's
        # own authored directory.
        assert pipeline_origin(config_path).pack is None


class TestBareNameResolution:
    """AC-002/AC-003/AC-004: implicit resolution, precedence, and ties."""

    def test_unique_pack_pipeline_resolves_without_an_alias(self) -> None:
        pipelines = [_pack_pipeline("git-ops", "git-commit", "pid-1")]

        resolved = resolve_pipeline("git-commit", pipelines, aliases={})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-1"
        assert resolved.layer is ResolutionLayer.PACK
        assert resolved.pack == "git-ops"
        assert resolved.canonical_reference == "git-ops:git-commit"
        assert resolved.layer_label == "pack git-ops"

    def test_user_owned_pipeline_wins_over_a_pack_pipeline(self) -> None:
        pipelines = [
            _pack_pipeline("git-ops", "deploy", "pid-pack"),
            _user_pipeline("deploy", "pid-user"),
        ]

        resolved = resolve_pipeline("deploy", pipelines, aliases={})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-user"
        assert resolved.layer is ResolutionLayer.USER_OWNED
        assert resolved.canonical_reference == "deploy"
        assert resolved.layer_label == "user-owned"

    def test_two_packs_shadowed_by_a_user_pipeline_are_not_ambiguous(self) -> None:
        # Precedence is single-directional: a user-owned pipeline settles the
        # tie rather than the tie defeating precedence.
        pipelines = [
            _pack_pipeline("alpha", "deploy", "pid-a"),
            _pack_pipeline("beta", "deploy", "pid-b"),
            _user_pipeline("deploy", "pid-user"),
        ]

        resolved = resolve_pipeline("deploy", pipelines, aliases={})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-user"

    def test_cross_pack_tie_fails_fast_naming_every_contributor(self) -> None:
        pipelines = [
            _pack_pipeline("beta", "deploy", "pid-b"),
            _pack_pipeline("alpha", "deploy", "pid-a"),
        ]

        with pytest.raises(PipelineReferenceError) as excinfo:
            resolve_pipeline("deploy", pipelines, aliases={})

        message = str(excinfo.value)
        assert excinfo.value.code == "ambiguous_pipeline_name"
        # Every contributing pack is named, with its qualified reference, in a
        # deterministic (sorted) order rather than registration order.
        assert "alpha:deploy" in message
        assert "beta:deploy" in message
        assert message.index("alpha:deploy") < message.index("beta:deploy")

    def test_unregistered_name_resolves_to_none(self) -> None:
        assert resolve_pipeline("missing", [_user_pipeline("dev", "p")], {}) is None


class TestQualifiedResolution:
    """AC-001/AC-004: a qualified reference addresses exactly one pipeline."""

    def test_qualified_reference_reaches_a_shadowed_pack_pipeline(self) -> None:
        pipelines = [
            _user_pipeline("deploy", "pid-user"),
            _pack_pipeline("git-ops", "deploy", "pid-pack"),
        ]

        resolved = resolve_pipeline("git-ops:deploy", pipelines, aliases={})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-pack"
        assert resolved.layer is ResolutionLayer.PACK

    def test_qualified_reference_ignores_another_packs_same_name(self) -> None:
        pipelines = [
            _pack_pipeline("alpha", "deploy", "pid-a"),
            _pack_pipeline("beta", "deploy", "pid-b"),
        ]

        resolved = resolve_pipeline("beta:deploy", pipelines, aliases={})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-b"

    def test_qualified_reference_to_an_uninstalled_pack_resolves_to_none(self) -> None:
        pipelines = [_pack_pipeline("alpha", "deploy", "pid-a")]

        assert resolve_pipeline("gamma:deploy", pipelines, aliases={}) is None

    def test_qualified_reference_never_matches_a_user_owned_pipeline(self) -> None:
        pipelines = [_user_pipeline("deploy", "pid-user")]

        assert resolve_pipeline("alpha:deploy", pipelines, aliases={}) is None


class TestAliasLayer:
    """AC-005: aliases resolve first, exactly once, and never chain."""

    def test_alias_to_a_qualified_reference_resolves_and_reports_the_layer(self) -> None:
        pipelines = [_pack_pipeline("git-ops", "git-commit", "pid-1")]

        resolved = resolve_pipeline("c", pipelines, aliases={"c": "git-ops:git-commit"})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-1"
        assert resolved.layer is ResolutionLayer.PROJECT_ALIAS
        assert resolved.layer_label == "project alias"
        # The canonical reference still discloses where the target lives.
        assert resolved.canonical_reference == "git-ops:git-commit"

    def test_alias_to_a_bare_name_resolves_through_the_bare_layer(self) -> None:
        pipelines = [_user_pipeline("hitl-dialogue", "pid-2")]

        resolved = resolve_pipeline("hitl", pipelines, aliases={"hitl": "hitl-dialogue"})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-2"
        assert resolved.layer is ResolutionLayer.PROJECT_ALIAS

    def test_alias_target_never_chains_to_another_alias(self) -> None:
        # `first` points at `second`, which is itself an alias. The target is
        # resolved exactly once, so `second` is looked up as a pipeline name --
        # not as an alias -- and nothing resolves.
        pipelines = [_user_pipeline("real-pipeline", "pid-3")]
        aliases = {"first": "second", "second": "real-pipeline"}

        assert resolve_pipeline("first", pipelines, aliases) is None
        # The second hop is still directly usable, proving the alias itself is
        # fine and only the chaining is refused.
        assert resolve_pipeline("second", pipelines, aliases) is not None

    def test_alias_wins_over_a_same_named_registered_pipeline(self) -> None:
        pipelines = [
            _user_pipeline("c", "pid-direct"),
            _pack_pipeline("git-ops", "git-commit", "pid-alias"),
        ]

        resolved = resolve_pipeline("c", pipelines, aliases={"c": "git-ops:git-commit"})

        assert resolved is not None
        assert resolved.pipeline_id == "pid-alias"

    def test_alias_to_an_ambiguous_bare_name_still_fails_fast(self) -> None:
        pipelines = [
            _pack_pipeline("alpha", "deploy", "pid-a"),
            _pack_pipeline("beta", "deploy", "pid-b"),
        ]

        with pytest.raises(PipelineReferenceError) as excinfo:
            resolve_pipeline("d", pipelines, aliases={"d": "deploy"})

        assert excinfo.value.code == "ambiguous_pipeline_name"

    def test_alias_to_a_malformed_reference_is_rejected(self) -> None:
        with pytest.raises(PipelineReferenceError) as excinfo:
            resolve_pipeline("d", [], aliases={"d": "a:b:c"})

        assert excinfo.value.code == "invalid_pipeline_reference"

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

"""The server's pack resolver mirrors the engine's, and CI proves it.

`server/artalized_server/pack_resolution.py` is a hand-kept copy of
`pipeline/artalized_pipeline/pack_resolution.py`: the two packages may not
import each other (REQ-SERVER-016), so the resolver is duplicated. A convention
enforced only by a docstring drifts -- and did, which is what made the server
report no first-party contracts or binding profiles while the engine resolved
both. These tests make the mirror mechanical: a public name added, removed or
re-signed on one side and not the other fails here.
"""

import ast
from pathlib import Path

import pytest

from artalized_pipeline import pack_resolution as engine_resolution
from artalized_server import pack_resolution as server_resolution

REPO_ROOT = Path(__file__).resolve().parents[2]
SERVER_MODULE_PATH = REPO_ROOT / "server" / "artalized_server" / "pack_resolution.py"
ENGINE_MODULE_PATH = REPO_ROOT / "pipeline" / "artalized_pipeline" / "pack_resolution.py"

# The only names allowed to exist on one side alone, each for a reason stated
# in that side's own module docstring. Anything else appearing on one side is
# drift.
# `recorded_generated_pack_scope` (and `RECORDED_PACK_ERRORS` below) bridge the engine's resolver
# and the server's, so they can exist only where both are importable: the server.
SERVER_ONLY_NAMES = frozenset(
    {"pipeline_yaml_path", "waiting_build_message", "recorded_generated_pack_scope"}
)
# `resolve_pack_revision` (REQ-PLATFORM-037 AC-005) is called only from the one
# place a node *attempt* is recorded -- `identity.py`'s `create_node_run`,
# called from `engine.py` -- which is engine-only; the server never creates a
# node run, only reads the rows the engine already wrote. See the function's
# docstring in the engine copy for the full reasoning.
# `resolve_prompt_file` bounds the file the engine itself reads for an agent's
# `prompt_file:` (REQ-PIPELINE-074); the server runs no node.
ENGINE_ONLY_NAMES = frozenset({"resolve_pack_revision", "resolve_prompt_file"})

# `platform_pack_source` is the one deliberately divergent body: the engine
# delegates to its own `platform_root` module, which lives in the other package.
# The bodies differ; the answers must not, which
# `TestTheDivergentBodyStillAgrees` asserts against the running installation.
DIVERGENT_BODIES = frozenset({"platform_pack_source"})

# Module-level names allowed to exist on one side alone. `PACK_SOURCE_DIRNAME`
# is assigned in the server copy but re-exported from `platform_root` in the
# engine copy -- a consequence of the `platform_pack_source` divergence above.
# The exported *value* is identical; only the assignment is one-sided.
SERVER_ONLY_ASSIGNMENTS = frozenset({"PACK_SOURCE_DIRNAME", "RECORDED_PACK_ERRORS"})
ENGINE_ONLY_ASSIGNMENTS: frozenset[str] = frozenset()

# `__all__` is compared by `test_both_copies_export_the_same_public_surface`
# against the server-only/engine-only *name* allowlists, so the raw value
# differs legitimately and is excluded from the value-equality check.
DIVERGENT_ASSIGNMENT_VALUES = frozenset({"__all__"})


def _public_functions(module_path: Path) -> dict[str, str]:
    """Return `{function name: signature source}` for a module's public functions.

    Parsed rather than imported so the engine copy is read without adding the
    pipeline package to the server test run's import path -- the very coupling
    the mirror exists to avoid.
    """
    tree = ast.parse(module_path.read_text())
    functions: dict[str, str] = {}
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef) or node.name.startswith("_"):
            continue
        functions[node.name] = (
            ast.unparse(node.args)
            + " -> "
            + (ast.unparse(node.returns) if node.returns is not None else "None")
        )
    return functions


def _classes(module_path: Path) -> dict[str, str]:
    """Return `{class name: full source}` for a module's public classes.

    Classes were outside the original parity check, which compared only
    function bodies -- so a mirrored dataclass such as
    `PipelineReferenceResolution` (its fields, their types, their defaults, and
    any method on it) could drift on one side with nothing failing.
    """
    tree = ast.parse(module_path.read_text())
    return {
        node.name: ast.unparse(node)
        for node in tree.body
        if isinstance(node, ast.ClassDef) and not node.name.startswith("_")
    }


def _module_assignments(module_path: Path) -> dict[str, str]:
    """Return `{name: assigned expression source}` for every module-level assignment.

    Private names included, deliberately: the search-order constant
    `_USER_OWNED_PIPELINE_NAMESPACES` and the address pattern `_PACK_ADDRESS_RE`
    are private by convention but are *behaviour* -- a reordered tuple resolves
    a nested pipeline reference to a different pack on one side than the other,
    with every public signature still matching.
    """
    tree = ast.parse(module_path.read_text())
    assignments: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    assignments[target.id] = ast.unparse(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            assignments[node.target.id] = "" if node.value is None else ast.unparse(node.value)
    return assignments


def _exported_names(module_path: Path) -> set[str]:
    """Return the names a module's `__all__` declares.

    `__all__` rather than the assignment list, because the engine copy re-exports
    `PACK_SOURCE_DIRNAME` from `platform_root` instead of assigning it -- the
    exported surface is what a consumer sees, and what has to match.
    """
    tree = ast.parse(module_path.read_text())
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "__all__":
                return set(ast.literal_eval(node.value))
    return set()


class TestTheMirrorHoldsMechanically:
    def test_both_copies_expose_the_same_public_functions(self) -> None:
        server = set(_public_functions(SERVER_MODULE_PATH))
        engine = set(_public_functions(ENGINE_MODULE_PATH))

        assert server - engine == SERVER_ONLY_NAMES
        assert engine - server == ENGINE_ONLY_NAMES

    def test_shared_functions_carry_identical_signatures(self) -> None:
        server = _public_functions(SERVER_MODULE_PATH)
        engine = _public_functions(ENGINE_MODULE_PATH)

        divergent = {
            name: (server[name], engine[name])
            for name in sorted(set(server) & set(engine))
            if server[name] != engine[name]
        }

        assert divergent == {}

    def test_shared_function_bodies_are_identical(self) -> None:
        """A matching signature over a diverged body is the failure that bit us."""
        server_tree = ast.parse(SERVER_MODULE_PATH.read_text())
        engine_tree = ast.parse(ENGINE_MODULE_PATH.read_text())
        server_bodies = {
            node.name: ast.unparse(node)
            for node in server_tree.body
            if isinstance(node, ast.FunctionDef) and not node.name.startswith("_")
        }
        engine_bodies = {
            node.name: ast.unparse(node)
            for node in engine_tree.body
            if isinstance(node, ast.FunctionDef) and not node.name.startswith("_")
        }

        divergent = sorted(
            name
            for name in set(server_bodies) & set(engine_bodies)
            if name not in DIVERGENT_BODIES and server_bodies[name] != engine_bodies[name]
        )

        assert divergent == []

    def test_both_copies_export_the_same_public_surface(self) -> None:
        server = _exported_names(SERVER_MODULE_PATH)
        engine = _exported_names(ENGINE_MODULE_PATH)

        assert server - engine == SERVER_ONLY_NAMES | {"RECORDED_PACK_ERRORS"}
        assert engine - server == ENGINE_ONLY_NAMES

    def test_both_copies_define_the_same_public_classes(self) -> None:
        server = set(_classes(SERVER_MODULE_PATH))
        engine = set(_classes(ENGINE_MODULE_PATH))

        assert server - engine == set()
        assert engine - server == set()

    def test_shared_class_bodies_are_identical(self) -> None:
        """A mirrored dataclass drifting a field, type or default is drift too."""
        server = _classes(SERVER_MODULE_PATH)
        engine = _classes(ENGINE_MODULE_PATH)

        divergent = sorted(
            name for name in set(server) & set(engine) if server[name] != engine[name]
        )

        assert divergent == []

    def test_both_copies_declare_the_same_module_level_names(self) -> None:
        server = set(_module_assignments(SERVER_MODULE_PATH))
        engine = set(_module_assignments(ENGINE_MODULE_PATH))

        assert server - engine == SERVER_ONLY_ASSIGNMENTS
        assert engine - server == ENGINE_ONLY_ASSIGNMENTS

    def test_shared_module_level_values_are_identical(self) -> None:
        """Private constants included: a reordered search order is a behaviour change."""
        server = _module_assignments(SERVER_MODULE_PATH)
        engine = _module_assignments(ENGINE_MODULE_PATH)

        divergent = sorted(
            name
            for name in set(server) & set(engine)
            if name not in DIVERGENT_ASSIGNMENT_VALUES and server[name] != engine[name]
        )

        assert divergent == []

    def test_every_public_function_is_exported(self) -> None:
        exported = set(server_resolution.__all__)
        defined = set(_public_functions(SERVER_MODULE_PATH))

        assert defined - exported == set()


class TestTheDivergentBodyStillAgrees:
    """`platform_pack_source` is excused from body parity, not from agreeing.

    It is the one function the AST checks above cannot police, so it is the one
    function that could diverge behaviourally with a green suite. These tests
    compare the two implementations' *answers* on the running installation
    instead of their source, which is the property that actually matters: the
    server resolving a first-party pack from a different directory than the
    engine subprocess it spawns is precisely the class of bug the mirror exists
    to prevent.
    """

    @pytest.mark.usefixtures("isolated_environment")
    def test_both_copies_resolve_the_same_platform_pack_source(self) -> None:
        assert server_resolution.platform_pack_source() == engine_resolution.platform_pack_source()

    def test_both_copies_honour_the_same_override(self, tmp_path, monkeypatch) -> None:
        override = tmp_path / "elsewhere" / "packs"
        override.mkdir(parents=True)
        monkeypatch.setenv(server_resolution.PACK_SOURCE_ENV_VAR, str(override))

        assert server_resolution.platform_pack_source() == override
        assert engine_resolution.platform_pack_source() == override

    def test_both_copies_reject_the_same_unusable_override(self, tmp_path, monkeypatch) -> None:
        """A configured path that is not a directory resolves to None on both sides."""
        monkeypatch.setenv(server_resolution.PACK_SOURCE_ENV_VAR, str(tmp_path / "does-not-exist"))

        assert server_resolution.platform_pack_source() is None
        assert engine_resolution.platform_pack_source() is None


@pytest.fixture
def pack_source(tmp_path, monkeypatch):
    """A platform pack source with one pack, wired through the env override."""
    source = tmp_path / "platform" / "packs"
    (source / "atlas" / "contracts").mkdir(parents=True)
    (source / "atlas" / "contracts" / "review.json").write_text("{}")
    (source / "atlas" / "bindings").mkdir(parents=True)
    (source / "atlas" / "bindings" / "chat.default.binding.yaml").write_text("{}")
    (source / "_authoring").mkdir(parents=True)
    monkeypatch.setenv(server_resolution.PACK_SOURCE_ENV_VAR, str(source))
    return source


class TestLayeredWorkspaceArtifacts:
    """REQ-PLATFORM-046: `resolve_workspace_artifact` is the flat operator
    override layer only -- a pack-qualified reference resolves through
    `resolve_pack_file` against the pack's own directory instead.
    """

    def test_a_pack_scoped_artifact_resolves_through_the_pack_directly(
        self, tmp_path, pack_source
    ) -> None:
        workspace = tmp_path / "ws"
        workspace.mkdir()

        resolved = server_resolution.resolve_pack_file(
            workspace, "atlas", "contracts", "review.json"
        )

        assert resolved == pack_source / "atlas" / "contracts" / "review.json"

    def test_a_bare_reference_has_no_first_party_fallback(self, tmp_path, pack_source) -> None:
        """AC-005: no ownership record means no implicit first-party fallback."""
        workspace = tmp_path / "ws"
        workspace.mkdir()

        resolved = server_resolution.resolve_workspace_artifact(
            workspace, "contracts", "review.json"
        )

        assert resolved is None

    def test_a_workspace_override_resolves_regardless_of_any_pack(
        self, tmp_path, pack_source
    ) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized" / "contracts").mkdir(parents=True)
        override = workspace / ".artalized" / "contracts" / "review.json"
        override.write_text('{"description": "local"}')

        resolved = server_resolution.resolve_workspace_artifact(
            workspace, "contracts", "review.json"
        )

        assert resolved == override

    def test_listing_reads_only_the_flat_override_layer(self, tmp_path, pack_source) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized" / "contracts").mkdir(parents=True)
        (workspace / ".artalized" / "contracts" / "review.json").write_text("{}")
        (workspace / ".artalized" / "contracts" / "local.json").write_text("{}")

        assert server_resolution.list_workspace_artifacts(workspace, "contracts") == [
            "local.json",
            "review.json",
        ]

    def test_authoring_directories_are_not_packs(self, tmp_path, pack_source) -> None:
        assert server_resolution.first_party_pack_names() == ["atlas"]

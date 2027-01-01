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

"""Coverage for the demo reference table in `demo/scripts/pipeline_names.py`.

The demo helper is the AC-007 surface documented in `doc/demo.md`, so the table
it prints is part of the shipped contract. It lives outside the installed CLI
package but imports `artalized_cli.pipeline_reference`, so it is exercised here
where the resolver contract it renders is already under test.
"""

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "pipeline_names.py"


def _load_demo_module() -> ModuleType:
    """Import the demo script by path; `demo/` is not an installed package."""
    spec = importlib.util.spec_from_file_location("demo_pipeline_names", _SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_demo = _load_demo_module()


def _user_pipeline(name: str) -> dict:
    return {
        "id": f"id-{name}",
        "name": name,
        "pipeline_config": f".artalized/pipelines/{name}.yaml",
    }


def _pack_pipeline(pack: str, name: str) -> dict:
    return {
        "id": f"id-{pack}-{name}",
        "name": name,
        "pipeline_config": f"{pack}:pipelines/{name}.yaml",
    }


def test_user_owned_alias_is_listed_once() -> None:
    """A user-owned pipeline's bare and qualified references are the same token."""
    lines = _demo._reference_table_lines(
        [_user_pipeline("hitl-dialogue")], {"hitl": "hitl-dialogue"}
    )

    assert lines[1].split("  ")[-1] == "hitl"


def test_pack_alias_is_listed_once_for_either_target_form() -> None:
    """Aliasing the bare and the qualified form of one pack pipeline lists both."""
    lines = _demo._reference_table_lines(
        [_pack_pipeline("sample-pack", "git-commit")],
        {"c": "sample-pack:git-commit", "gc": "git-commit"},
    )

    assert lines[1].split("  ")[-1] == "c, gc"


def test_pipeline_with_no_alias_renders_a_placeholder() -> None:
    lines = _demo._reference_table_lines([_user_pipeline("development")], {})

    assert lines[1].split("  ")[-1] == "-"


def test_rows_are_ordered_by_the_rendered_reference() -> None:
    """Sorting by the bare name would put `hitl-dialogue` after the pack rows."""
    lines = _demo._reference_table_lines(
        [
            _pack_pipeline("sample-pack", "git-commit"),
            _pack_pipeline("reference", "example-script"),
            _user_pipeline("hitl-dialogue"),
            _user_pipeline("development"),
        ],
        {},
    )

    assert [line.split("  ")[0] for line in lines[1:]] == [
        "development",
        "hitl-dialogue",
        "reference:example-script",
        "sample-pack:git-commit",
    ]


def test_columns_are_wide_enough_for_the_longest_value() -> None:
    """`pack sample-pack` overflows the OWNER header, so every column shifts."""
    lines = _demo._reference_table_lines(
        [
            _pack_pipeline("sample-pack", "git-commit"),
            _user_pipeline("development"),
        ],
        {"c": "sample-pack:git-commit"},
    )

    alias_column = lines[0].index("ALIASES")
    assert lines[1].startswith("development".ljust(len("sample-pack:git-commit")))
    assert lines[1][alias_column:] == "-"
    assert lines[2][alias_column:] == "c"


def test_empty_workspace_still_renders_the_header() -> None:
    assert _demo._reference_table_lines([], {}) == ["REFERENCE  OWNER  ALIASES"]


def test_alias_to_an_ambiguous_bare_name_is_listed_on_no_row() -> None:
    """AC-003: `ai d` errors, so `d` addresses neither colliding pipeline."""
    pipelines = [
        _pack_pipeline("alpha", "deploy"),
        _pack_pipeline("beta", "deploy"),
    ]

    lines = _demo._reference_table_lines(pipelines, {"d": "deploy"})

    alias_column = lines[0].index("ALIASES")
    assert [line[alias_column:] for line in lines[1:]] == ["-", "-"]
    assert _demo._unresolved_alias_lines(pipelines, {"d": "deploy"}) == [
        ("note: alias 'd' -> 'deploy' addresses no pipeline (ambiguous_pipeline_name)")
    ]


def test_alias_to_a_shadowed_bare_name_is_listed_only_on_the_winner() -> None:
    """AC-004: `ai c` reaches the user-owned pipeline, not the shadowed pack."""
    pipelines = [
        _user_pipeline("git-commit"),
        _pack_pipeline("sample-pack", "git-commit"),
    ]

    lines = _demo._reference_table_lines(pipelines, {"c": "git-commit"})

    assert [line.split("  ")[0] for line in lines[1:]] == [
        "git-commit",
        "sample-pack:git-commit",
    ]
    alias_column = lines[0].index("ALIASES")
    assert [line[alias_column:] for line in lines[1:]] == ["c", "-"]


def test_alias_to_an_unregistered_target_is_reported_as_a_note() -> None:
    pipelines = [_user_pipeline("development")]
    aliases = {"x": "missing"}

    assert _demo._reference_table_lines(pipelines, aliases)[1].split("  ")[-1] == "-"
    assert _demo._unresolved_alias_lines(pipelines, aliases) == [
        "note: alias 'x' -> 'missing' addresses no pipeline (pipeline_not_found)"
    ]

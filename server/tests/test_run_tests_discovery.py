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

"""Unit tests for the multi-root scenario discovery in ``demo/run_tests.py``.

Covers REQ-PIPELINE-045 AC-001 (configurable multi-root discovery, no hard-coded
absolute paths) and AC-004 (existing demo directory-name inference preserved).

These live in the server test suite — the e2e runner (``demo/run_tests.py``) is the
server-API e2e harness (REQ-PIPELINE-044) and is executed via the server venv by
``demo/run-tests.sh`` (``cd server && uv run python ../demo/run_tests.py``), so its
discovery logic is unit-tested alongside the server. They are collected by the
canonical ``cd server && uv run pytest`` (``testpaths = ["tests"]``).
"""

import sys
from pathlib import Path

import pytest
import yaml

# run_tests.py lives at <repo_root>/demo and is not part of any installed package.
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(_REPO_ROOT / "demo"))

import run_tests as rt  # noqa: E402

_NESTED = rt.ScenarioRoot(Path("demo") / "pipelines", "nested")
_FLAT = rt.ScenarioRoot(Path("packs") / "reference" / "tests", "flat")
_ROOTS = (_NESTED, _FLAT)


def _write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


def _make_demo_scenario(repo: Path, pipeline: str, name: str, extra: dict | None = None) -> Path:
    p = repo / "demo" / "pipelines" / pipeline / "tests" / f"{name}.yaml"
    _write(p, {"name": name, "steps": [], **(extra or {})})
    return p


def _make_pack_scenario(repo: Path, name: str, extra: dict | None = None) -> Path:
    p = repo / "packs" / "reference" / "tests" / f"{name}.yaml"
    _write(p, {"name": name, "steps": [], **(extra or {})})
    return p


def test_default_roots_are_repo_relative() -> None:
    # AC-001: discovery introduces no hard-coded absolute paths.
    assert rt._DEFAULT_SCENARIO_ROOTS  # non-empty
    for root in rt._DEFAULT_SCENARIO_ROOTS:
        assert not root.relative_path.is_absolute()


def test_nested_demo_inference_unchanged(tmp_path: Path) -> None:
    # AC-004: a demo scenario with no `pipeline:` field binds via its directory name.
    _make_demo_scenario(tmp_path, "development", "happy_path")
    scenarios = rt._discover_scenarios(tmp_path, None, roots=_ROOTS)
    assert len(scenarios) == 1
    s = scenarios[0]
    assert s.pipeline_config == ".artalized/pipelines/development.yaml"
    assert s.label == "development"


def test_flat_pack_binds_via_pipeline_field(tmp_path: Path) -> None:
    # AC-001: a pack scenario binds to the config named by its `pipeline:` field,
    # even when the filename differs from the registered config (id != filename).
    cfg = ".artalized/packs/reference/pipelines/example-conditional-watchdog.yaml"
    _make_pack_scenario(tmp_path, "example-conditional-watchdog", {"pipeline": cfg})
    scenarios = rt._discover_scenarios(tmp_path, None, roots=_ROOTS)
    assert len(scenarios) == 1
    assert scenarios[0].pipeline_config == cfg
    assert scenarios[0].label == "example-conditional-watchdog"


def test_flat_missing_pipeline_field_raises(tmp_path: Path) -> None:
    _make_pack_scenario(tmp_path, "broken")  # no `pipeline:` field
    with pytest.raises(RuntimeError, match="omits the required 'pipeline:' field"):
        rt._discover_scenarios(tmp_path, None, roots=_ROOTS)


def test_nested_explicit_field_overrides_inference(tmp_path: Path) -> None:
    cfg = ".artalized/pipelines/custom-target.yaml"
    _make_demo_scenario(tmp_path, "development", "happy_path", {"pipeline": cfg})
    scenarios = rt._discover_scenarios(tmp_path, None, roots=_ROOTS)
    assert scenarios[0].pipeline_config == cfg


def test_combined_discovery_sorted(tmp_path: Path) -> None:
    _make_demo_scenario(tmp_path, "development", "happy_path")
    _make_demo_scenario(tmp_path, "development", "review_reject")
    _make_pack_scenario(
        tmp_path,
        "example-start",
        {"pipeline": ".artalized/packs/reference/pipelines/example-start.yaml"},
    )
    _make_pack_scenario(
        tmp_path,
        "example-merge",
        {"pipeline": ".artalized/packs/reference/pipelines/example-merge.yaml"},
    )
    scenarios = rt._discover_scenarios(tmp_path, None, roots=_ROOTS)
    assert len(scenarios) == 4
    # Sorted by (pipeline_config, filename): pack configs sort before demo configs.
    configs = [s.pipeline_config for s in scenarios]
    assert configs == sorted(configs)
    assert configs[0] == ".artalized/packs/reference/pipelines/example-merge.yaml"
    assert configs[-1] == ".artalized/pipelines/development.yaml"


def test_scenario_filter_matches_filename_stem(tmp_path: Path) -> None:
    _make_demo_scenario(tmp_path, "development", "happy_path")
    _make_pack_scenario(
        tmp_path,
        "example-start",
        {"pipeline": ".artalized/packs/reference/pipelines/example-start.yaml"},
    )
    scenarios = rt._discover_scenarios(tmp_path, "example-start", roots=_ROOTS)
    assert len(scenarios) == 1
    assert scenarios[0].path.stem == "example-start"


def test_missing_roots_are_skipped(tmp_path: Path) -> None:
    # Neither root exists under an empty repo — discovery returns nothing, no error.
    assert rt._discover_scenarios(tmp_path, None, roots=_ROOTS) == []


def test_unknown_layout_raises(tmp_path: Path) -> None:
    (tmp_path / "weird").mkdir()
    bad = (rt.ScenarioRoot(Path("weird"), "sideways"),)
    with pytest.raises(RuntimeError, match="Unknown scenario root layout"):
        rt._discover_scenarios(tmp_path, None, roots=bad)

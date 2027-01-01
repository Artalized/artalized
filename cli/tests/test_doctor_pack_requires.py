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

"""``artalized doctor`` reports a pack whose declared platform features the platform lacks."""

import json
from pathlib import Path

import pytest

from artalized_cli.commands.doctor import _check_pack_requires
from artalized_pipeline.platform_features import unsupported_features_message


@pytest.fixture
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    root = tmp_path / "workspace"
    (root / ".artalized").mkdir(parents=True)
    return root


def _write_pack(workspace: Path, name: str, manifest: dict) -> None:
    pack_dir = workspace / ".artalized" / "packs" / name
    (pack_dir / "pipelines").mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(json.dumps({"name": name, **manifest}))


def _own(results, *names):
    return [result for result in results if any(f"'{name}'" in result.detail for name in names)]


def _tree(root: Path) -> dict[str, bytes]:
    return {str(path): path.read_bytes() for path in sorted(root.rglob("*")) if path.is_file()}


def test_supported_pack_passes_and_a_pack_without_requires_has_no_line(workspace):
    _write_pack(workspace, "good", {"requires": ["edge_input.required"]})
    _write_pack(workspace, "plain", {})
    results = _own(_check_pack_requires(workspace), "good", "plain")
    assert [(result.name, result.passed) for result in results] == [("pack-requires", True)]
    assert "good" in results[0].detail


def test_missing_features_fail_with_the_shared_refusal_message(workspace):
    _write_pack(workspace, "late", {"generator": {"requires": ["future.one", "future.two"]}})
    before = _tree(workspace)
    results = _own(_check_pack_requires(workspace), "late")
    assert [result.passed for result in results] == [False]
    assert results[0].detail == unsupported_features_message(
        "Pack 'late'", ["future.one", "future.two"]
    )
    assert _tree(workspace) == before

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

"""Resolves committed `*.stub-coverage.json` test-input paths (REQ-EXTENSION-031).

These artifacts are pure test inputs -- nothing outside the generator and
the tests that consume them ever reads one -- so they live under this test
tree, not inside an installable pack directory or `demo/pipelines/`. This
module is the single resolver both consuming tests use, rooted at
`pipeline/tests/stub_coverage_artifacts/`.
"""

from pathlib import Path

_ARTIFACTS_ROOT = Path(__file__).resolve().parent / "stub_coverage_artifacts"


def pack_artifact_path(pack: str, stem: str) -> Path:
    """Return the committed artifact path for a shipped pack pipeline."""
    return _ARTIFACTS_ROOT / "packs" / pack / f"{stem}.stub-coverage.json"


def demo_artifact_path(rel_path: Path) -> Path:
    """Return the committed artifact path for a demo scenario pipeline.

    ``rel_path`` is the pipeline's path relative to `demo/pipelines/`
    (typically with a `.yaml`/`.yml` suffix); the artifact sits alongside it
    with the same stem under `.../demo/`.
    """
    return _ARTIFACTS_ROOT / "demo" / rel_path.parent / f"{rel_path.stem}.stub-coverage.json"

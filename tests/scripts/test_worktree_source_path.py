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

"""REQ-PIPELINE-120 bug-002: a live demo run must execute this checkout's engine.

A worktree's `.venv` can be editable-installed from another checkout, so the
`artalized-engine` subprocess the demo server spawns imported that checkout's
engine and a live run of `example-project-overlay` recorded no applied overlay
although the checkout's own engine does. `demo/launch.sh` now pins PYTHONPATH to
this checkout's package source roots.
"""

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
HELPER = REPO_ROOT / "demo" / "scripts" / "worktree_source_path.py"
LAUNCH_SCRIPT = REPO_ROOT / "demo" / "launch.sh"


def _helper_path(repo_root: Path, inherited: str = "") -> str:
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    if inherited:
        environment["PYTHONPATH"] = inherited
    completed = subprocess.run(
        [sys.executable, str(HELPER), str(repo_root)],
        capture_output=True,
        text=True,
        check=True,
        env=environment,
    )
    return completed.stdout.strip()


def test_every_package_source_root_of_the_checkout_is_listed_first(tmp_path):
    for name in ("pipeline", "server", "cli", "mock"):
        (tmp_path / name).mkdir()

    entries = _helper_path(tmp_path, inherited="/elsewhere").split(os.pathsep)

    assert entries == [str(tmp_path / name) for name in ("pipeline", "server", "cli", "mock")] + [
        "/elsewhere"
    ]


def test_a_package_directory_the_checkout_lacks_is_not_listed(tmp_path):
    (tmp_path / "pipeline").mkdir()

    assert _helper_path(tmp_path) == str(tmp_path / "pipeline")


def test_the_engine_package_resolves_to_the_checkout_whatever_the_venv_points_at(tmp_path):
    """Run from a neutral directory, as the engine subprocess is, with the helper's path."""
    elsewhere = tmp_path / "other-checkout" / "artalized_pipeline"
    elsewhere.mkdir(parents=True)
    (elsewhere / "__init__.py").write_text("")
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    environment["PYTHONPATH"] = _helper_path(REPO_ROOT, inherited=str(elsewhere.parent))

    completed = subprocess.run(
        [sys.executable, "-c", "import artalized_pipeline; print(artalized_pipeline.__file__)"],
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
        env=environment,
    )

    assert Path(completed.stdout.strip()).is_relative_to(REPO_ROOT / "pipeline")


def test_launch_script_starts_the_server_with_the_checkout_source_path():
    script = LAUNCH_SCRIPT.read_text()

    assert 'PYTHONPATH="$(python3 "${REPO_ROOT}/demo/scripts/worktree_source_path.py"' in script

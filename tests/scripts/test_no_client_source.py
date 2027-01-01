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

"""REQ-PLATFORM-080 AC-001: the platform repository holds no Flutter client.

The client lives in its own repository. Nothing here may reintroduce the ``ui`` directory, Dart
or Flutter source, or a document, script, test or workflow naming a path under that directory.
Requirement records and the framework-managed ``.acme/`` tree are history and tooling, not
part of the published platform, so the reference search skips them.
"""

import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
# The sample project the reusable CI workflows are exercised on: a Flutter fixture, not the client.
_SAMPLE_EXCLUDE = ":!ci-workflows/samples"
# Recorded benchmark runs are history: they quote instructions as they read at the time.
_SEARCH_EXCLUDES = (":!requirements", ":!.acme", ":!tests/benchmarks/implement_probe/runs")


def _git(*arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(_REPO_ROOT), *arguments], capture_output=True, text=True, check=False
    )


def test_there_is_no_ui_directory():
    assert not (_REPO_ROOT / "ui").exists()


def test_no_dart_or_flutter_source_is_tracked():
    tracked = _git(
        "ls-files", "--", "*.dart", "pubspec.yaml", "*/pubspec.yaml", "pubspec.lock", _SAMPLE_EXCLUDE
    ).stdout.split()
    assert tracked == []


def test_nothing_refers_to_a_path_under_ui():
    result = _git("grep", "-n", "-I", "-E", r"\bui/", "--", *_SEARCH_EXCLUDES)
    # git grep exits 1 when nothing matches, 0 with matches, anything else on error.
    assert result.returncode == 1, f"references to client source paths:\n{result.stdout}{result.stderr}"

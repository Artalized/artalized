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

"""Unit tests for scripts/check-conflict-markers.py."""

import importlib.util
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "check-conflict-markers.py"

_spec = importlib.util.spec_from_file_location("check_conflict_markers", _SCRIPT)
check_conflict_markers = importlib.util.module_from_spec(_spec)
sys.modules["check_conflict_markers"] = check_conflict_markers
_spec.loader.exec_module(check_conflict_markers)

_LT7 = "<" * 7
_EQ7 = "=" * 7
_GT7 = ">" * 7


def _init_repo(tmp_path: Path) -> Path:
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    return tmp_path


def _track(repo: Path, relative_path: str, content: str) -> None:
    path = repo / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    subprocess.run(["git", "add", relative_path], cwd=repo, check=True)


def test_clean_repo_exits_zero(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "a.txt", "hello\nworld\n")

    exit_code = check_conflict_markers.main(["--root", str(repo)])

    assert exit_code == 0
    assert "No conflict markers found" in capsys.readouterr().out


def test_each_marker_type_is_detected_with_path_and_line(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "b.txt", f"line one\n{_LT7} HEAD\nmine\n{_EQ7}\ntheirs\n{_GT7} branch\n")

    exit_code = check_conflict_markers.main(["--root", str(repo)])
    out = capsys.readouterr().out

    assert exit_code == 1
    assert f"b.txt:2: conflict marker '{_LT7}'" in out
    assert f"b.txt:4: conflict marker '{_EQ7}'" in out
    assert f"b.txt:6: conflict marker '{_GT7}'" in out
    assert "3 conflict marker(s) found in 1 file(s)" in out


def test_untracked_file_with_markers_is_ignored(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "clean.txt", "ok\n")
    (repo / "untracked.txt").write_text(f"{_LT7} HEAD\n", encoding="utf-8")

    exit_code = check_conflict_markers.main(["--root", str(repo)])

    assert exit_code == 0
    assert "No conflict markers found" in capsys.readouterr().out


def test_non_matching_marker_shapes_are_not_flagged(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "c.txt", f"x {_LT7} y\n{_EQ7}=\n")

    exit_code = check_conflict_markers.main(["--root", str(repo)])

    assert exit_code == 0
    assert "No conflict markers found" in capsys.readouterr().out


def test_binary_file_with_marker_like_bytes_is_skipped(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    binary_path = repo / "d.bin"
    binary_path.write_bytes(f"{_LT7} HEAD\n".encode("utf-8") + b"\x00\x01")
    subprocess.run(["git", "add", "d.bin"], cwd=repo, check=True)

    exit_code = check_conflict_markers.main(["--root", str(repo)])

    assert exit_code == 0
    assert "No conflict markers found" in capsys.readouterr().out


def test_cli_entrypoint_via_subprocess(tmp_path):
    repo = _init_repo(tmp_path)
    _track(repo, "e.txt", f"{_LT7} HEAD\n")

    result = subprocess.run(
        [sys.executable, str(_SCRIPT), "--root", str(repo)],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1
    assert "e.txt:1: conflict marker" in result.stdout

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

"""Unit tests for scripts/check-markdown-links.py."""

import importlib.util
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "check-markdown-links.py"

_spec = importlib.util.spec_from_file_location("check_markdown_links", _SCRIPT)
check_markdown_links = importlib.util.module_from_spec(_spec)
sys.modules["check_markdown_links"] = check_markdown_links
_spec.loader.exec_module(check_markdown_links)


def _init_repo(tmp_path: Path) -> Path:
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    return tmp_path


def _track(repo: Path, relative_path: str, content: str = "x\n") -> None:
    path = repo / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    subprocess.run(["git", "add", relative_path], cwd=repo, check=True)


def test_valid_relative_link_passes(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "doc/target.md")
    _track(repo, "README.md", "[t](doc/target.md#section)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 0
    assert "No broken" in capsys.readouterr().out


def test_missing_target_fails_with_file_and_line(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "README.md", "intro\n[gone](doc/missing.md)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 1
    assert "BROKEN: README.md:2 -> doc/missing.md" in capsys.readouterr().out


def test_link_into_untracked_directory_fails(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    (repo / "requirements").mkdir()
    (repo / "requirements" / "a.md").write_text("x\n")
    _track(repo, "README.md", "[r](requirements/a.md)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 1
    assert "requirements/a.md" in capsys.readouterr().out


def test_directory_with_tracked_files_resolves(tmp_path):
    repo = _init_repo(tmp_path)
    _track(repo, "packs/one/manifest.json")
    _track(repo, "README.md", "[p](packs/one/)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 0


def test_external_urls_and_anchors_are_ignored(tmp_path):
    repo = _init_repo(tmp_path)
    _track(repo, "README.md", "[a](https://example.com/x) [b](#top) [c](mailto:a@b.c)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 0


def test_links_inside_code_are_ignored(tmp_path):
    repo = _init_repo(tmp_path)
    _track(repo, "README.md", "`[a](nope.md)`\n```\n[b](nope.md)\n```\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 0


def test_treat_absent_marks_a_tracked_target_broken(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "packs/old/readme.md")
    _track(repo, "README.md", "[o](packs/old/readme.md)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 0
    assert check_markdown_links.main(["--root", str(repo), "--treat-absent", "packs/old/"]) == 1
    assert "packs/old/readme.md" in capsys.readouterr().out


def test_root_relative_and_parent_links_resolve(tmp_path):
    repo = _init_repo(tmp_path)
    _track(repo, "doc/a.md", "[up](../README.md) [root](/doc/b.md)\n")
    _track(repo, "doc/b.md")
    _track(repo, "README.md")

    assert check_markdown_links.main(["--root", str(repo)]) == 0


def test_only_delivered_criterion_lines_under_requirements_are_skipped(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    content = (
        "- [x] [outside the criteria section](gone.md)\n"
        "## Acceptance Criteria\n"
        "- [x] [checked](gone.md)\n"
        "- [-] [superseded](gone.md)\n"
        "- [ ] [open](gone.md)\n"
        "## Open Questions\n"
        "- [x] [answered question](gone.md)\n"
        "## Amendments\n"
        "- [x] [amended and checked](gone.md)\n"
    )
    _track(repo, "requirements/ci/REQ-CI-001.md", content)
    _track(repo, "doc/checklist.md", "## Acceptance Criteria\n- [x] [checked](gone.md)\n")

    assert check_markdown_links.main(["--root", str(repo)]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "BROKEN: doc/checklist.md:2 -> gone.md",
        "BROKEN: requirements/ci/REQ-CI-001.md:1 -> gone.md",
        "BROKEN: requirements/ci/REQ-CI-001.md:5 -> gone.md",
        "BROKEN: requirements/ci/REQ-CI-001.md:7 -> gone.md",
    ]


def test_symbolic_link_and_placeholder_are_skipped_but_the_linked_file_is_checked(tmp_path, capsys):
    repo = _init_repo(tmp_path)
    _track(repo, "requirements/platform/REQ-X-001.md", "[p](../prd.md)\n[gone](../missing.md)\n")
    _track(repo, "requirements/prd.md")
    _track(repo, "work/feedback.md", "[finding](review/<category>-<NNN>.md)\n")
    (repo / "work/spec.md").symlink_to("../requirements/platform/REQ-X-001.md")
    subprocess.run(["git", "add", "work"], cwd=repo, check=True)

    assert check_markdown_links.main(["--root", str(repo)]) == 1
    broken = [line for line in capsys.readouterr().out.splitlines() if line.startswith("BROKEN")]
    assert broken == ["BROKEN: requirements/platform/REQ-X-001.md:2 -> ../missing.md"]

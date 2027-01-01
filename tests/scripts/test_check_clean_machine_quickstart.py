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

"""Tests for scripts/check-clean-machine-quickstart.py (REQ-PLATFORM-076 AC-005).

No docker is started: these tests cover block extraction, the verbatim embedding of the block
in the container driver, the docker argv (no checkout mounted, index and userns options), index
URL validation, the image recipe, and the loopback index staged from built artifacts the way the
release dry run serves it (docker calls are recorded, not run).
"""

import importlib.util
import io
import os
import re
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "check-clean-machine-quickstart.py"
_README = _REPO_ROOT / "README.md"

_spec = importlib.util.spec_from_file_location("check_clean_machine_quickstart", _SCRIPT)
quickstart = importlib.util.module_from_spec(_spec)
sys.modules["check_clean_machine_quickstart"] = quickstart
_spec.loader.exec_module(quickstart)

_FIXTURE_README = """# Project

## Overview

```bash
echo before-quick-start
```

## Quick start

### Install

Some words.

```text
not a shell block
```

```bash
# a comment with 'quotes' and $VARIABLES
echo   "spaced   out"
false || true
```

```bash
echo second-install-block
```

### Try it: review your latest change

```bash
echo first-run
```

## Later

```bash
echo after-quick-start
```
"""


def test_extracts_the_block_from_the_real_readme():
    block = quickstart.extract_quickstart_block(_README.read_text(encoding="utf-8"))

    assert block.strip()
    assert "uv tool install artalized" in block
    assert "ai --register artalized:review-changes" in block
    assert "releases/download/v" not in block


def test_extracts_the_first_shell_block_of_each_quick_start_part_in_order():
    block = quickstart.extract_quickstart_block(_FIXTURE_README)

    assert "spaced   out" in block
    assert block.endswith("false || true\necho first-run\n")
    assert "second-install-block" not in block
    assert "before-quick-start" not in block
    assert "after-quick-start" not in block
    assert "not a shell block" not in block


def test_missing_block_is_a_clear_error():
    readme = "# Project\n\n### Install\n\nNo block here.\n\n## Later\n\n```bash\necho later\n```\n"

    with pytest.raises(quickstart.QuickstartError, match="Install"):
        quickstart.extract_quickstart_block(readme)


def test_missing_heading_is_a_clear_error():
    with pytest.raises(quickstart.QuickstartError, match="Install"):
        quickstart.extract_quickstart_block("# Project\n\n```bash\necho hi\n```\n")


def test_block_is_embedded_byte_for_byte():
    block = quickstart.extract_quickstart_block(_FIXTURE_README)

    script = quickstart.container_script(block)

    assert block in script
    assert "git init" in script
    assert "bash -ex" in script
    assert "clean-machine check FAILED at:" in script


def test_driver_leaves_the_repository_without_changes(tmp_path):
    script = quickstart.container_script("git status --porcelain --untracked-files=all\n")

    completed = subprocess.run(
        ["bash"],
        input=script,
        text=True,
        capture_output=True,
        env={**os.environ, "TMPDIR": str(tmp_path)},
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == ""


def test_driver_commits_a_file_the_quick_start_can_review(tmp_path):
    completed = subprocess.run(
        ["bash"],
        input=quickstart.container_script("git show --stat --format= HEAD\n"),
        text=True,
        capture_output=True,
        env={**os.environ, "TMPDIR": str(tmp_path)},
    )

    assert completed.returncode == 0, completed.stderr
    assert "pricing.py" in completed.stdout


def test_driver_uses_a_heredoc_delimiter_the_block_cannot_contain():
    block = "cat <<'ARTALIZED_QUICKSTART_BLOCK'\nhi\nARTALIZED_QUICKSTART_BLOCK\n"

    script = quickstart.container_script(block)

    assert block in script
    delimiter = re.search(r"<<'(\w+)'\n", script).group(1)
    assert delimiter not in block


def test_driver_script_is_valid_bash():
    block = quickstart.extract_quickstart_block(_FIXTURE_README)

    completed = subprocess.run(
        ["bash", "-n"], input=quickstart.container_script(block), text=True, capture_output=True
    )

    assert completed.returncode == 0, completed.stderr


def test_driver_names_the_failing_command(tmp_path):
    block = "echo first\nfalse-command-that-does-not-exist --flag\necho never\n"
    script = quickstart.container_script(block)

    completed = subprocess.run(
        ["bash", "-c", script],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        env={"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "TMPDIR": str(tmp_path)},
    )

    assert completed.returncode != 0
    assert "clean-machine check FAILED at: false-command-that-does-not-exist --flag" in (
        completed.stdout + completed.stderr
    )
    assert "never" not in completed.stdout


def test_docker_argv_mounts_nothing_from_the_checkout():
    argv = quickstart.docker_argv("img", None, None)

    assert argv[:4] == ["docker", "run", "--rm", "-i"]
    assert not {"-v", "--volume", "--mount"} & set(argv)
    assert not any(token.startswith(("--volume=", "--mount=", "-v=")) for token in argv)


def test_docker_argv_points_uv_at_the_index_and_carries_userns_options():
    argv = quickstart.docker_argv("img", "https://example.org/simple/")

    assert "UV_INDEX=https://example.org/simple/" in argv
    assert "seccomp=unconfined" in argv
    assert "apparmor=unconfined" in argv
    assert "systempaths=unconfined" in argv
    assert argv[-2:] == ["img", "bash"]


def test_docker_argv_omits_unset_index_and_network():
    argv = quickstart.docker_argv("img", None)

    assert not any(token.startswith("UV_INDEX") for token in argv)
    assert "--network" not in argv


def test_loopback_mode_joins_the_index_server_namespace_and_mounts_nothing():
    argv = quickstart.docker_argv("img", quickstart.LOOPBACK_INDEX_URL, "container:index-server")

    assert argv[argv.index("--network") + 1] == "container:index-server"
    assert f"UV_INDEX={quickstart.LOOPBACK_INDEX_URL}" in argv
    assert quickstart.LOOPBACK_INDEX_URL.startswith("http://127.0.0.1:")
    assert ":8765/" not in quickstart.LOOPBACK_INDEX_URL
    assert not {"-v", "--volume", "--mount"} & set(argv)


@pytest.mark.parametrize(
    "value", ["/tmp/wheels", "file:///tmp/wheels", "wheels", ".", "ftp://example.org/simple/"]
)
def test_local_or_non_http_index_is_refused(value):
    with pytest.raises(quickstart.QuickstartError, match="HTTP"):
        quickstart.validate_index_url(value, "--index-url")


def test_http_index_is_accepted():
    assert quickstart.validate_index_url("https://pypi.org/simple/", "--index-url") == (
        "https://pypi.org/simple/"
    )


@pytest.mark.parametrize("value", ["/tmp/wheels", "file:///tmp/wheels"])
def test_cli_refuses_a_local_index_before_starting_docker(value):
    completed = subprocess.run(
        [sys.executable, str(_SCRIPT), "--index-url", value],
        text=True,
        capture_output=True,
    )

    assert completed.returncode != 0
    assert "HTTP" in completed.stderr


def test_dockerfile_never_copies_the_checkout():
    recipe = quickstart.dockerfile_text()

    assert not re.search(r"^\s*(COPY|ADD)\b", recipe, re.MULTILINE)
    assert "debian:bookworm-slim" in recipe
    assert "bubblewrap python3" in recipe
    assert "/root/.local/bin" in recipe


def test_driver_names_a_failing_pipeline_as_written(tmp_path):
    block = "echo first\ncurl -fsS http://127.0.0.1:1/missing | sh\n"

    completed = subprocess.run(
        ["bash", "-c", quickstart.container_script(block)],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        env={"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "TMPDIR": str(tmp_path)},
    )

    assert completed.returncode != 0
    assert (
        "clean-machine check FAILED at: curl -fsS http://127.0.0.1:1/missing | sh"
        in completed.stderr
    )


def _run_driver_with_fake_ai(tmp_path: Path, fake_ai: str) -> subprocess.CompletedProcess:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    (fake_bin / "ai").write_text(f"#!/bin/sh\n{fake_ai}", encoding="utf-8")
    (fake_bin / "ai").chmod(0o755)
    block = "echo first\nai --register artalized:review-changes\necho last\n"
    return subprocess.run(
        ["bash", "-c", quickstart.container_script(block)],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        env={"PATH": f"{fake_bin}:/usr/bin:/bin", "HOME": str(tmp_path), "TMPDIR": str(tmp_path)},
    )


_LOGIN_MISSING = f"echo 'node failed: {quickstart.LOGIN_MISSING_MARKER} no way to sign in' >&2; exit 1"


def test_the_marker_is_the_one_the_engine_writes():
    source = _REPO_ROOT / "pipeline" / "artalized_pipeline" / "failure_diagnostic.py"

    assert f'ASSISTANT_LOGIN_MISSING_MARKER = "{quickstart.LOGIN_MISSING_MARKER}"' in source.read_text(
        encoding="utf-8"
    )


def test_a_missing_login_is_accepted_when_a_pipeline_without_ai_succeeds(tmp_path):
    completed = _run_driver_with_fake_ai(
        tmp_path,
        f'[ "$*" = "--register noop:test" ] && {{ git log 2>/dev/null || echo noop ran elsewhere; exit 0; }}\n'
        f"{_LOGIN_MISSING}\n",
    )

    assert completed.returncode == 0, completed.stderr
    assert "noop ran elsewhere" in completed.stdout
    assert completed.stdout.endswith("last\n")


@pytest.mark.parametrize(
    "fake_ai", [f"{_LOGIN_MISSING}\n", "echo another defect >&2; exit 1\n"], ids=["noop", "other"]
)
def test_every_other_failure_of_ai_fails_the_check_and_names_its_line(tmp_path, fake_ai):
    completed = _run_driver_with_fake_ai(tmp_path, fake_ai)

    assert completed.returncode != 0
    assert "last" not in completed.stdout
    assert "clean-machine check FAILED at: ai --register artalized:review-changes" in completed.stderr


def test_a_working_ai_runs_once_and_unchanged(tmp_path):
    completed = _run_driver_with_fake_ai(tmp_path, 'echo "ai got: $*"\n')

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "first\nai got: --register artalized:review-changes\nlast\n"


def _write_dist(dist_dir: Path) -> Path:
    dist_dir.mkdir(parents=True, exist_ok=True)
    (dist_dir / "artalized-0.1.1-py3-none-any.whl").write_bytes(b"wheel")
    (dist_dir / "artalized-0.1.1.tar.gz").write_bytes(b"sdist")
    (dist_dir / "artalized_ui-0.1.1-linux-x64.tar.gz").write_bytes(b"client")
    return dist_dir


def test_staged_index_is_the_release_dry_run_layout(tmp_path):
    dist_dir = _write_dist(tmp_path / "dist")
    index_root = tmp_path / "index"
    index_root.mkdir()

    quickstart.stage_loopback_index(dist_dir, index_root)

    project_page = (index_root / "simple" / "artalized" / "index.html").read_text(encoding="utf-8")
    assert "artalized-0.1.1-py3-none-any.whl#sha256=" in project_page
    assert "artalized-0.1.1.tar.gz#sha256=" in project_page
    assert "artalized_ui" not in project_page


def test_staged_index_names_the_python_each_file_needs(tmp_path):
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    metadata = b"Metadata-Version: 2.4\nName: artalized\nRequires-Python: >=3.12.7\n\nRequires-Python: text\n"
    with zipfile.ZipFile(dist_dir / "artalized-0.1.1-py3-none-any.whl", "w") as wheel:
        wheel.writestr("artalized-0.1.1.dist-info/METADATA", metadata)
    with tarfile.open(dist_dir / "artalized-0.1.1.tar.gz", "w:gz") as sdist:
        member = tarfile.TarInfo("artalized-0.1.1/PKG-INFO")
        member.size = len(metadata)
        sdist.addfile(member, io.BytesIO(metadata))
    index_root = tmp_path / "index"
    index_root.mkdir()

    quickstart.stage_loopback_index(dist_dir, index_root)

    project_page = (index_root / "simple" / "artalized" / "index.html").read_text(encoding="utf-8")
    assert project_page.count(' data-requires-python="&gt;=3.12.7">') == 2


def test_dist_dir_without_a_wheel_is_refused(tmp_path):
    with pytest.raises(quickstart.QuickstartError, match="no built artalized wheel"):
        quickstart.validate_dist_dir(tmp_path)


def test_index_server_serves_the_staged_index_read_only_on_loopback(tmp_path):
    argv = quickstart.index_server_argv("index-server", tmp_path)

    assert argv[argv.index("--volume") + 1] == f"{tmp_path}:/index:ro"
    assert argv[argv.index("--bind") + 1] == "127.0.0.1"
    assert str(quickstart.INDEX_PORT) in argv
    assert "http.server" in argv


def test_cli_refuses_a_missing_dist_dir_before_starting_docker(tmp_path):
    completed = subprocess.run(
        [sys.executable, str(_SCRIPT), "--dist-dir", str(tmp_path / "missing")],
        text=True,
        capture_output=True,
    )

    assert completed.returncode == 2
    assert "no built artalized wheel" in completed.stderr


def test_cli_refuses_both_a_dist_dir_and_an_index_url(tmp_path):
    completed = subprocess.run(
        [
            sys.executable,
            str(_SCRIPT),
            "--dist-dir",
            str(tmp_path),
            "--index-url",
            "https://pypi.org/simple/",
        ],
        text=True,
        capture_output=True,
    )

    assert completed.returncode != 0
    assert "not allowed with" in completed.stderr


class _RecordingDocker:
    def __init__(self, quick_start_exit: int) -> None:
        self.calls: list[list[str]] = []
        self.quick_start_exit = quick_start_exit

    def __call__(self, argv, **_kwargs):
        self.calls.append(list(argv))
        returncode = self.quick_start_exit if argv[:2] == ["docker", "run"] and "-i" in argv else 0
        return subprocess.CompletedProcess(argv, returncode, stdout="", stderr="")


@pytest.mark.parametrize("quick_start_exit", [0, 7])
def test_loopback_run_reports_the_block_exit_and_always_stops_the_index_server(
    tmp_path, monkeypatch, quick_start_exit
):
    docker = _RecordingDocker(quick_start_exit)
    monkeypatch.setattr(quickstart.subprocess, "run", docker)
    readme = tmp_path / "README.md"
    readme.write_text(_FIXTURE_README, encoding="utf-8")

    exit_code = quickstart.main(
        ["--dist-dir", str(_write_dist(tmp_path / "dist")), "--readme", str(readme)]
    )

    assert exit_code == quick_start_exit
    (server_start,) = [call for call in docker.calls if "--detach" in call]
    (quick_start,) = [
        call for call in docker.calls if call[:2] == ["docker", "run"] and "-i" in call
    ]
    server_name = server_start[server_start.index("--name") + 1]
    assert quick_start[quick_start.index("--network") + 1] == f"container:{server_name}"
    assert ["docker", "rm", "-f", server_name] in docker.calls
    assert docker.calls.index(["docker", "rm", "-f", server_name]) > docker.calls.index(quick_start)

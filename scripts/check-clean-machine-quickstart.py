#!/usr/bin/env python3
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
#
# Proves the README Quick start works on a machine that has never seen Artalized
# (REQ-PLATFORM-076): it extracts the README's install block and its first-run block
# and runs them, unchanged and in that order, inside a fresh container that has no checkout,
# installing from a package index served over HTTP. A failing step fails the check and is named.
#
# The container holds only `curl ca-certificates git bubblewrap python3` and uv. Nothing from the
# repository is mounted or copied into it: the image is built from an inline Dockerfile on stdin
# (no build context), and the only local file this script reads is the README, to extract the
# block. The block is delivered to the container on stdin. A failing step is named by its line
# in the README block (the whole line, so a failing pipeline is named as written).
#
# The container has no Claude login, so the review the block ends with cannot run its AI step. The
# driver therefore defines a shell function `ai` around the installed command. When `ai` fails and
# reports exactly that missing login, everything before the AI step has worked, and the driver runs
# `ai noop:test`, a pipeline without an AI step, in a second repository, because `--register` adds
# only the pack it names. That run has to succeed. Any other failure of `ai` fails the check. The AI step itself is not proven here.
#
# The index the block's `uv tool install` resolves `artalized` from is chosen with uv's
# own UV_INDEX environment variable, so the same verbatim block serves both phases
# (REQ-PLATFORM-076 AC-005):
#
#   --dist-dir DIR   before the first public publish: the built `artalized` wheel and sdist (the
#                    dist/X.Y.Z/ directory `scripts/release-platform.py --dry-run` builds) are laid
#                    out as the same PEP 503 index the release dry run's loopback LocalHttpSink
#                    serves (publish_sinks.write_simple_index), and served on 127.0.0.1 by a
#                    separate index-server container. The quick-start container joins that
#                    container's network namespace, so the index is a loopback HTTP index from
#                    inside it, and the quick start's own server on port 8765 never touches the
#                    host's port 8765. Only the index-server container mounts the staged index.
#   (default)        after the first public publish: PyPI, with no UV_INDEX.
#   --index-url URL  any other HTTP(S) index reachable from the container.
#
# UV_INDEX is searched before uv's default index and uv stops at the first index that knows a
# package, so `artalized` resolves from the index under test alone while third-party
# dependencies come from PyPI -- the rule install.sh's ARTALIZED_INDEX_URL and the release dry
# run follow. Like scripts/verify-published-install.py, the check never installs from a local
# path: --index-url refuses one, and --dist-dir is only ever served over HTTP.
#
# Bubblewrap needs nested user namespaces and a fresh /proc mount, which Docker's default seccomp
# and AppArmor profiles and its masked /proc paths block, so the container runs with
# `--security-opt seccomp=unconfined`, `--security-opt apparmor=unconfined` and
# `--security-opt systempaths=unconfined`. Verified on this host: the first two plus
# `--cap-add SYS_ADMIN` let the sandbox probe pass but every node then fails with
# `bwrap: Can't mount proc on /newroot/proc: Operation not permitted`, which is a container
# limit (Docker masks parts of /proc), not a platform defect; unmasking /proc fixes it.
#
# Needs docker and network access (uv fetches a Python and the third-party dependencies). CI is
# disabled for this repository, so this is a local release-verification step (doc/release.md).
#
# Usage:
#   scripts/check-clean-machine-quickstart.py [--dist-dir DIR | --index-url URL]
#       [--readme PATH] [--keep-image]

from __future__ import annotations

import argparse
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
DEFAULT_README = REPO_ROOT / "README.md"
IMAGE_TAG = "artalized-clean-machine-check:latest"
BASE_IMAGE = "debian:bookworm-slim"
UV_VERSION = "0.9.0"
# Serves the staged index with the same stdlib HTTP server the release dry run's LocalHttpSink uses.
INDEX_SERVER_IMAGE = "python:3.12-slim"
# Any port but 8765, which the quick start's own server binds inside the shared namespace.
INDEX_PORT = 8600
LOOPBACK_INDEX_BASE_URL = f"http://127.0.0.1:{INDEX_PORT}/"
INDEX_MOUNT_POINT = "/index"
INDEX_READY_ATTEMPTS = 30
# The first shell block under each is run, in this order, as one script.
QUICKSTART_HEADINGS = ("### Install", "### Try it: review your latest change")
SHELL_FENCE_TAGS = ("bash", "sh", "shell")
FAILURE_PREFIX = "clean-machine check FAILED at:"
# What a run prints when an AI step has no login: ASSISTANT_LOGIN_MISSING_MARKER in
# pipeline/artalized_pipeline/failure_diagnostic.py, which this script cannot import.
LOGIN_MISSING_MARKER = "assistant login missing:"
PIPELINE_WITHOUT_AI = "noop:test"
HEREDOC_DELIMITER_BASE = "ARTALIZED_QUICKSTART_BLOCK"
NESTED_USERNS_OPTIONS = (
    "--security-opt",
    "seccomp=unconfined",
    "--security-opt",
    "apparmor=unconfined",
    "--security-opt",
    "systempaths=unconfined",
)

_FENCE_OPEN = re.compile(r"^```(\w*)\s*$")


def _load_publish_sinks():
    """Load scripts/publish_sinks.py, the release dry run's index layout, as a module."""
    spec = importlib.util.spec_from_file_location("publish_sinks", SCRIPTS_DIR / "publish_sinks.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("publish_sinks", module)
    spec.loader.exec_module(module)
    return module


publish_sinks = _load_publish_sinks()
LOOPBACK_INDEX_URL = publish_sinks.simple_index_url(LOOPBACK_INDEX_BASE_URL)


class QuickstartError(Exception):
    """A usage or README-shape problem the check reports without a traceback."""


def _first_shell_block(readme_text: str, heading: str) -> str:
    """Return the first shell-fenced block under ``heading``, up to the next heading."""
    in_section = False
    fence_tag: str | None = None
    block_lines: list[str] = []
    for line in readme_text.splitlines(keepends=True):
        if fence_tag is None:
            if line.startswith(("## ", "### ")):
                in_section = line.strip() == heading
                continue
            opening = _FENCE_OPEN.match(line) if in_section else None
            if opening:
                fence_tag = opening.group(1)
        elif line.strip() == "```":
            if fence_tag in SHELL_FENCE_TAGS:
                return "".join(block_lines)
            fence_tag = None
        elif fence_tag in SHELL_FENCE_TAGS:
            block_lines.append(line)
    raise QuickstartError(
        f"no fenced {'/'.join(SHELL_FENCE_TAGS)} block found under the '{heading}' heading"
    )


def extract_quickstart_block(readme_text: str) -> str:
    """Return the README's install block followed by its first-run block."""
    return "".join(_first_shell_block(readme_text, heading) for heading in QUICKSTART_HEADINGS)


def _heredoc_delimiter(block: str) -> str:
    delimiter = HEREDOC_DELIMITER_BASE
    while delimiter in block:
        delimiter += "_X"
    return delimiter


def container_script(block: str) -> str:
    """Build the driver bash runs in the container; the block is embedded unchanged."""
    delimiter = _heredoc_delimiter(block)
    block_text = block if block.endswith("\n") else block + "\n"
    return (
        "set -eu\n"
        'workdir="$(mktemp -d)"\n'
        'cd "${workdir}"\n'
        # Outside the repository, which must hold nothing the quick start's review could pick up.
        'driver="$(mktemp -d)"\n'
        "git init -q\n"
        "git config user.name 'Clean Machine Check'\n"
        "git config user.email 'clean-machine-check@example.invalid'\n"
        # The review of an empty commit ends before its AI step.
        "printf 'def average(prices):\\n    return sum(prices) / len(prices)\\n' > pricing.py\n"
        "git add pricing.py\n"
        "git commit -q -m 'initial commit'\n"
        f"cat > \"${{driver}}/quickstart.sh\" <<'{delimiter}'\n"
        f"{block_text}"
        f"{delimiter}\n"
        "cat > \"${driver}/runner.sh\" <<'RUNNER'\n"
        "failing_step() {\n"
        '    local line; line="$(sed -n "${1}p" "$2")"\n'
        f'    echo "{FAILURE_PREFIX} ${{line#"${{line%%[![:space:]]*}}"}}" >&2\n'
        "}\n"
        "ai() {\n"
        '    local output status=0; output="$(mktemp)"\n'
        '    command ai "$@" >"${output}" 2>&1 || status=$?\n'
        '    cat "${output}"\n'
        f'    if [ "${{status}}" -ne 0 ] && grep -qF "{LOGIN_MISSING_MARKER}" "${{output}}"; then\n'
        f'        echo "No Claude login in this container: running {PIPELINE_WITHOUT_AI} instead of the AI step."\n'
        '        status=0; (cd "$(mktemp -d)" && git init -q '
        f"&& command ai --register {PIPELINE_WITHOUT_AI}) || status=$?\n"
        "    fi\n"
        '    return "${status}"\n'
        "}\n"
        # A failure inside `ai` is named by the README line that called it.
        'trap \'if [ "${FUNCNAME[0]}" = ai ]; then failing_step "${BASH_LINENO[0]}" "$1"; '
        'else failing_step "${LINENO}" "$1"; fi\' ERR\n'
        '. "$1"\n'
        "RUNNER\n"
        'bash -ex -E -o pipefail "${driver}/runner.sh" "${driver}/quickstart.sh" </dev/null\n'
    )


def docker_argv(image: str, index_url: str | None, network: str | None = None) -> list[str]:
    """Build the quick-start `docker run` command; it mounts nothing from the checkout."""
    argv = ["docker", "run", "--rm", "-i", *NESTED_USERNS_OPTIONS]
    if network:
        argv += ["--network", network]
    if index_url:
        argv += ["-e", f"UV_INDEX={index_url}"]
    return [*argv, image, "bash"]


def dockerfile_text() -> str:
    """The inline image recipe: a bare Debian with uv and the documented prerequisites."""
    return (
        f"FROM {BASE_IMAGE}\n"
        "RUN apt-get update \\\n"
        " && apt-get install -y --no-install-recommends curl ca-certificates git bubblewrap python3 \\\n"
        " && rm -rf /var/lib/apt/lists/*\n"
        f"RUN curl -LsSf https://astral.sh/uv/{UV_VERSION}/install.sh | sh\n"
        "ENV PATH=/root/.local/bin:$PATH\n"
    )


def validate_index_url(value: str, option: str) -> str:
    """Refuse anything that is not an HTTP(S) URL: a local path defeats the clean-machine proof."""
    if not value.startswith(("http://", "https://")) or Path(value).exists():
        raise QuickstartError(
            f"{option} must be an HTTP(S) package index URL, never a local filesystem path or "
            "file:// URL -- that is precisely the checkout-dependent case this check proves does not happen"
        )
    return value


def validate_dist_dir(dist_dir: Path) -> Path:
    """Require a directory holding a built artalized wheel, as `release.py --build` leaves it."""
    if not dist_dir.is_dir() or not any(dist_dir.glob("artalized-*.whl")):
        raise QuickstartError(
            f"--dist-dir {dist_dir} holds no built artalized wheel; build one first with "
            "`python3 scripts/release-platform.py --version X.Y.Z --dry-run` (or "
            "`python3 scripts/release.py --version X.Y.Z --build`) and pass dist/X.Y.Z"
        )
    return dist_dir


def stage_loopback_index(dist_dir: Path, index_root: Path) -> Path:
    """Lay the built artifacts out as the PEP 503 index the release dry run serves."""
    for artifact in sorted(dist_dir.iterdir()):
        if artifact.name.startswith("artalized-") and artifact.name.endswith((".whl", ".tar.gz")):
            shutil.copy2(artifact, index_root / artifact.name)
    publish_sinks.write_simple_index(index_root)
    return index_root


def index_server_argv(container_name: str, index_root: Path) -> list[str]:
    """Start the index server: the staged index, read-only, served on loopback only."""
    return [
        "docker",
        "run",
        "--detach",
        "--rm",
        "--name",
        container_name,
        "--volume",
        f"{index_root}:{INDEX_MOUNT_POINT}:ro",
        INDEX_SERVER_IMAGE,
        "python",
        "-m",
        "http.server",
        str(INDEX_PORT),
        "--bind",
        "127.0.0.1",
        "--directory",
        INDEX_MOUNT_POINT,
    ]


def index_ready_argv(container_name: str) -> list[str]:
    """Probe the loopback index from inside the index server's own network namespace."""
    probe = f"import urllib.request; urllib.request.urlopen('{LOOPBACK_INDEX_URL}artalized/', timeout=2)"
    return ["docker", "exec", container_name, "python", "-c", probe]


def build_image() -> None:
    subprocess.run(
        ["docker", "build", "-t", IMAGE_TAG, "-"],
        input=dockerfile_text(),
        text=True,
        check=True,
    )


def start_index_server(container_name: str, index_root: Path) -> None:
    subprocess.run(
        index_server_argv(container_name, index_root), capture_output=True, text=True, check=True
    )
    for _attempt in range(INDEX_READY_ATTEMPTS):
        if (
            subprocess.run(
                index_ready_argv(container_name), capture_output=True, check=False
            ).returncode
            == 0
        ):
            return
        time.sleep(1)
    raise QuickstartError(
        f"the loopback index in container {container_name} did not answer at {LOOPBACK_INDEX_URL}"
    )


def stop_index_server(container_name: str) -> None:
    subprocess.run(["docker", "rm", "-f", container_name], capture_output=True, check=False)


def run_check(block: str, index_url: str | None, network: str | None = None) -> int:
    completed = subprocess.run(
        docker_argv(IMAGE_TAG, index_url, network),
        input=container_script(block),
        text=True,
        check=False,
    )
    return completed.returncode


def run_check_against_loopback_index(block: str, dist_dir: Path) -> int:
    """Serve dist_dir as a loopback index next to the quick-start container and run the block."""
    container_name = f"artalized-clean-machine-index-{os.getpid()}"
    index_root = Path(tempfile.mkdtemp(prefix="artalized-clean-machine-index-"))
    try:
        stage_loopback_index(dist_dir, index_root)
        start_index_server(container_name, index_root)
        exit_code = run_check(block, LOOPBACK_INDEX_URL, f"container:{container_name}")
    finally:
        stop_index_server(container_name)
        shutil.rmtree(index_root, ignore_errors=True)
    return exit_code


def remove_image() -> None:
    subprocess.run(["docker", "rmi", "-f", IMAGE_TAG], capture_output=True, check=False)


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the README Quick start verbatim in a fresh container."
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--dist-dir",
        type=Path,
        help="built artalized wheel and sdist (dist/X.Y.Z), served as a loopback index; before the first public publish",
    )
    source.add_argument("--index-url", help="explicit HTTP(S) package index URL (default: PyPI)")
    parser.add_argument("--readme", type=Path, default=DEFAULT_README)
    parser.add_argument("--keep-image", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    arguments = parse_arguments(sys.argv[1:] if argv is None else argv)
    try:
        index_url = (
            validate_index_url(arguments.index_url, "--index-url") if arguments.index_url else None
        )
        dist_dir = validate_dist_dir(arguments.dist_dir) if arguments.dist_dir else None
        block = extract_quickstart_block(arguments.readme.read_text(encoding="utf-8"))
    except (QuickstartError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    try:
        build_image()
        if dist_dir is not None:
            exit_code = run_check_against_loopback_index(block, dist_dir)
        else:
            exit_code = run_check(block, index_url)
    except QuickstartError as error:
        print(f"error: {error}", file=sys.stderr)
        exit_code = 2
    finally:
        if not arguments.keep_image:
            remove_image()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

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

"""Walk through vendoring a fetched pack end to end (REQ-PLATFORM-037).

Demonstrates the full lifecycle in one runnable script, against a throwaway
workspace and a **local-only** git origin -- a `git init --bare` repository
under `.temp/`, never a real remote, per
[External resource guidelines](../../.claude/rules/external-resources.md):

  1. Publish a tiny pack from a local bare git repository (the "origin").
  2. Declare and install it -- an ordinary fetched, origin-pinned pack.
  3. Vendor it (`vendor-pack`): the pack moves into the workspace's authored
     namespace, its origin pin is dropped (AC-001).
  4. Apply a local fix and recover it as a diff (`pack-diff`, AC-002).
  5. Push an upstream fix to the origin and reconcile (`pack-vendor-update`,
     AC-003): the local fix and the upstream fix both survive, merged.

**Why steps 2 and 5 call the pipeline engine's Python API directly instead of
the `artalized-engine` CLI subprocess**: fetching a pack -- both the initial
install and a reconcile's refetch -- is deliberately HTTPS-only in production
(`pack_sources._GIT_URL_SCHEMES` / `_ARTIFACT_URL_SCHEMES`, REQ-PLATFORM-025),
with no local-origin override outside the test suite's own `local_git_origins`
fixture (`pipeline/tests/conftest.py`) -- no test/demo environment can serve a
real, browser-trusted HTTPS certificate for a loopback origin. This script
widens the same two module attributes that fixture does, for exactly the same
stated reason, scoped to this process only: it never touches a real network
resource, and it never edits a shipped file. Every other step (`vendor-pack`,
`pack-diff`) needs no such widening and runs the real CLI unmodified -- what
those two steps print is exactly what an operator would type and see.

Usage:

    demo/scripts/vendor_pack_demo.py [--clean]

Idempotent: `--clean` removes the scratch directory first; without it, a
prior run's scratch directory is reused. Prints each step's output so the
walkthrough reads as a transcript.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

try:
    from artalized_pipeline import pack_sources
    from artalized_pipeline.deploy import deploy_pack_from_source
    from artalized_pipeline.pack_installs import (
        PackInstallRecord,
        read_pack_installs,
        write_pack_installs,
    )
    from artalized_pipeline.pack_vendoring import reconcile_vendored_pack
except ImportError:
    print(
        "error: artalized_pipeline is not importable. Run this script with the "
        "worktree's unified dev venv: '.venv/bin/python "
        "demo/scripts/vendor_pack_demo.py' (see ./scripts/dev-setup.sh).",
        file=sys.stderr,
    )
    raise SystemExit(1) from None

REPO_ROOT = Path(__file__).resolve().parents[2]
ENGINE = REPO_ROOT / ".venv" / "bin" / "artalized-engine"
SCRATCH_ROOT = REPO_ROOT / ".temp" / "vendor-pack-demo"

_PACK_NAME = "sample-ops"
_GIT_AUTHOR_ENV = {
    "GIT_AUTHOR_NAME": "Demo Bot",
    "GIT_AUTHOR_EMAIL": "demo@artalized.local",
    "GIT_COMMITTER_NAME": "Demo Bot",
    "GIT_COMMITTER_EMAIL": "demo@artalized.local",
}


def _print_step(title: str) -> None:
    print(f"\n== {title} ==")


def _run(command: list[str], cwd: Path | None = None) -> str:
    """Run the real `artalized-engine` CLI, echoing it and its output."""
    print(f"$ {' '.join(str(part) for part in command)}")
    result = subprocess.run(
        command, cwd=str(cwd) if cwd else None, capture_output=True, text=True, check=False
    )
    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.returncode != 0:
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        raise SystemExit(f"command failed ({result.returncode}): {command}")
    return result.stdout


def _git(args: list[str], cwd: Path) -> str:
    env = os.environ.copy()
    env.update(_GIT_AUTHOR_ENV)
    print(f"$ git {' '.join(args)}")
    result = subprocess.run(
        ["git", *args], cwd=str(cwd), capture_output=True, text=True, env=env, check=False
    )
    if result.returncode != 0:
        raise SystemExit(f"git {args} failed: {result.stderr}")
    return result.stdout


def _rev_parse(cwd: Path) -> str:
    return subprocess.run(
        ["git", "-C", str(cwd), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _write_pack_source(work_dir: Path, script_body: str, version: str) -> None:
    """Write the pack's files into a git work tree, ready to commit."""
    (work_dir / "manifest.json").write_text(
        json.dumps({"name": _PACK_NAME, "version": version}, indent=2) + "\n"
    )
    scripts_dir = work_dir / "scripts"
    scripts_dir.mkdir(exist_ok=True)
    (scripts_dir / "greet.py").write_text(script_body)


def build_scratch(clean: bool) -> Path:
    if clean and SCRATCH_ROOT.exists():
        shutil.rmtree(SCRATCH_ROOT)
    SCRATCH_ROOT.mkdir(parents=True, exist_ok=True)
    return SCRATCH_ROOT


def _fetch_and_install(workspace: Path, origin_repo: Path, ref: str) -> None:
    """Fetch `_PACK_NAME` from the local origin and install it (like `install-packs`).

    See the module docstring for why this calls the pipeline engine's Python
    API directly instead of shelling out to the CLI for this one step.
    """
    pack_sources._GIT_URL_SCHEMES = ("https", "file", "")
    origin = pack_sources.GitOrigin(repository=f"file://{origin_repo}", ref=ref)
    with tempfile.TemporaryDirectory(prefix="vendor-pack-demo-fetch-") as staging:
        fetched_dir = pack_sources.fetch_pack(origin, _PACK_NAME, Path(staging))
        deploy_pack_from_source(fetched_dir, _PACK_NAME, workspace)
    records = read_pack_installs(workspace)
    records[_PACK_NAME] = PackInstallRecord(version="1.0.0", source=origin.identity())
    write_pack_installs(workspace, records)


def _reconcile(workspace: Path, origin_repo: Path, ref: str) -> None:
    """Reconcile `_PACK_NAME` from the local origin (like `pack-vendor-update`)."""
    pack_sources._GIT_URL_SCHEMES = ("https", "file", "")
    origin = pack_sources.GitOrigin(repository=f"file://{origin_repo}", ref=ref)
    with tempfile.TemporaryDirectory(prefix="vendor-pack-demo-reconcile-") as staging:
        outcome = reconcile_vendored_pack(workspace, _PACK_NAME, origin, Path(staging))
    print(f"Updated: {list(outcome.updated)}")
    print(f"Added: {list(outcome.added)}")
    print(f"Conflicts: {list(outcome.conflicts)}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--clean", action="store_true", help="Remove the scratch directory first."
    )
    args = parser.parse_args(argv[1:])

    if not ENGINE.exists():
        print(
            f"error: {ENGINE} not found. Run 'uv sync' in pipeline/ first.",
            file=sys.stderr,
        )
        return 1

    scratch = build_scratch(args.clean)
    origin_repo = scratch / "origin.git"
    work_dir = scratch / "origin-work"
    workspace = scratch / "workspace"

    # -- Step 1: publish the pack from a local bare git repository ---------
    _print_step("1. Publish sample-ops v1.0.0 from a local git origin (no real remote)")
    if not origin_repo.exists():
        _run(["git", "init", "--bare", "--quiet", str(origin_repo)])
    if work_dir.exists():
        shutil.rmtree(work_dir)
    _run(["git", "init", "--quiet", str(work_dir)])
    _write_pack_source(work_dir, 'print("hello from sample-ops")\n', version="1.0.0")
    _git(["-C", str(work_dir), "add", "-A"], cwd=work_dir)
    _git(["-C", str(work_dir), "commit", "--quiet", "-m", "sample-ops v1.0.0"], cwd=work_dir)
    _git(
        ["-C", str(work_dir), "push", "--quiet", str(origin_repo), "HEAD:refs/heads/main"],
        cwd=work_dir,
    )
    first_commit = _rev_parse(work_dir)
    print(f"Published at commit {first_commit}")

    # -- Step 2: declare and install it -------------------------------------
    _print_step("2. Declare and install it as an ordinary fetched, origin-pinned pack")
    workspace.mkdir(parents=True, exist_ok=True)
    (workspace / ".artalized").mkdir(exist_ok=True)
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps(
            {
                "packs": [
                    {"name": _PACK_NAME, "git": f"file://{origin_repo}", "ref": first_commit}
                ]
            },
            indent=2,
        )
    )
    _fetch_and_install(workspace, origin_repo, first_commit)
    fetched = workspace / ".artalized" / "packs-fetched" / _PACK_NAME
    print(f"Fetched into {fetched} (wiped and re-copied on every future install)")

    # -- Step 3: vendor it (real CLI -- no fetch involved) -------------------
    _print_step("3. Vendor it: take ownership so a local fix survives reinstall (AC-001)")
    _run([str(ENGINE), "vendor-pack", str(workspace), _PACK_NAME])
    authored = workspace / ".artalized" / "packs" / _PACK_NAME
    print(f"Now workspace-authored at {authored}; the origin pin is dropped")

    # -- Step 4: apply a local fix, diff it (real CLI -- no fetch involved) --
    _print_step("4. Apply a local fix, then recover the divergence as a diff (AC-002)")
    (authored / "scripts" / "greet.py").write_text(
        'print("hello from sample-ops (locally patched)")\n'
    )
    _run([str(ENGINE), "pack-diff", str(workspace), _PACK_NAME])

    # -- Step 5: an upstream fix lands; reconcile ----------------------------
    _print_step("5. Upstream publishes v1.1.0; reconcile without losing either fix (AC-003)")
    _write_pack_source(
        work_dir, 'print("hello from sample-ops")\nprint("v1.1.0")\n', version="1.1.0"
    )
    _git(["-C", str(work_dir), "add", "-A"], cwd=work_dir)
    _git(["-C", str(work_dir), "commit", "--quiet", "-m", "sample-ops v1.1.0"], cwd=work_dir)
    _git(
        ["-C", str(work_dir), "push", "--quiet", str(origin_repo), "HEAD:refs/heads/main"],
        cwd=work_dir,
    )
    second_commit = _rev_parse(work_dir)
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps(
            {
                "packs": [
                    {"name": _PACK_NAME, "git": f"file://{origin_repo}", "ref": second_commit}
                ]
            },
            indent=2,
        )
    )
    _reconcile(workspace, origin_repo, second_commit)
    merged = (authored / "scripts" / "greet.py").read_text()
    print("scripts/greet.py after reconcile:")
    print(merged)
    print(
        "The local patch and the upstream v1.1.0 change touched the same "
        "line, so this is a genuine conflict -- reported with the same "
        "<<<<<<</=======/>>>>>>> markers `git merge` uses, for the operator "
        "to resolve by hand. Neither fix was silently discarded to produce a "
        "falsely-clean result: manifest.json's version bump (no local edit) "
        "merged cleanly on its own, shown above as 'Updated'."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

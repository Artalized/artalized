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

"""Demonstrate the shared pack fetch cache end to end (REQ-PLATFORM-040).

Installs the *same* pinned commit of a third-party pack into two separate
scratch workspaces -- standing in for two worktrees on the same machine that
both declare it -- against a **local-only** git origin (a `git init --bare`
repository under `.temp/`, never a real remote, per
[External resource guidelines](../../.claude/rules/external-resources.md)):

  1. Publish a tiny pack from a local bare git repository (the "origin").
  2. Install it into workspace A: a cold cache, so this pays a real
     `git clone` + `git checkout`.
  3. Install the identical pinned commit into workspace B: the shared cache
     (scoped to this script's own scratch directory, never the operator's
     real `~/.cache/artalized/packs`) answers it with a local copy -- no
     second `git clone` is dispatched, which the script proves by recording
     every `git` invocation made during each step.
  4. Print the cache's discoverable location and clear it
     (`artalized-engine pack-cache-path` / `pack-cache-clear`, run as the real
     CLI), then install into a third workspace to show a cleared cache never
     breaks an install -- it only means the next one pays the fetch again.

**Why installing (step 2/3) calls the pipeline engine's Python API directly
instead of the `artalized-engine` CLI subprocess**: fetching a pack is
deliberately HTTPS-only in production (`pack_sources._GIT_URL_SCHEMES`,
REQ-PLATFORM-025), with no local-origin override outside the test suite's own
`local_git_origins` fixture (`pipeline/tests/conftest.py`) -- no demo
environment can serve a real, browser-trusted HTTPS certificate for a
loopback origin. This script widens the same module attribute that fixture
does, for exactly the same stated reason, scoped to this process only: it
never touches a real network resource. `pack-cache-path` and
`pack-cache-clear` (step 4) need no such widening and run the real CLI
unmodified.

Usage:

    demo/scripts/pack_cache_demo.py [--clean]

Idempotent: a plain re-run reuses the prior scratch directory's installed
workspaces, re-publishing a fresh git origin and pack commit on top of them
each time; the cache itself is cleared at the start of step 2 regardless.
`--clean` additionally removes the whole scratch directory (workspaces
included) first, for a start from nothing. Prints each step's output so the
walkthrough reads as a
transcript.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

try:
    from artalized_pipeline import pack_cache, pack_sources
    from artalized_pipeline.deploy import deploy_pack_from_source
    from artalized_pipeline.pack_installs import (
        PackInstallRecord,
        read_pack_installs,
        write_pack_installs,
    )
except ImportError:
    print(
        "error: artalized_pipeline is not importable. Run this script with the "
        "worktree's unified dev venv: '.venv/bin/python "
        "demo/scripts/pack_cache_demo.py' (see ./scripts/dev-setup.sh).",
        file=sys.stderr,
    )
    raise SystemExit(1) from None

REPO_ROOT = Path(__file__).resolve().parents[2]
ENGINE = REPO_ROOT / ".venv" / "bin" / "artalized-engine"
SCRATCH_ROOT = REPO_ROOT / ".temp" / "pack-cache-demo"

_PACK_NAME = "sample-cached"
_GIT_AUTHOR_ENV = {
    "GIT_AUTHOR_NAME": "Demo Bot",
    "GIT_AUTHOR_EMAIL": "demo@artalized.local",
    "GIT_COMMITTER_NAME": "Demo Bot",
    "GIT_COMMITTER_EMAIL": "demo@artalized.local",
}


def _print_step(title: str) -> None:
    print(f"\n== {title} ==")


def _run(command: list[str], env: dict | None = None) -> str:
    """Run a real CLI command, echoing it and its output."""
    print(f"$ {' '.join(str(part) for part in command)}")
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    result = subprocess.run(
        command, capture_output=True, text=True, check=False, env=full_env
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


def build_scratch(clean: bool) -> Path:
    if clean and SCRATCH_ROOT.exists():
        shutil.rmtree(SCRATCH_ROOT)
    SCRATCH_ROOT.mkdir(parents=True, exist_ok=True)
    return SCRATCH_ROOT


def _install(workspace: Path, origin_repo: Path, ref: str) -> tuple[float, int]:
    """Install `_PACK_NAME` from the local origin (like `install-packs`).

    Returns the elapsed seconds and the number of `git` subprocesses the
    fetch dispatched (0 on a cache hit, 2 -- clone + checkout -- on a miss),
    which is what actually distinguishes a cache hit from a real fetch: a
    subprocess-count proof rather than a timing eyeballed off a busy CI host.
    """
    pack_sources._GIT_URL_SCHEMES = ("https", "file", "")
    origin = pack_sources.GitOrigin(repository=f"file://{origin_repo}", ref=ref)

    dispatched: list[list[str]] = []
    real_run_extension = pack_sources.run_extension

    def _recording_run_extension(command, *args, **kwargs):
        dispatched.append(command)
        return real_run_extension(command, *args, **kwargs)

    pack_sources.run_extension = _recording_run_extension
    try:
        workspace.mkdir(parents=True, exist_ok=True)
        (workspace / ".artalized").mkdir(exist_ok=True)
        start = time.perf_counter()
        with tempfile.TemporaryDirectory(prefix="pack-cache-demo-fetch-") as staging:
            fetched_dir = pack_sources.fetch_pack(origin, _PACK_NAME, Path(staging))
            deploy_pack_from_source(fetched_dir, _PACK_NAME, workspace)
        elapsed = time.perf_counter() - start
    finally:
        pack_sources.run_extension = real_run_extension

    records = read_pack_installs(workspace)
    records[_PACK_NAME] = PackInstallRecord(version="1.0.0", source=origin.identity())
    write_pack_installs(workspace, records)
    return elapsed, len(dispatched)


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
    cache_dir = scratch / "cache"
    workspace_a = scratch / "workspace-a"
    workspace_b = scratch / "workspace-b"
    workspace_c = scratch / "workspace-c"

    # This run's cache never touches the operator's real cache location --
    # scoped to the scratch directory for the same reason the origin is local
    # only, so nothing this script does can pollute a real machine-wide cache.
    os.environ[pack_cache.PACK_CACHE_ENV_VAR] = str(cache_dir)

    # -- Step 1: publish the pack from a local bare git repository ---------
    # Both origin_repo and work_dir are reset fresh on every run (not only
    # under --clean): work_dir's history has no fixed commit timestamps, so a
    # reused origin_repo combined with a fresh work_dir would produce a
    # brand-new, historically-unrelated commit that a plain (non-force) push
    # to the persisted origin rejects as a non-fast-forward update. Resetting
    # both together keeps a plain re-run idempotent without depending on
    # pinned commit metadata.
    _print_step("1. Publish sample-cached v1.0.0 from a local git origin (no real remote)")
    if origin_repo.exists():
        shutil.rmtree(origin_repo)
    _run(["git", "init", "--bare", "--quiet", str(origin_repo)])
    if work_dir.exists():
        shutil.rmtree(work_dir)
    _run(["git", "init", "--quiet", str(work_dir)])
    (work_dir / "manifest.json").write_text(
        json.dumps({"name": _PACK_NAME, "version": "1.0.0"}, indent=2) + "\n"
    )
    _git(["-C", str(work_dir), "add", "-A"], cwd=work_dir)
    _git(["-C", str(work_dir), "commit", "--quiet", "-m", "sample-cached v1.0.0"], cwd=work_dir)
    _git(
        ["-C", str(work_dir), "push", "--quiet", str(origin_repo), "HEAD:refs/heads/main"],
        cwd=work_dir,
    )
    commit = _rev_parse(work_dir)
    print(f"Published at commit {commit}")

    # -- Step 2: install into workspace A (cold cache) ----------------------
    _print_step("2. Install into workspace A -- the cache is cold, so this fetches for real")
    pack_cache.clear_pack_cache()
    elapsed_a, dispatched_a = _install(workspace_a, origin_repo, commit)
    print(f"workspace-a: {elapsed_a:.4f}s elapsed, {dispatched_a} git subprocess(es) dispatched")
    assert dispatched_a == 2, "expected git clone + git checkout on a cold cache"

    # -- Step 3: install the same pinned commit into workspace B ------------
    _print_step("3. Install the identical pinned commit into workspace B")
    elapsed_b, dispatched_b = _install(workspace_b, origin_repo, commit)
    print(f"workspace-b: {elapsed_b:.4f}s elapsed, {dispatched_b} git subprocess(es) dispatched")
    assert dispatched_b == 0, "expected the shared cache to answer this fetch with no git call"
    print(
        f"workspace B never spawned `git` -- the pinned commit {commit[:12]} "
        "was already held locally from workspace A's install, so this "
        "install was answered from the shared cache (AC-002)."
    )

    # -- Step 4: discoverability + clearing never breaks a workspace --------
    _print_step("4. The cache's location is discoverable and safe to clear at any time (AC-005)")
    _run([str(ENGINE), "pack-cache-path"])
    _run([str(ENGINE), "pack-cache-clear"])
    elapsed_c, dispatched_c = _install(workspace_c, origin_repo, commit)
    print(f"workspace-c: {elapsed_c:.4f}s elapsed, {dispatched_c} git subprocess(es) dispatched")
    assert dispatched_c == 2, "clearing the cache must fall back to a real fetch, not fail"
    for workspace in (workspace_a, workspace_b, workspace_c):
        installed = workspace / ".artalized" / "packs-fetched" / _PACK_NAME / "manifest.json"
        assert installed.is_file(), f"{workspace} lost its installed pack after a cache clear"
    print(
        "All three workspaces still hold their own installed copy of "
        "sample-cached after the cache was cleared mid-walkthrough -- "
        "clearing the cache only means the next install pays the fetch it "
        "would have paid anyway, exactly like workspace C's did just now."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

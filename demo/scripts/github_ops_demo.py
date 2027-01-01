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
"""Offline demo of github-ops:open-pull-request (REQ-PACK-023).

Builds a sandbox -- a bare ``origin.git``, a clone with ``master`` and a pushed
``feature/github-ops-demo`` branch, and a fake ``gh`` that answers like an
authenticated GitHub CLI and logs every call -- then runs the pipeline's two
node scripts in pipeline order with the engine's script-node I/O convention
(``$ARTALIZED_INPUT_FILE`` / ``$ARTALIZED_OUTPUT_FILE``). No credentials and no
network are needed.

github-ops is not part of the platform repository (REQ-PACK-024): it is released
from Artalized/github-ops as a signed artifact, and ``demo/setup.sh`` installs it
into the demo workspace. The scripts run here are that installed copy, under the
workspace's ``.artalized/packs-fetched/github-ops/`` (or under
``$ARTALIZED_DEMO_CONFIG_ROOT/packs-fetched/`` when the demo keeps its
configuration outside the workspace). The workspace defaults to the one
``.artalized/dev.json`` names; ``--workspace`` picks another.

    python3 demo/scripts/github_ops_demo.py                 # opens PR #1
    python3 demo/scripts/github_ops_demo.py --existing      # returns open PR #7
    python3 demo/scripts/github_ops_demo.py --refuse unpushed
    python3 demo/scripts/github_ops_demo.py --workspace /path/to/demo-workspace

``--refuse`` takes one of: mainline, equals-base, no-remote, unpushed,
unauthenticated. Every refusal ends before ``open_pull_request`` runs, and the
fake's call log shows ``gh pr create`` was never invoked.

Exit status: 0 when the outcome matches the requested scenario (a pull request
for the default and ``--existing`` runs, a refusal for ``--refuse``), 1
otherwise.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEV_JSON = _REPO_ROOT / ".artalized" / "dev.json"
_INSTALLED_SCRIPTS = Path("packs-fetched") / "github-ops" / "nodes" / "open-pull-request" / "scripts"
_FEATURE = "feature/github-ops-demo"
_REPOSITORY = "acme/github-ops-demo"
_REFUSAL_CASES = ("mainline", "equals-base", "no-remote", "unpushed", "unauthenticated")

_FAKE_GH = r'''#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.environ["FAKE_GH_LOG"], "a") as log:
    log.write(json.dumps(args) + "\n")
state = json.load(open(os.environ["FAKE_GH_STATE"]))
if args[:2] == ["auth", "status"]:
    if state["authenticated"]:
        sys.exit(0)
    print("You are not logged into any GitHub hosts. To log in, run: gh auth login", file=sys.stderr)
    sys.exit(1)
if args[:2] == ["repo", "view"]:
    print(json.dumps({"nameWithOwner": state["repository"], "defaultBranchRef": {"name": "master"}}))
    sys.exit(0)
if args[:2] == ["pr", "list"]:
    print(json.dumps(state["open_prs"]))
    sys.exit(0)
if args[:2] == ["pr", "create"]:
    print("https://github.com/" + state["repository"] + "/pull/1")
    sys.exit(0)
print("gh: unknown command " + " ".join(args), file=sys.stderr)
sys.exit(2)
'''


def _git(args: list[str], cwd: Path) -> None:
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True)


def _commit(repo: Path, name: str) -> None:
    (repo / name).write_text(f"{name}\n")
    _git(["add", name], repo)
    _git(["commit", "-q", "-m", f"chore: add {name}"], repo)


def build_sandbox(root: Path, existing: bool, authenticated: bool) -> tuple[Path, dict[str, str]]:
    """Create the repositories and the fake gh; return the clone and the run environment."""
    origin = root / "origin.git"
    repo = root / "repo"
    fake_bin = root / "bin"
    _git(["init", "-q", "--bare", "-b", "master", str(origin)], root)
    repo.mkdir()
    _git(["init", "-q", "-b", "master"], repo)
    _git(["config", "user.email", "demo@example.com"], repo)
    _git(["config", "user.name", "Demo"], repo)
    _git(["remote", "add", "origin", str(origin)], repo)
    _commit(repo, "README.md")
    _git(["push", "-q", "origin", "master"], repo)
    _git(["checkout", "-q", "-b", _FEATURE], repo)
    _commit(repo, "feature.txt")
    _git(["push", "-q", "origin", _FEATURE], repo)

    fake_bin.mkdir()
    fake_gh = fake_bin / "gh"
    fake_gh.write_text(_FAKE_GH)
    fake_gh.chmod(0o755)
    open_prs = [{"number": 7, "url": f"https://github.com/{_REPOSITORY}/pull/7"}] if existing else []
    state_file = root / "gh-state.json"
    state_file.write_text(
        json.dumps({"authenticated": authenticated, "repository": _REPOSITORY, "open_prs": open_prs})
    )
    log_file = root / "gh-calls.log"
    log_file.write_text("")

    environment = os.environ.copy()
    environment["PATH"] = f"{fake_bin}{os.pathsep}{environment.get('PATH', '')}"
    environment["FAKE_GH_LOG"] = str(log_file)
    environment["FAKE_GH_STATE"] = str(state_file)
    return repo, environment


class InstalledPackMissing(Exception):
    """Raised when the demo workspace holds no installed github-ops pack."""


def demo_workspace() -> Path:
    """Return the demo workspace ``.artalized/dev.json`` names."""
    if not _DEV_JSON.is_file():
        raise InstalledPackMissing(f"{_DEV_JSON} not found; start the server and run demo/setup.sh, or pass --workspace")
    return Path(json.loads(_DEV_JSON.read_text())["workspace_path"])


def installed_scripts_dir(workspace: Path) -> Path:
    """Return the installed github-ops pack's node script directory in *workspace*."""
    external_root = os.environ.get("ARTALIZED_DEMO_CONFIG_ROOT", "").strip()
    config_root = Path(external_root) if external_root else workspace / ".artalized"
    scripts_dir = (config_root / _INSTALLED_SCRIPTS).resolve()
    if not (scripts_dir / "check_preconditions.py").is_file():
        raise InstalledPackMissing(
            f"github-ops is not installed at {scripts_dir.parent.parent.parent}; run demo/setup.sh, "
            "which installs it from its signed release (Artalized/github-ops)"
        )
    return scripts_dir


def run_node(
    script: str, node_input: dict[str, Any], repo: Path, environment: dict[str, str], scripts_dir: Path
) -> tuple[int, dict[str, Any]]:
    """Run one node script the way the engine does; return its exit code and outputs."""
    work_dir = repo.parent
    input_file = work_dir / f"{script}.input.json"
    output_file = work_dir / f"{script}.output.json"
    input_file.write_text(json.dumps(node_input))
    output_file.write_text("")
    node_environment = {
        **environment,
        "ARTALIZED_INPUT_FILE": str(input_file),
        "ARTALIZED_OUTPUT_FILE": str(output_file),
    }
    print(f"\n--- node {script} ---")
    result = subprocess.run(
        [sys.executable, str(scripts_dir / f"{script}.py")],
        cwd=repo,
        env=node_environment,
        stdin=subprocess.DEVNULL,
        text=True,
        capture_output=True,
        check=False,
    )
    sys.stdout.write(result.stdout)
    sys.stdout.write(result.stderr)
    raw_output = output_file.read_text()
    return result.returncode, (json.loads(raw_output) if raw_output.strip() else {})


def scenario_inputs(refuse: str | None, repo: Path) -> tuple[str, str]:
    """Return ``(head_branch, base_branch)`` for the scenario, preparing the repo if needed."""
    if refuse == "mainline":
        return "master", ""
    if refuse == "equals-base":
        return _FEATURE, _FEATURE
    if refuse == "no-remote":
        _git(["checkout", "-q", "-b", "feature/never-pushed"], repo)
        _commit(repo, "local.txt")
        return "feature/never-pushed", ""
    if refuse == "unpushed":
        _commit(repo, "unpushed.txt")
    return _FEATURE, ""


def run_demo(root: Path, existing: bool, refuse: str | None, scripts_dir: Path) -> int:
    repo, environment = build_sandbox(root, existing, authenticated=refuse != "unauthenticated")
    head_branch, base_branch = scenario_inputs(refuse, repo)
    print(f"installed pack scripts: {scripts_dir}")
    print(f"sandbox: {root}")
    print(f"inputs: head_branch={head_branch!r} base_branch={base_branch!r}")

    exit_code, preconditions = run_node(
        "check_preconditions",
        {"head_branch": head_branch, "base_branch": base_branch},
        repo,
        environment,
        scripts_dir,
    )
    outputs: dict[str, Any] = {}
    if exit_code == 0:
        exit_code, outputs = run_node(
            "open_pull_request",
            {**preconditions, "title": "feat: github-ops demo", "body": "Opened by the offline demo.", "draft": False},
            repo,
            environment,
            scripts_dir,
        )

    calls = [json.loads(line) for line in Path(environment["FAKE_GH_LOG"]).read_text().splitlines()]
    created = any(call[:2] == ["pr", "create"] for call in calls)
    print("\n--- result ---")
    print("gh calls: " + ", ".join(" ".join(call[:2]) for call in calls))
    print(f"gh pr create invoked: {'yes' if created else 'no'}")
    if outputs:
        print(f"pr_number={outputs['pr_number']}")
        print(f"pr_url={outputs['pr_url']}")
    print(
        "\nAgainst real GitHub (gh authenticated, GH_TOKEN exported for the engine), from the "
        "repository's workspace:\n"
        "  artalized run github-ops:open-pull-request "
        f"--input head_branch={_FEATURE} --input 'title=feat: my change'"
    )

    if refuse:
        return 0 if exit_code != 0 and not created else 1
    return 0 if exit_code == 0 and outputs else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--existing", action="store_true", help="seed an open pull request for the head branch")
    parser.add_argument("--refuse", choices=_REFUSAL_CASES, help="demonstrate one refusal")
    parser.add_argument("--dir", type=Path, help="build the sandbox here (default: a fresh temp dir)")
    parser.add_argument(
        "--workspace", type=Path, help="the demo workspace holding the installed pack (default: from .artalized/dev.json)"
    )
    arguments = parser.parse_args()
    try:
        scripts_dir = installed_scripts_dir(arguments.workspace or demo_workspace())
    except InstalledPackMissing as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    if arguments.dir:
        arguments.dir.mkdir(parents=True, exist_ok=False)
        return run_demo(arguments.dir, arguments.existing, arguments.refuse, scripts_dir)
    with tempfile.TemporaryDirectory(prefix="github-ops-demo-") as temp_dir:
        return run_demo(Path(temp_dir), arguments.existing, arguments.refuse, scripts_dir)


if __name__ == "__main__":
    sys.exit(main())

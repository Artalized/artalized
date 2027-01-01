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

"""Walk through publisher signing end to end (REQ-SECURITY-005).

Demonstrates the full lifecycle in one runnable script, against throwaway
workspaces and a **local-only** git origin -- a `git init --bare` repository
under `.temp/`, never a real remote, per
[External resource guidelines](../../.claude/rules/external-resources.md):

  1. Generate a publisher keypair (`artalized-engine publisher-keygen`).
  2. Publish a tiny pack from a local git origin and sign its declaration
     (`artalized-engine sign-pack`).
  3. Install it into a workspace that trusts the publisher -> "signature
     verified" (AC-001).
  4. Install the *unsigned* variant of the same pack into an accepting
     workspace (installs, "unsigned") and a workspace that requires
     signatures (refused, `signature_missing`) (AC-001, AC-002).
  5. A tampered signature, and a signature from a publisher the workspace
     never trusted, are both refused before anything is fetched (AC-002,
     AC-003).
  6. Sign a demo add-on manifest (`artalized-engine sign-addon`) and show
     `publisher_signing.verify` accepting it, then rejecting the same
     manifest with one capability tampered after signing (AC-001, AC-002).

**Why step 3-5's installs call the pipeline engine's Python API directly
instead of the `artalized-engine install-packs` CLI subprocess**: fetching a
pack is deliberately HTTPS-only in production (`pack_sources._GIT_URL_SCHEMES`,
REQ-PLATFORM-025), with no local-origin override outside the test suite's own
`local_git_origins` fixture (`pipeline/tests/conftest.py`) -- no demo
environment can serve a real, browser-trusted HTTPS certificate for a
loopback origin. This script widens the same module attribute that fixture
does, for exactly the same stated reason, scoped to this process only: it
never touches a real network resource. It calls `read_declared_packs`,
`load_trust_policy` and `fetch_declared_packs` -- the same functions
`install-packs` itself calls -- so the refusal behaviour shown is exactly
what an operator would see. `publisher-keygen`, `sign-pack` and `sign-addon`
(steps 1, 2 and 6) need no such widening and run the real CLI unmodified.

Usage:

    demo/scripts/publisher_signing_demo.py [--clean]

Idempotent: `--clean` removes the scratch directory first; without it, a
prior run's scratch directory is reused (the git origin and pack commits are
always republished fresh). Prints each step as a transcript.
"""

import argparse
import base64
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
    from artalized_pipeline.pack_dependencies import read_declared_packs
    from artalized_pipeline.pack_installs import PackInstallRecord, write_pack_installs
    from artalized_pipeline.publisher_signing import (
        PublisherSignature,
        PublisherVerificationError,
        addon_statement,
        load_trust_policy,
        pack_statement,
        sign_statement,
        verify,
    )
except ImportError:
    print(
        "error: artalized_pipeline is not importable. Run this script with the "
        "worktree's unified dev venv: '.venv/bin/python "
        "demo/scripts/publisher_signing_demo.py' (see ./scripts/dev-setup.sh).",
        file=sys.stderr,
    )
    raise SystemExit(1) from None

REPO_ROOT = Path(__file__).resolve().parents[2]
ENGINE = REPO_ROOT / ".venv" / "bin" / "artalized-engine"
SCRATCH_ROOT = REPO_ROOT / ".temp" / "publisher-signing-demo"

_PACK_NAME = "sample-signed"
_GIT_AUTHOR_ENV = {
    "GIT_AUTHOR_NAME": "Demo Bot",
    "GIT_AUTHOR_EMAIL": "demo@artalized.local",
    "GIT_COMMITTER_NAME": "Demo Bot",
    "GIT_COMMITTER_EMAIL": "demo@artalized.local",
}


def _print_step(title: str) -> None:
    print(f"\n== {title} ==")


def _run(command: list[str]) -> str:
    """Run the real `artalized-engine` CLI, echoing it and its output."""
    print(f"$ {' '.join(str(part) for part in command)}")
    result = subprocess.run(command, capture_output=True, text=True, check=False)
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
        ["git", "-C", str(cwd), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()


def build_scratch(clean: bool) -> Path:
    if clean and SCRATCH_ROOT.exists():
        shutil.rmtree(SCRATCH_ROOT)
    SCRATCH_ROOT.mkdir(parents=True, exist_ok=True)
    return SCRATCH_ROOT


def _publish_pack(origin_repo: Path, work_dir: Path) -> str:
    """Publish `_PACK_NAME` v1.0.0 from a fresh local bare git repository."""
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
    _git(["-C", str(work_dir), "commit", "--quiet", "-m", f"{_PACK_NAME} v1.0.0"], cwd=work_dir)
    _git(
        ["-C", str(work_dir), "push", "--quiet", str(origin_repo), "HEAD:refs/heads/main"],
        cwd=work_dir,
    )
    return _rev_parse(work_dir)


def _write_dependencies(workspace: Path, entry: dict) -> None:
    (workspace / ".artalized").mkdir(parents=True, exist_ok=True)
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": [entry]}, indent=2)
    )


def _write_trust_file(workspace: Path, *, require_signatures: bool, publishers: dict) -> None:
    (workspace / ".artalized").mkdir(parents=True, exist_ok=True)
    (workspace / ".artalized" / "trusted-publishers.json").write_text(
        json.dumps(
            {
                "version": 1,
                "require_signatures": require_signatures,
                "publishers": publishers,
            },
            indent=2,
        )
    )


def _sign_pack(key_path: Path, publisher: str, name: str, origin_repo: Path, ref: str) -> dict:
    """Sign a git-origin pack declaration, like `artalized-engine sign-pack`.

    Called in-process rather than via the CLI subprocess for the same reason
    `_attempt_install` is: signing itself does no fetch, but `sign-pack`
    parses the origin URL through the same HTTPS-only scheme allowlist
    (REQ-PLATFORM-025), which only this process has widened.
    """
    pack_sources._GIT_URL_SCHEMES = ("https", "file", "")
    origin = pack_sources.GitOrigin(repository=f"file://{origin_repo}", ref=ref)
    private_key_b64 = key_path.read_text(encoding="utf-8").strip()
    statement = pack_statement(publisher, name, origin.repository, origin.identity())
    signature = sign_statement(private_key_b64, statement)
    return {
        "name": name,
        "git": origin.repository,
        "ref": ref,
        "publisher": publisher,
        "signature": signature,
    }


def _attempt_install(workspace: Path, origin_repo: Path, ref: str) -> str:
    """Verify and install `_PACK_NAME` into `workspace`, like `install-packs`.

    Returns "verified", "unsigned", or the refusal's stable reason code
    (never both installing and refusing).
    """
    pack_sources._GIT_URL_SCHEMES = ("https", "file", "")
    declared = read_declared_packs(workspace)
    trust_policy = load_trust_policy(workspace / ".artalized")

    try:
        outcomes = pack_sources.verify_declared_packs(declared, trust_policy)
    except PublisherVerificationError as exc:
        print(exc.message)
        return exc.reason_code

    origin = pack_sources.GitOrigin(repository=f"file://{origin_repo}", ref=ref)
    with tempfile.TemporaryDirectory(prefix="publisher-signing-demo-fetch-") as staging:
        fetched_dir = pack_sources.fetch_pack(origin, _PACK_NAME, Path(staging))
        deploy_pack_from_source(fetched_dir, _PACK_NAME, workspace)
    write_pack_installs(
        workspace, {_PACK_NAME: PackInstallRecord(version="1.0.0", source=origin.identity())}
    )
    outcome = outcomes[_PACK_NAME]
    print(f"Installed '{_PACK_NAME}' into {workspace.name}: publisher status = {outcome.status}")
    return outcome.status


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--clean", action="store_true", help="Remove the scratch directory first."
    )
    args = parser.parse_args(argv[1:])

    if not ENGINE.exists():
        print(f"error: {ENGINE} not found. Run 'uv sync' in pipeline/ first.", file=sys.stderr)
        return 1

    scratch = build_scratch(args.clean)
    origin_repo = scratch / "origin.git"
    work_dir = scratch / "origin-work"
    key_path = scratch / "acme-publisher.key"
    rogue_key_path = scratch / "rogue-publisher.key"

    # -- Step 1: generate a publisher keypair --------------------------------
    _print_step("1. Generate a publisher keypair")
    if key_path.exists():
        key_path.unlink()
    keygen_output = _run([str(ENGINE), "publisher-keygen", "--out", str(key_path)])
    public_key = next(
        line.split("Public key: ", 1)[1]
        for line in keygen_output.splitlines()
        if line.startswith("Public key: ")
    )

    # -- Step 2: publish the pack and sign its declaration -------------------
    _print_step("2. Publish sample-signed v1.0.0 from a local git origin, then sign it")
    commit = _publish_pack(origin_repo, work_dir)
    print(f"Published at commit {commit}")
    signed_entry = _sign_pack(key_path, "acme", _PACK_NAME, origin_repo, commit)
    print(f"Signed declaration:\n{json.dumps(signed_entry, indent=2)}")
    unsigned_entry = {"name": _PACK_NAME, "git": f"file://{origin_repo}", "ref": commit}

    trusted_acme = {"acme": {"name": "Acme Packs", "public_key": public_key}}

    # -- Step 3: accepting workspace, trusted publisher -> verified ---------
    _print_step("3. Install the signed declaration into a workspace that trusts acme (AC-001)")
    ws_verified = scratch / "workspace-verified"
    _write_dependencies(ws_verified, signed_entry)
    _write_trust_file(ws_verified, require_signatures=False, publishers=trusted_acme)
    status = _attempt_install(ws_verified, origin_repo, commit)
    assert status == "verified", f"expected 'verified', got {status!r}"

    # -- Step 4: unsigned declaration into accepting vs. requiring workspaces
    _print_step(
        "4. Install the *unsigned* declaration into an accepting workspace (installs, "
        "'unsigned') and a workspace that requires signatures (refused) (AC-001, AC-002)"
    )
    ws_unsigned = scratch / "workspace-accepts-unsigned"
    _write_dependencies(ws_unsigned, unsigned_entry)
    _write_trust_file(ws_unsigned, require_signatures=False, publishers=trusted_acme)
    status = _attempt_install(ws_unsigned, origin_repo, commit)
    assert status == "unsigned", f"expected 'unsigned', got {status!r}"

    ws_requires = scratch / "workspace-requires-signature"
    _write_dependencies(ws_requires, unsigned_entry)
    _write_trust_file(ws_requires, require_signatures=True, publishers=trusted_acme)
    status = _attempt_install(ws_requires, origin_repo, commit)
    assert status == "signature_missing", f"expected 'signature_missing', got {status!r}"
    print("Nothing was fetched or unpacked into workspace-requires-signature.")

    # -- Step 5: tampered signature and untrusted publisher -----------------
    _print_step(
        "5. A tampered signature, and a signature from an untrusted publisher, are both "
        "refused before anything is fetched (AC-002, AC-003)"
    )
    tampered_entry = dict(signed_entry)
    tampered_bytes = bytearray(base64.b64decode(signed_entry["signature"]))
    tampered_bytes[0] ^= 0xFF
    tampered_entry["signature"] = base64.b64encode(bytes(tampered_bytes)).decode("ascii")
    ws_tampered = scratch / "workspace-tampered"
    _write_dependencies(ws_tampered, tampered_entry)
    _write_trust_file(ws_tampered, require_signatures=False, publishers=trusted_acme)
    status = _attempt_install(ws_tampered, origin_repo, commit)
    assert status == "signature_invalid", f"expected 'signature_invalid', got {status!r}"

    if rogue_key_path.exists():
        rogue_key_path.unlink()
    _run([str(ENGINE), "publisher-keygen", "--out", str(rogue_key_path)])
    rogue_entry = _sign_pack(rogue_key_path, "rogue", _PACK_NAME, origin_repo, commit)
    ws_untrusted = scratch / "workspace-untrusted-publisher"
    _write_dependencies(ws_untrusted, rogue_entry)
    _write_trust_file(ws_untrusted, require_signatures=False, publishers=trusted_acme)
    status = _attempt_install(ws_untrusted, origin_repo, commit)
    assert status == "publisher_not_trusted", f"expected 'publisher_not_trusted', got {status!r}"
    print(
        "workspace-tampered and workspace-untrusted-publisher never reached the git origin: "
        "the signature covers the declaration, not the fetched bytes, so both refusals "
        "happened before any `git clone`."
    )

    # -- Step 6: sign an add-on manifest, then verify / reject it ------------
    _print_step(
        "6. Sign a demo add-on manifest, then verify it and reject a tampered copy (AC-001, "
        "AC-002)"
    )
    manifest_path = scratch / "sample-addon-manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "addon": "sample-dashboard",
                "version": "1.0.0",
                "capabilities": ["pipelines:read", "runs:read"],
            },
            indent=2,
        )
    )
    signed_manifest_path = scratch / "sample-addon-manifest.signed.json"
    if signed_manifest_path.exists():
        signed_manifest_path.unlink()
    _run(
        [
            str(ENGINE),
            "sign-addon",
            "--key",
            str(key_path),
            "--publisher",
            "acme",
            "--manifest",
            str(manifest_path),
            "--out",
            str(signed_manifest_path),
        ]
    )
    signed_manifest = json.loads(signed_manifest_path.read_text())
    trust_policy = load_trust_policy(ws_verified / ".artalized")
    signature = PublisherSignature(**signed_manifest["publisher_signature"])
    outcome = verify(
        "addon",
        signed_manifest["addon"],
        signature,
        lambda: addon_statement("acme", signed_manifest["addon"], signed_manifest),
        trust_policy,
    )
    print(
        f"Genuine manifest verifies: publisher={outcome.publisher_id} "
        f"({outcome.publisher_name}), status={outcome.status}"
    )
    assert outcome.status == "verified"

    tampered_manifest = dict(signed_manifest)
    tampered_manifest["capabilities"] = signed_manifest["capabilities"] + ["addons:register"]
    try:
        verify(
            "addon",
            tampered_manifest["addon"],
            signature,
            lambda: addon_statement("acme", tampered_manifest["addon"], tampered_manifest),
            trust_policy,
        )
        raise SystemExit("expected the tampered manifest to be refused, but it verified")
    except PublisherVerificationError as exc:
        print(f"Tampered manifest (extra capability) is refused: {exc.message}")
        assert exc.reason_code == "signature_invalid"

    print(
        "\nThe genuine manifest's signature covers every field including "
        "'capabilities' -- adding 'addons:register' after signing changes the "
        "canonical JSON digest, so the same signature no longer verifies. "
        "Nothing about the manifest itself is stored or trusted implicitly."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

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

"""Demo client for the pipeline-name resolution tiers (REQ-CLI-020).

Shows which token `ai <name>` accepts for every pipeline registered in the demo
workspace, and how a typed token resolves, without triggering a run.

The three resolution tiers are:

  1. project alias   -- a short name in `.artalized/config.json` "aliases"
  2. user-owned      -- a pipeline in `.artalized/pipelines/`
  3. pack            -- a pipeline a pack ships (workspace-authored, fetched, or
                        first-party), addressable bare when unique and always as
                        `<pack>:<name>`

Usage:
    python demo/scripts/pipeline_names.py --no-auth
    python demo/scripts/pipeline_names.py --no-auth --resolve commit
    python demo/scripts/pipeline_names.py --no-auth --resolve git-ops:commit
    python demo/scripts/pipeline_names.py --no-auth --resolve c

Authentication mirrors demo/register.sh: pass --no-auth against a no-auth
server, --session-token from a prior UI login, or --id-token against a
--dev-identities server.

Resolution is not re-implemented here: the script imports the CLI's
`artalized_cli.pipeline_reference` module (added to sys.path below, since the
repo root is not an installed package) so the demo can never drift from the
behaviour `ai` actually ships.
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT / "cli"))

from artalized_cli.pipeline_reference import (  # noqa: E402
    PipelineReferenceError,
    pipeline_origin,
    resolve_pipeline,
)


def _read_dev_json() -> dict:
    """Return the server's dev.json (port + demo workspace path)."""
    dev_json = _REPO_ROOT / ".artalized" / "dev.json"
    if not dev_json.is_file():
        print(
            f"ERROR: {dev_json} not found; start the server first "
            "(demo/launch.sh).",
            file=sys.stderr,
        )
        sys.exit(1)
    return json.loads(dev_json.read_text())


def _read_aliases(workspace: Path) -> dict[str, str]:
    """Return the demo project's configured pipeline aliases."""
    config_path = workspace / ".artalized" / "config.json"
    if not config_path.is_file():
        return {}
    aliases = json.loads(config_path.read_text()).get("aliases", {})
    return {k: v for k, v in aliases.items() if isinstance(v, str)}


async def _authenticate(ws, args: argparse.Namespace) -> None:
    """Complete the auth handshake; a no-auth server accepts an empty resume."""
    if args.id_token:
        envelope = {"type": "auth", "id_token": args.id_token}
    else:
        envelope = {"type": "resume", "session_token": args.session_token or ""}
    await ws.send(json.dumps(envelope))
    while True:
        reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=10.0))
        # Dotted types are unsolicited broadcasts, never request replies.
        if "." in str(reply.get("type", "")):
            continue
        if reply.get("type") != "auth_ok":
            print(f"Authentication failed: {reply}", file=sys.stderr)
            sys.exit(1)
        return


async def _list_pipelines(ws, workspace: str) -> list[dict]:
    """Return the registered pipelines belonging to the demo workspace."""
    await ws.send(json.dumps({"type": "list_pipelines"}))
    while True:
        reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=10.0))
        if reply.get("type") == "pipelines_list":
            return [
                p
                for p in reply.get("pipelines", [])
                if p.get("workspace_path") == workspace
            ]
        if reply.get("type") == "error":
            print(f"list_pipelines failed: {reply}", file=sys.stderr)
            sys.exit(1)


def _attribute_aliases(
    pipelines: list[dict], aliases: dict[str, str]
) -> tuple[dict[str, set[str]], list[tuple[str, str]]]:
    """Map each alias onto the single pipeline `ai <alias>` actually reaches.

    Grouping aliases by the spelling of their target would attribute an alias
    whose target is a bare name to every pipeline sharing that name, which the
    resolver never does: a bare name carried by two packs is an error (AC-003)
    and one shadowed by a user-owned pipeline reaches only that pipeline
    (AC-004). Replaying every alias through the shipped resolver keeps this
    listing and the `--resolve` output consistent by construction.

    Returns:
        ``(aliases_by_pipeline_id, unresolved)`` where ``unresolved`` pairs each
        alias that addresses no pipeline with the error code explaining why.
    """
    by_pipeline_id: dict[str, set[str]] = {}
    unresolved: list[tuple[str, str]] = []
    for short_name in sorted(aliases):
        try:
            resolved = resolve_pipeline(short_name, pipelines, aliases)
        except PipelineReferenceError as exc:
            unresolved.append((short_name, exc.code))
            continue
        if resolved is None:
            unresolved.append((short_name, "pipeline_not_found"))
            continue
        by_pipeline_id.setdefault(resolved.pipeline_id, set()).add(short_name)
    return by_pipeline_id, unresolved


def _reference_table_lines(
    pipelines: list[dict], aliases: dict[str, str]
) -> list[str]:
    """Render every registered pipeline with the tokens that address it."""
    alias_by_pipeline_id, _ = _attribute_aliases(pipelines, aliases)

    rows: list[tuple[str, str, str]] = []
    for pipeline in pipelines:
        name = pipeline.get("name", "")
        pack = pipeline_origin(pipeline.get("pipeline_config", "")).pack
        qualified = f"{pack}:{name}" if pack else name
        owner = f"pack {pack}" if pack else "user-owned"
        shortcuts = sorted(alias_by_pipeline_id.get(pipeline.get("id", ""), set()))
        rows.append((qualified, owner, ", ".join(shortcuts) or "-"))
    # Sort by the rendered reference so the printed order matches the column.
    rows.sort(key=lambda row: row[0])

    header = ("REFERENCE", "OWNER", "ALIASES")
    reference_width = max(len(row[0]) for row in (header, *rows))
    owner_width = max(len(row[1]) for row in (header, *rows))
    return [
        f"{reference.ljust(reference_width)}  {owner.ljust(owner_width)}  {shortcuts}"
        for reference, owner, shortcuts in (header, *rows)
    ]


def _unresolved_alias_lines(
    pipelines: list[dict], aliases: dict[str, str]
) -> list[str]:
    """Report configured aliases that address no pipeline, as notes not tokens."""
    _, unresolved = _attribute_aliases(pipelines, aliases)
    return [
        f"note: alias {short_name!r} -> {aliases[short_name]!r} addresses no "
        f"pipeline ({code})"
        for short_name, code in unresolved
    ]


def _print_reference_table(pipelines: list[dict], aliases: dict[str, str]) -> None:
    """Print every registered pipeline with the tokens that address it."""
    for line in _reference_table_lines(pipelines, aliases):
        print(line)
    for line in _unresolved_alias_lines(pipelines, aliases):
        print(line)


def _print_resolution(
    typed: str, pipelines: list[dict], aliases: dict[str, str]
) -> int:
    """Print how `typed` resolves, mirroring what `ai <typed>` would print."""
    try:
        resolved = resolve_pipeline(typed, pipelines, aliases)
    except PipelineReferenceError as exc:
        print(f"error[{exc.code}]: {exc}", file=sys.stderr)
        return 1
    if resolved is None:
        print(
            f"error[pipeline_not_found]: pipeline {typed!r} is not registered",
            file=sys.stderr,
        )
        return 1
    print(
        f"resolved {typed} -> {resolved.canonical_reference} "
        f"({resolved.layer_label})"
    )
    return 0


async def _main(args: argparse.Namespace) -> int:
    if not (args.no_auth or args.session_token or args.id_token):
        print(
            "ERROR: provide --session-token, --id-token, or --no-auth against a "
            "no-auth server (same options as demo/register.sh).",
            file=sys.stderr,
        )
        return 1

    try:
        import websockets
    except ImportError:
        print(
            "ERROR: websockets package not installed. Run: pip install websockets",
            file=sys.stderr,
        )
        return 1

    dev = _read_dev_json()
    workspace = dev["workspace_path"]
    url = args.url or f"ws://127.0.0.1:{dev['port']}"
    aliases = _read_aliases(Path(workspace))

    async with websockets.connect(url) as ws:
        await _authenticate(ws, args)
        pipelines = await _list_pipelines(ws, workspace)

    if args.resolve:
        return _print_resolution(args.resolve, pipelines, aliases)
    _print_reference_table(pipelines, aliases)
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Show how the demo workspace's pipeline names resolve"
    )
    parser.add_argument("--url", default=None, help="Server WebSocket URL")
    parser.add_argument("--id-token", default=None, help="Google ID token")
    parser.add_argument("--session-token", default=None, help="Prior session token")
    parser.add_argument(
        "--no-auth",
        action="store_true",
        help="No-auth server: resume anonymously with no session token",
    )
    parser.add_argument(
        "--resolve",
        default=None,
        help="Resolve this token instead of listing every reference",
    )
    sys.exit(asyncio.run(_main(parser.parse_args())))


if __name__ == "__main__":
    main()

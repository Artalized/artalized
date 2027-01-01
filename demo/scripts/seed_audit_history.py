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

"""Record the execution history the deep audit plans from (REQ-PIPELINE-152).

The deep audit plans from recorded history and judges the efficiency scope only
against the measured history of a node's own definition, once that definition has
run ``[server] analytics_min_sample`` times (default 5); below that the plan shows
the scope as not judged and the verdict is ``unauditable: insufficient history``.
That rule is deliberate -- efficiency is never judged against an estimate -- so on a
fresh demo server a deep audit would have nothing to rank and no efficiency baseline.

This script makes the demo honour the rule instead of bending it: it triggers each
named pipeline for real, until every node definition of its latest run has
``analytics_min_sample`` recorded executions, so the efficiency verdict rests on
measured history like any other. Nothing is written to the state database directly and no figure is
synthetic.

It is idempotent: a pipeline whose history already suffices (a server that has
run it before) triggers nothing. ``demo/init.sh`` runs it after registration.

A second mode feeds the pipeline audit (REQ-PIPELINE-151): ``--pipeline-audit-config``
names a pipeline the ``artalized pipeline-audit`` command reads across its last runs.
That audit gates every trend and consistency finding on ``analytics_min_sample``
executions of a node, so each named pipeline is run, for real, until every node
definition of its latest run has ``analytics_min_sample`` recorded executions, and
the audit has a sample to judge at once. The engine records the workspace-change
fields of those runs itself; the script writes nothing to the state database. The
demo uses ``fanout-merge.yaml`` (branches that overlap on one workspace) and
``bounded-retry.yaml`` (a node retried as ``#attemptN`` attempts). Same idempotence.

Usage:
    python demo/scripts/seed_audit_history.py --url ws://127.0.0.1:8765 \\
        --workspace <demo workspace> --db <state.db> \\
        --pipeline-config deep-audit-target.yaml --pipeline-config example-deep-audit.yaml \\
        [--pipeline-audit-config fanout-merge.yaml --pipeline-audit-config bounded-retry.yaml] \\
        [--session-token <token> | --id-token <token>]
"""

from __future__ import annotations

import argparse
import asyncio
import sqlite3
import sys
from pathlib import Path

import websockets

# A sibling module: Python puts this script's own directory first on sys.path when it
# runs the script, so the import needs no path handling of its own.
from trigger_and_watch import Connection, trigger_run, watch_run

from artalized_pipeline.history_config import load_history_settings_or_defaults

_RESPONSE_TIMEOUT = 15.0
_RUN_TIMEOUT = 180.0
_EXECUTED = ("completed", "failed")


def recorded_history(db_path: Path, pipeline_id: str) -> int | None:
    """The fewest recorded executions of any node definition in the pipeline's latest run.

    Counts executions the way the efficiency baseline does: every executed
    (completed or failed) node run of the same definition hash, in any run.
    Pipeline-invocation nodes are skipped (the audit judges their sub-run's
    nodes instead). None when the pipeline has no terminal run yet.
    """
    connection = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        latest = connection.execute(
            "SELECT id FROM runs WHERE pipeline_id = ? AND status IN "
            "('completed', 'failed', 'cancelled', 'incomplete') "
            "ORDER BY start_timestamp DESC, rowid DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()
        if latest is None:
            return None
        counts = connection.execute(
            "SELECT (SELECT COUNT(*) FROM node_runs history "
            "        WHERE history.definition_hash = current.definition_hash "
            "        AND history.status IN (?, ?)) "
            "FROM node_runs current WHERE current.run_id = ? "
            "AND current.status IN (?, ?) AND current.definition_hash IS NOT NULL "
            "AND COALESCE(current.node_type, '') != 'pipeline'",
            (*_EXECUTED, latest[0], *_EXECUTED),
        ).fetchall()
    finally:
        connection.close()
    return min((row[0] for row in counts), default=0)


async def _authenticate(ws: Connection, session_token: str, id_token: str | None) -> None:
    message = (
        {"type": "auth", "id_token": id_token}
        if id_token
        else {"type": "resume", "session_token": session_token}
    )
    response = await ws.call(message, "auth_ok", timeout=_RESPONSE_TIMEOUT)
    if response.get("type") != "auth_ok":
        raise RuntimeError(f"Authentication failed: {response}")


async def _pipeline_id(ws: Connection, pipeline_config: str, workspace: str) -> str:
    """The demo workspace's registration of ``pipeline_config`` (matched by file name)."""
    # REQ-PIPELINE-107 bug-013: a name-scoped lookup, not the whole registry.
    response = await ws.call(
        {"type": "list_pipelines", "name": Path(pipeline_config).stem},
        "pipelines_list",
        timeout=_RESPONSE_TIMEOUT,
    )
    matches = [
        pipeline["id"]
        for pipeline in response.get("pipelines", [])
        if Path(pipeline.get("pipeline_config", "")).name == pipeline_config
        and pipeline.get("workspace_path") == workspace
    ]
    if len(matches) != 1:
        raise RuntimeError(
            f"{pipeline_config}: expected one registration in {workspace}, found {len(matches)}"
        )
    return matches[0]


async def seed_pipeline(
    ws: Connection,
    pipeline_config: str,
    *,
    workspace: str,
    db_path: Path,
    needed: int,
    needed_by: str,
) -> int:
    """Run ``pipeline_config`` until its definitions have ``needed`` executions.

    ``needed_by`` names the reader of that history in the report line.

    Returns the number of runs triggered.
    """
    pipeline_id = await _pipeline_id(ws, pipeline_config, workspace)
    triggered = 0
    # One extra attempt covers a first run that only reveals the definitions.
    for _ in range(needed + 1):
        recorded = recorded_history(db_path, pipeline_id)
        if recorded is not None and recorded >= needed:
            break
        run_id = await trigger_run(ws, pipeline_id)
        summary = await watch_run(ws, run_id, pipeline_id=pipeline_id, timeout=_RUN_TIMEOUT)
        triggered += 1
        if summary["final_status"] is None:
            raise RuntimeError(f"{pipeline_config}: run {run_id} did not end in {_RUN_TIMEOUT}s")
    recorded = recorded_history(db_path, pipeline_id) or 0
    print(
        f"  {pipeline_config}: {triggered} run(s) triggered; every node definition has "
        f"{recorded} recorded execution(s), {needed_by} needs {needed}"
    )
    if recorded < needed:
        raise RuntimeError(f"{pipeline_config}: history stayed at {recorded}, {needed} needed")
    return triggered


async def _run(args: argparse.Namespace) -> int:
    needed = load_history_settings_or_defaults().analytics_min_sample
    try:
        raw_ws = await websockets.connect(args.url)
    except OSError as error:
        print(
            f"seed_audit_history: cannot reach the Artalized server at {args.url} ({error}); "
            "start it (./demo/launch.sh) or pass the right --url",
            file=sys.stderr,
        )
        return 1
    async with raw_ws, Connection(raw_ws) as ws:
        await _authenticate(ws, args.session_token, args.id_token)
        for pipeline_config in args.pipeline_config:
            await seed_pipeline(
                ws,
                pipeline_config,
                workspace=args.workspace,
                db_path=Path(args.db),
                needed=needed,
                needed_by="the efficiency scope of the deep audit",
            )
        for pipeline_config in args.pipeline_audit_config:
            await seed_pipeline(
                ws,
                pipeline_config,
                workspace=args.workspace,
                db_path=Path(args.db),
                needed=needed,
                needed_by="the pipeline audit",
            )
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", required=True, help="Server WebSocket URL")
    parser.add_argument("--workspace", required=True, help="The demo workspace path")
    parser.add_argument("--db", required=True, help="The server's state.db (read only)")
    parser.add_argument(
        "--pipeline-config",
        action="append",
        default=[],
        help="Registered pipeline config file name, seeded for the deep audit (repeatable)",
    )
    parser.add_argument(
        "--pipeline-audit-config",
        action="append",
        default=[],
        help="Registered pipeline config file name, seeded for the pipeline audit (repeatable)",
    )
    parser.add_argument("--session-token", default="", help='Session token ("" for --no-auth)')
    parser.add_argument("--id-token", default=None, help="ID token (a --dev-identities server)")
    args = parser.parse_args()
    if not args.pipeline_config and not args.pipeline_audit_config:
        parser.error("name at least one --pipeline-config or --pipeline-audit-config")
    sys.exit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()

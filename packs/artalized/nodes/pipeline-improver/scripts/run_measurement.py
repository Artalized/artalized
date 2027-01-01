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

"""Shared run measurement: activation, usage and wall-clock reading, provenance.

Stdlib only on purpose: improver script nodes run under the sandbox's bare
interpreter, which has neither PyYAML nor ``artalized_pipeline``. Both the
pipeline improver and the token benchmark import this module so a run is
activated, read and attributed the same way by each.

Thinking tokens: per-column usage is exposed untouched. The improver sums
``usage_thinking_tokens`` into its total; the benchmark excludes it because
the provider already counts it inside output tokens. Each caller chooses via
``total_tokens(..., include_thinking=...)``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

USAGE_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
)

_FAN_OUT_BRANCH = re.compile(r"\.branches\.(\d+)\.")
_SANDBOX_DISABLED = "disabled"


class RunCreationError(RuntimeError):
    """Raised when the run-creation command fails."""


@dataclass
class NodeMeasurement:
    """One node run: its usage, provider-reported cost, served model and duration."""

    key: str
    node_id: str
    short_id: str | None
    status: str | None
    usage: dict[str, int | None]
    reported_cost: float | None
    served_model: str | None
    wall_clock_seconds: float | None


@dataclass
class RunRecord:
    """A run as read back from the database."""

    run_id: str | None
    status: str | None
    nodes: list[NodeMeasurement] = field(default_factory=list)
    wall_clock_seconds: float | None = None


def per_node_key(node_id: str, short_id: str | None) -> str:
    """Name a node run, one entry per fan-out branch (branch index appended)."""
    key = short_id or node_id
    branch = _FAN_OUT_BRANCH.search(node_id)
    return f"{key}[{branch.group(1)}]" if branch else key


def engine_run_command(
    engine_executable: str,
    pipeline: str | Path,
    workspace: str | Path,
    db_path: str | Path,
    binding_profile: str = "",
    inputs: dict[str, Any] | None = None,
    run_id: str | None = None,
    exec_cwd: str | Path | None = None,
) -> list[str]:
    """Build the ``artalized-engine run`` argv.

    ``--binding-profile`` is omitted when empty so the target's own declared
    profile stays in effect (forcing ``default`` would override e.g. ``mock``).
    """
    command = [
        str(engine_executable), "run", str(pipeline),
        "--workspace", str(workspace),
        "--db", str(db_path),
    ]
    if run_id:
        command += ["--run-id", run_id]
    if binding_profile:
        command += ["--binding-profile", binding_profile]
    if exec_cwd is not None:
        command += ["--exec-cwd", str(exec_cwd)]
    for name, value in (inputs or {}).items():
        command += ["--input", f"{name}={value}"]
    return command


def create_run_command(engine_executable: str | Path) -> list[str]:
    """The command prefix that creates a run row through the engine (REQ-CLI-027)."""
    return [str(engine_executable), "create-test-run"]


def create_run(
    create_command: list[str],
    db_path: Path,
    pipeline_rel: str,
    inputs: dict[str, str] | None,
    cwd: Path,
) -> str:
    """Create the run row for ``pipeline_rel`` and return its run id.

    ``create_command`` is the engine's internal create-run command prefix
    (``[<engine>, "create-test-run"]``, see ``create_run_command``): this module
    is stdlib-only because improver script nodes run under a bare interpreter, so
    it shells out instead of importing the engine library. The row is the one the
    ``run --run-id`` worker then executes against.
    """
    command = list(create_command) + [
        pipeline_rel, "--workspace", str(cwd), "--db", str(db_path),
    ]
    for name, value in (inputs or {}).items():
        command += ["--input", f"{name}={value}"]
    result = subprocess.run(command, cwd=cwd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RunCreationError(
            f"create-test-run failed (exit {result.returncode}): {result.stderr}"
        )
    return result.stdout.strip()


def unsandboxed_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    """Environment with the sandbox disabled (the cost-launchpad's recorded deviation)."""
    env = dict(os.environ if base_env is None else base_env)
    env["ARTALIZED_SANDBOX"] = _SANDBOX_DISABLED
    return env


def timed(call: Callable[[], Any]) -> tuple[Any, float]:
    """Run ``call`` and return ``(result, monotonic_seconds)``."""
    started = time.monotonic()
    result = call()
    return result, time.monotonic() - started


def median_or_none(values: Iterable[float | None]) -> float | None:
    """Median of the non-None values, or None when there are none."""
    present = sorted(value for value in values if value is not None)
    if not present:
        return None
    middle = len(present) // 2
    return present[middle] if len(present) % 2 else (present[middle - 1] + present[middle]) / 2


def _seconds_between(start: str | None, end: str | None) -> float | None:
    if not start or not end:
        return None
    try:
        return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()
    except ValueError:
        return None


def aggregate_ledger_by_node_run(ledger_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Sum ledger rows per node_run_id; keep absent-vs-zero as None, never a false 0."""
    by_node_run: dict[str, dict[str, Any]] = {}
    for row in ledger_rows:
        if not row.get("usage_reported"):
            continue
        agg = by_node_run.setdefault(
            row["node_run_id"],
            {column: None for column in USAGE_COLUMNS} | {"reported_cost": None, "served_model": None},
        )
        for column in USAGE_COLUMNS:
            value = row.get(column)
            if value is not None:
                agg[column] = (agg[column] or 0) + value
        if row.get("reported_cost") is not None:
            agg["reported_cost"] = (agg["reported_cost"] or 0) + row["reported_cost"]
        if row.get("served_model"):
            agg["served_model"] = row["served_model"]  # latest invocation wins
    return by_node_run


def _table_exists(connection: sqlite3.Connection, name: str) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def _fallback_aggregate(node_row: dict[str, Any]) -> dict[str, Any]:
    aggregate = {column: node_row.get(column) for column in USAGE_COLUMNS}
    aggregate["reported_cost"] = node_row.get("reported_cost")
    aggregate["served_model"] = node_row.get("served_model")
    return aggregate


def read_run(
    db_path: str | Path, *, run_id: str | None = None, pipeline_id: str | None = None
) -> RunRecord:
    """Read a run: the given run_id, else the latest run of ``pipeline_id``."""
    connection = sqlite3.connect(str(db_path))
    connection.row_factory = sqlite3.Row
    try:
        if run_id is None and pipeline_id is not None:
            latest = connection.execute(
                "SELECT id FROM runs WHERE pipeline_id = ? ORDER BY rowid DESC LIMIT 1",
                (pipeline_id,),
            ).fetchone()
            run_id = latest["id"] if latest else None
        if run_id is None:
            return RunRecord(run_id=None, status=None)
        return _read_known_run(connection, run_id)
    finally:
        connection.close()


def _read_known_run(connection: sqlite3.Connection, run_id: str) -> RunRecord:
    run_row = connection.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
    status = run_row["status"] if run_row else None
    node_rows = [
        dict(row) for row in connection.execute(
            "SELECT * FROM node_runs WHERE run_id = ? ORDER BY rowid", (run_id,)
        ).fetchall()
    ]
    ledger_by_node_run: dict[str, dict[str, Any]] | None = None
    if _table_exists(connection, "node_run_usage"):
        ledger_rows = [
            dict(row) for row in connection.execute(
                "SELECT * FROM node_run_usage WHERE run_id = ? ORDER BY created_at, rowid",
                (run_id,),
            ).fetchall()
        ]
        ledger_by_node_run = aggregate_ledger_by_node_run(ledger_rows)

    nodes: list[NodeMeasurement] = []
    for node_row in node_rows:
        if ledger_by_node_run is None:
            aggregate = _fallback_aggregate(node_row)
        else:
            aggregate = ledger_by_node_run.get(node_row["id"]) or (
                {column: None for column in USAGE_COLUMNS} | {"reported_cost": None, "served_model": None}
            )
        nodes.append(NodeMeasurement(
            key=per_node_key(node_row["node_id"], node_row.get("short_id")),
            node_id=node_row["node_id"],
            short_id=node_row.get("short_id"),
            status=node_row.get("status"),
            usage={column: aggregate.get(column) for column in USAGE_COLUMNS},
            reported_cost=aggregate.get("reported_cost"),
            served_model=aggregate.get("served_model"),
            wall_clock_seconds=_seconds_between(
                node_row.get("start_timestamp"), node_row.get("end_timestamp")
            ),
        ))
    return RunRecord(
        run_id=run_id, status=status, nodes=nodes,
        wall_clock_seconds=_span_seconds(node_rows),
    )


def _span_seconds(node_rows: list[dict[str, Any]]) -> float | None:
    """First node start to last node end; None when either is unavailable."""
    starts = [row["start_timestamp"] for row in node_rows if row.get("start_timestamp")]
    ends = [row["end_timestamp"] for row in node_rows if row.get("end_timestamp")]
    if not starts or not ends:
        return None
    return _seconds_between(min(starts), max(ends))


def total_tokens(record: RunRecord, include_thinking: bool = True) -> int | None:
    """Sum non-null token usage across nodes; None only when nothing was reported."""
    columns = [c for c in USAGE_COLUMNS if include_thinking or c != "usage_thinking_tokens"]
    values = [node.usage.get(c) for node in record.nodes for c in columns]
    present = [value for value in values if value is not None]
    return sum(present) if present else None


def total_cost(record: RunRecord) -> float | None:
    """Sum reported cost over agent-like nodes; None if any of them reported none."""
    agent_like = [n for n in record.nodes if any(v is not None for v in n.usage.values())]
    if any(node.reported_cost is None for node in agent_like):
        return None
    costs = [node.reported_cost for node in agent_like]
    return sum(costs) if costs else None


def _run(command: list[str], cwd: Path | None = None) -> str | None:
    """Stripped stdout, or None when the command cannot run or fails."""
    try:
        result = subprocess.run(
            command, cwd=cwd, check=False, capture_output=True, text=True, timeout=60
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def installed_pack_versions(workspace: Path) -> dict[str, str]:
    """Pack name -> version from installed pack manifests under ``.artalized/packs`` and ``packs-fetched``."""
    versions: dict[str, str] = {}
    manifests = sorted((workspace / ".artalized").glob("packs/*/manifest.json"))
    manifests += sorted((workspace / ".artalized").glob("packs-fetched/*/manifest.json"))
    for manifest_path in manifests:
        try:
            manifest = json.loads(manifest_path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(manifest, dict) and manifest.get("version") is not None:
            versions[str(manifest.get("name") or manifest_path.parent.name)] = str(manifest["version"])
    return versions


def collect_provenance(
    *,
    workspace: Path,
    pipeline_path: Path,
    exercise_name: str,
    served_models_per_node: dict[str, str | None],
    engine_executable: str = "artalized-engine",
    ai_cli_executable: str = "claude",
    framework_versions: dict[str, str] | None = None,
    extra_files: Iterable[Path] = (),
) -> dict[str, Any]:
    """Identify exactly what produced a measurement; failures yield None, never raise."""
    pipeline_file = Path(pipeline_path)
    try:
        content_hash = f"sha256:{sha256_file(pipeline_file)}"
    except OSError:
        content_hash = None
    files: dict[str, str] = {}
    for extra in extra_files:
        try:
            files[str(extra)] = sha256_file(Path(extra))
        except OSError:
            continue
    return {
        "engine_version": _run([engine_executable, "--version"]),
        "pack_versions": installed_pack_versions(Path(workspace)),
        "framework_versions": dict(framework_versions or {}),
        "ai_cli_version": _run([ai_cli_executable, "--version"]),
        "served_models": dict(served_models_per_node),
        "content_hash": content_hash,
        "exercise_name": exercise_name,
        "files": files,
    }

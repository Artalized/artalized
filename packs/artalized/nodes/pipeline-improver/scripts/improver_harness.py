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

"""Harness generator for the pipeline improver.

A harness isolates one or more target nodes from a pipeline under
measurement, replaying every *external* upstream dependency's output from
an earlier recorded run instead of re-executing it. This is what keeps a
hypothesis measurement cheap (only the touched nodes run) and free of the
upstream's own non-determinism (a real agent upstream would otherwise add
noise no comparison should count).

Self-contained (stdlib + PyYAML only), imported the same way as the other
improver scripts: ``sys.path.insert(0, str(Path(__file__).parent))``.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import uuid as uuid_module
from pathlib import Path
from typing import Any

import yaml
from improver_blobs import resolve_output_text

# Fields on a node definition that may carry ${nodes.<up>.<channel>} references
# whose upstream needs to be either included in the harness or replayed.
_REFERENCE_BEARING_FIELDS = ("input", "additional_context", "prompt", "when")
_NODE_REFERENCE_RE = re.compile(r"\$\{nodes\.([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\}")


class HarnessError(Exception):
    """Raised for any harness request that cannot be built safely."""


def recorded_outputs(db_path: str | Path, run_id: str) -> dict[str, str]:
    """Read every node's recorded output from an earlier measurement run.

    ``node_runs.output`` is the single-channel text the engine persisted for
    that node's attempt; this is the private isolated DB an earlier
    measurement created (task 04), not the server's shared state, so
    reading it directly carries no public-API parity concern.
    """
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT node_id, short_id, output FROM node_runs WHERE run_id = ? ORDER BY rowid",
            (run_id,),
        ).fetchall()
    finally:
        conn.close()
    outputs: dict[str, str] = {}
    for row in rows:
        if row["output"] is None:
            continue
        # `node_id` is the storage key -- the node's `uuid:` when it declares
        # one, else its short id -- while a `${nodes.<up>.<channel>}`
        # reference always names the short id. `short_id` (recorded
        # alongside for every node run) is the one this needs to key by.
        key = row["short_id"] or row["node_id"]
        outputs[key] = _extract_output_text(resolve_output_text(db_path, row["output"]))
    return outputs


def _extract_output_text(raw_output: str) -> str:
    """Unwrap a script node's typed-output JSON payload to plain replay text.

    A script node with a single declared ``outputs.<name>: "stdout"`` key
    persists ``{"<name>": "<value>"}``; replaying it verbatim would feed the
    consumer JSON instead of the original stdout line, so the single value
    is unwrapped here. Anything that is not a single-key JSON object of
    that shape is returned unchanged (a plain-text legacy output).
    """
    try:
        parsed = json.loads(raw_output)
    except (json.JSONDecodeError, ValueError):
        return raw_output
    if isinstance(parsed, dict) and len(parsed) == 1:
        return str(next(iter(parsed.values())))
    return raw_output


def _iter_reference_strings(node_def: dict[str, Any]) -> list[str]:
    """Every string value on ``node_def`` that could carry a node reference."""
    strings: list[str] = []
    for field in _REFERENCE_BEARING_FIELDS:
        value = node_def.get(field)
        if isinstance(value, str):
            strings.append(value)
        elif isinstance(value, dict):
            strings.extend(v for v in value.values() if isinstance(v, str))

    retry = node_def.get("retry")
    if isinstance(retry, dict) and isinstance(retry.get("when"), str):
        strings.append(retry["when"])

    return strings


def _external_upstream_references(
    nodes: dict[str, Any], selected: set[str]
) -> dict[str, set[str]]:
    """Map each external upstream node id referenced by a selected node to its channels."""
    external: dict[str, set[str]] = {}
    for node_id in selected:
        node_def = nodes[node_id]
        for text in _iter_reference_strings(node_def):
            for upstream_id, channel in _NODE_REFERENCE_RE.findall(text):
                if upstream_id not in selected:
                    external.setdefault(upstream_id, set()).add(channel)
    return external


def _rewrite_references(text: str, external: set[str]) -> str:
    """Rewrite ``${nodes.<up>.<channel>}`` to ``${nodes.replay_<up>.<channel>}`` for externals."""

    def _replace(match: re.Match[str]) -> str:
        upstream_id, channel = match.group(1), match.group(2)
        if upstream_id in external:
            return f"${{nodes.replay_{upstream_id}.{channel}}}"
        return match.group(0)

    return _NODE_REFERENCE_RE.sub(_replace, text)


def _rewrite_node(node_def: dict[str, Any], external: set[str]) -> dict[str, Any]:
    """Deep-copy ``node_def`` with a fresh uuid and every external reference rewritten."""
    rewritten = json.loads(json.dumps(node_def))
    if "uuid" in rewritten:
        rewritten["uuid"] = str(uuid_module.uuid4())

    for field in _REFERENCE_BEARING_FIELDS:
        value = rewritten.get(field)
        if isinstance(value, str):
            rewritten[field] = _rewrite_references(value, external)
        elif isinstance(value, dict):
            rewritten[field] = {
                key: (_rewrite_references(v, external) if isinstance(v, str) else v)
                for key, v in value.items()
            }

    retry = rewritten.get("retry")
    if isinstance(retry, dict) and isinstance(retry.get("when"), str):
        retry["when"] = _rewrite_references(retry["when"], external)

    return rewritten


def build_harness(
    target_yaml: dict[str, Any],
    node_ids: list[str],
    recorded: dict[str, str],
    replay_dir_name: str | None = None,
) -> dict[str, Any]:
    """Build a new pipeline document isolating ``node_ids`` from ``target_yaml``.

    ``recorded`` maps upstream node id to its recorded output text (task 04's
    or an earlier :func:`recorded_outputs` call's shape). Raises
    :class:`HarnessError` on a selection naming a ``start`` node, an unknown
    node, or an external upstream with no recorded output.

    The returned document embeds the replay payloads directly under a
    ``x_improver_replay_files`` key (path -> content) rather than writing
    them to disk itself, so the caller decides where the harness YAML and its
    sibling replay files land (a session scratch dir).
    """
    pipeline = target_yaml.get("pipeline")
    if not isinstance(pipeline, dict):
        raise HarnessError("target_yaml must have a top-level 'pipeline' mapping")

    nodes = pipeline.get("nodes")
    if not isinstance(nodes, dict):
        raise HarnessError("target pipeline has no 'nodes' mapping")

    if not node_ids:
        raise HarnessError("node_ids must be a non-empty selection")

    selected = set(node_ids)
    for node_id in node_ids:
        if node_id not in nodes:
            raise HarnessError(f"unknown node id in selection: {node_id!r}")
        if nodes[node_id].get("type") == "start":
            raise HarnessError(f"selection may not include a start node: {node_id!r}")

    external = _external_upstream_references(nodes, selected)
    for upstream_id in external:
        if upstream_id not in recorded:
            raise HarnessError(
                f"external upstream {upstream_id!r} has no recorded output to replay"
            )

    target_id = pipeline["id"]
    replay_dir = replay_dir_name or f"{target_id}--harness.replay"

    harness_nodes: dict[str, Any] = {
        "harness_start": {
            "uuid": str(uuid_module.uuid4()),
            "type": "start",
            "run_lane": "main",
        }
    }
    replay_files: dict[str, str] = {}

    for upstream_id, channels in external.items():
        replay_node_id = f"replay_{upstream_id}"
        payload_path = f"{replay_dir}/{upstream_id}.txt"
        replay_files[payload_path] = recorded[upstream_id]
        harness_nodes[replay_node_id] = {
            "uuid": str(uuid_module.uuid4()),
            "type": "script",
            "script": f"cat {payload_path}",
            "outputs": {channel: "stdout" for channel in sorted(channels)},
        }

    for node_id in node_ids:
        harness_nodes[node_id] = _rewrite_node(nodes[node_id], set(external.keys()))

    harness_pipeline: dict[str, Any] = {
        # A pipeline finds its binding by its id, so the harness keeps the target's.
        "id": target_id,
        "nodes": harness_nodes,
    }
    if "pack" in pipeline:
        harness_pipeline["pack"] = pipeline["pack"]
    if "binding_profile" in pipeline:
        harness_pipeline["binding_profile"] = pipeline["binding_profile"]
    if "inputs" in pipeline:
        # ${pipeline.<input>} references are left intact -- trigger inputs
        # still come from the exercise, not from any recorded run.
        harness_pipeline["inputs"] = pipeline["inputs"]

    return {"pipeline": harness_pipeline, "x_improver_replay_files": replay_files}


def _write_harness(harness_doc: dict[str, Any], out_path: Path) -> None:
    replay_files = harness_doc.pop("x_improver_replay_files", {})
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(yaml.safe_dump(harness_doc, sort_keys=False), encoding="utf-8")
    for relative_path, content in replay_files.items():
        payload_path = out_path.parent / relative_path
        payload_path.parent.mkdir(parents=True, exist_ok=True)
        payload_path.write_text(content, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pipeline improver harness generator")
    parser.add_argument("--target", required=True, help="Path to the target pipeline YAML")
    parser.add_argument("--nodes", required=True, help="Comma-separated node ids to isolate")
    parser.add_argument("--state-db", required=True, help="Isolated DB from the recorded run")
    parser.add_argument("--run-id", required=True, help="The recorded run's id")
    parser.add_argument("--out", required=True, help="Path to write the harness YAML")

    args = parser.parse_args(argv)

    target_yaml = yaml.safe_load(Path(args.target).read_text(encoding="utf-8"))
    node_ids = [n.strip() for n in args.nodes.split(",") if n.strip()]
    recorded = recorded_outputs(args.state_db, args.run_id)

    try:
        harness_doc = build_harness(target_yaml, node_ids, recorded)
    except HarnessError as exc:
        print(f"improver_harness: {exc}", flush=True)
        return 1

    _write_harness(harness_doc, Path(args.out))
    print(str(Path(args.out).resolve()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

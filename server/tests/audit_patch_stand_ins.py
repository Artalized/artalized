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

"""Stand-ins for the pipelines and the runner an audit patch goes through (REQ-PIPELINE-109)."""

from __future__ import annotations

import json
import sqlite3

from artalized_server.replay_store import complete_comparison, find_comparison_id, record_sample
from artalized_server.run_audit import AUDIT_ITEM_SHORT_ID
from tests.audit_patch_world import REPORT, AuditPatchWorld


def usable(item: dict, edits: dict, **outputs: object) -> dict:
    """What the verify node of the author pipeline writes for a usable patch."""
    return {
        "patch_id": item["patch_id"],
        "usable": True,
        "reason": "fixed",
        "edits": edits,
        **outputs,
    }


def branch_run(
    world: AuditPatchWorld,
    run_id: str,
    short_id: str,
    index: int,
    status: str,
    tokens: int | None = None,
    **columns: str,
) -> None:
    """A node run of one fan-out branch, with the usage its session reported."""
    node_id = f"items.branches.{index}.nodes.{short_id}"
    row = world.identity.create_node_run(run_id, node_id, short_id=short_id)
    fields = {"status": status, "item_key": f"items/{index}", **columns}
    world.execute(
        f"UPDATE node_runs SET {', '.join(f'{name} = ?' for name in fields)} WHERE id = ?",
        (*fields.values(), row["id"]),
    )
    if tokens is not None:
        report_usage(world, run_id, row["id"], node_id, tokens)


def report_usage(
    world: AuditPatchWorld, run_id: str, node_run_id: str, node_id: str, tokens: int | None
) -> None:
    world.identity.append_invocation_usage(
        run_id=run_id,
        node_run_id=node_run_id,
        node_id=node_id,
        invocation_kind="initial",
        outcome_status="completed",
        usage_reported=tokens is not None,
        usage_input_tokens=tokens,
    )


def started_run(world: AuditPatchWorld, pipeline_id: str) -> str:
    branch = world.store.get_or_create_branch(pipeline_id, "main")
    run_id = world.store.create_run(pipeline_id, branch["id"], "api", "snap-2")["id"]
    world.store.transition_run(run_id, "running")
    return run_id


class Author:
    """Stands in for the author pipeline: records its work list and writes its node runs."""

    def __init__(self, world: AuditPatchWorld) -> None:
        self.world = world
        self.calls: list[dict] = []
        self.run_id = ""
        self.run_status = "completed"
        # {verdict scope: outputs of the verify node, or the reason the author was skipped}
        self.answers: dict[str, object] = {}
        self.before_end = lambda: None
        # Whether each session reports the tokens it was estimated at.
        self.measured = False

    async def __call__(
        self, record: dict, items: list[dict], cap_tokens: int, profile: str | None
    ) -> str:
        self.calls.append({"record": record, "items": items, "cap": cap_tokens, "profile": profile})
        self.run_id = started_run(self.world, "author-pipeline")
        for index, item in enumerate(items):
            answer = self.answers.get(item["scope"])
            if isinstance(answer, str):
                branch_run(
                    self.world, self.run_id, "author", index, "skipped", failure_reason=answer
                )
            elif answer is not None:
                tokens = item["estimate_tokens"] if self.measured else None
                branch_run(self.world, self.run_id, "author", index, "completed", tokens)
                output = json.dumps(answer(item))
                branch_run(self.world, self.run_id, "verify", index, "completed", output=output)
        self.before_end()
        self.world.store.transition_run(self.run_id, self.run_status)
        return self.run_id


class Replays:
    """Stands in for the runner: completes the comparison of a replay with scripted samples."""

    def __init__(self, world: AuditPatchWorld) -> None:
        self.world = world
        self.sources: list[str] = []
        # Tokens per sample of an agent node on either side; None reports no usage.
        self.tokens: dict[str, int | None] = {"a": 100, "b": 50}

    def is_driving(self, _run_id: str) -> bool:
        return False

    async def run_replay(self, _pipeline_id: str, run_id: str, command: list[str]) -> None:
        assert command
        with sqlite3.connect(self.world.db_path) as conn:
            comparison_id = find_comparison_id(conn, run_id)
        conn.close()
        comparison = self.world.store.get_replay_comparison(self.world.project_id, comparison_id)
        source = comparison["source_node_run_id"]
        assert self.world.rows(
            "SELECT steps FROM audit_patches WHERE steps LIKE ?", (f"%{run_id}%",)
        )
        self.sources.append(source)
        node_id = comparison["node_identity"].rsplit("/", 1)[-1]
        is_agent = comparison["node_identity"] == REPORT
        for side, tokens in self.tokens.items():
            for index in range(comparison["samples_per_side"]):
                node_run_id = self.world.identity.create_node_run(
                    run_id, node_id, short_id=node_id, node_type="agent" if is_agent else "script"
                )["id"]
                self.world.identity.transition_node_run(node_run_id, "completed", output="sampled")
                if is_agent:
                    report_usage(self.world, run_id, node_run_id, node_id, tokens)
                with sqlite3.connect(self.world.db_path) as conn:
                    record_sample(
                        conn,
                        comparison_id=comparison_id,
                        side=side,
                        sample_index=index,
                        node_run_id=node_run_id,
                        outcome="completed",
                        total_tokens=tokens if is_agent else None,
                        reported_cost=None,
                        duration_seconds=1.0,
                        output="sampled",
                    )
                conn.close()
        with sqlite3.connect(self.world.db_path) as conn:
            complete_comparison(
                conn,
                comparison_id,
                status="completed",
                fidelity=comparison["fidelity"],
                distribution=None,
                output_diff=None,
            )
        conn.close()
        self.world.store.transition_run(run_id, "completed")


class Judge:
    """Stands in for the auditor pipeline: finds a fault in every item that holds `faulty_text`."""

    def __init__(self, world: AuditPatchWorld) -> None:
        self.world = world
        self.calls: list[dict] = []
        self.faulty_text = "echo wrong"

    async def __call__(
        self, patch: dict, items: list[dict], cap_tokens: int, profile: str | None
    ) -> str:
        self.calls.append({"patch": patch, "items": items, "cap": cap_tokens, "profile": profile})
        run_id = started_run(self.world, "auditor-pipeline")
        for index, item in enumerate(items):
            verdict = {"scope": item["scopes"][0]["scope"], "verdict": "pass", "reason": "right"}
            if self.faulty_text in json.dumps(item):
                verdict |= {"verdict": "finding", "severity": "warn"}
            answer = {"item_id": item["item_id"], "verdicts": [verdict]}
            output = f"```json\n{json.dumps(answer)}\n```"
            branch_run(
                self.world, run_id, AUDIT_ITEM_SHORT_ID, index, "completed", 7, output=output
            )
        self.world.store.transition_run(run_id, "completed")
        return run_id

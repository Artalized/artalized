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
# REQ-PIPELINE-065 AC-003/AC-004/AC-005: benchmarks the SAME agent node
# against a real `claude` CLI invocation in both input-delivery modes --
# read_input (the pre-existing default) and interpolate_inputs (this
# requirement's opt-in) -- recording `cache_read_input_tokens`, total input
# tokens, and wall-clock duration for at least two back-to-back runs of each
# mode, so the recorded numbers (not analysis) determine which mode becomes
# the field's default.
#
# The node's prompt is built through the SAME production code path used at
# runtime (`_build_io_manifest` / `_build_llm_command`) rather than a
# hand-written prompt string, so "the same node" is literal: the only
# difference between the two modes' built commands is whatever
# `interpolate_inputs` actually changes in production.
#
# Usage (run from the `pipeline/` component, with the unified dev venv's
# `artalized-mcp-server` on PATH -- see `./scripts/dev-setup.sh` at the repo
# root):
#
#   uv run python scripts/benchmark_interpolation.py
#   uv run python scripts/benchmark_interpolation.py --runs 3 --model claude-haiku-5-5

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT / "pipeline"))

from artalized_pipeline.models import ContextMode, NodeType, PipelineNode  # noqa: E402
from artalized_pipeline.runner import (  # noqa: E402
    _build_io_manifest,
    _build_llm_command,
    build_mcp_config,
    write_mcp_config_file,
)
from artalized_pipeline.state import SQLiteStateStore  # noqa: E402

DEFAULT_TAG = "REQ-PIPELINE-065-resolved-input-values-interpolated-into-the-agent"
DEFAULT_MODEL = "claude-haiku-5-5"
NODE_STORAGE_KEY = "summarize"
UPSTREAM_KEY = "changelog"


def _synthetic_changelog(target_chars: int) -> str:
    """Generate a synthetic, non-repetitive changelog blob of ~target_chars.

    Representative of the kind of input this requirement targets (a large
    resolved value, e.g. a diff or changelog) -- large enough to be a
    meaningful prompt-cache-prefix and eager-payload test, not just a few
    words.
    """
    lines = []
    entry_templates = [
        "- fix(pipeline-{n}): correct handling of node input resolution edge case {n}",
        "- feat(server-{n}): add endpoint for querying run status by tag {n}",
        "- docs(ui-{n}): clarify the auth-gate rendering behavior for target {n}",
        "- refactor(engine-{n}): simplify the dispatch loop's retry accounting {n}",
        "- test(runner-{n}): cover the fan-out interior branch identity path {n}",
        "- chore(deps-{n}): bump transitive dependency pin for package {n}",
    ]
    n = 0
    total = 0
    while total < target_chars:
        template = entry_templates[n % len(entry_templates)]
        line = template.format(n=n)
        lines.append(line)
        total += len(line) + 1
        n += 1
    return "\n".join(lines)


@dataclass
class RunResult:
    mode: str
    run_index: int
    ok: bool
    wall_clock_ms: float
    cache_read_input_tokens: int | None = None
    cache_creation_input_tokens: int | None = None
    input_tokens: int | None = None
    total_input_tokens: int | None = None
    duration_api_ms: int | None = None
    error: str | None = None

    def total_input(self) -> int | None:
        if (
            self.input_tokens is None
            or self.cache_read_input_tokens is None
            or self.cache_creation_input_tokens is None
        ):
            return None
        return self.input_tokens + self.cache_read_input_tokens + self.cache_creation_input_tokens


def _build_node(interpolate: bool) -> PipelineNode:
    return PipelineNode(
        id=NODE_STORAGE_KEY,
        type=NodeType.AGENT,
        prompt=(
            "Read the changelog provided below and reply with exactly one sentence "
            "summarizing it. Reply with only that sentence -- no preamble, no tool-call "
            "narration, no markdown formatting."
        ),
        input_map={UPSTREAM_KEY: "${nodes.begin.output}"},
        context=ContextMode.FRESH,
        interpolate_inputs=interpolate,
    )


def _run_once(
    *,
    mode: str,
    run_index: int,
    node: PipelineNode,
    changelog: str,
    model: str,
    db_path: Path,
    timeout_s: int,
    isolated_cwd: Path,
) -> RunResult:
    run_id = f"bench-{mode}-{run_index}-{uuid.uuid4().hex[:8]}"

    # Write the resolved value to run_variables exactly as the real engine's
    # dispatch loop does (engine.py's `resolved_inputs` write), so a
    # read_input-mode run can actually retrieve it -- and an interpolate-mode
    # run has it available too, matching production's unconditional write.
    store = SQLiteStateStore(db_path)
    store.set_variable(
        run_id,
        f"nodes.{NODE_STORAGE_KEY}.input",
        UPSTREAM_KEY,
        changelog,
        "string",
    )

    interpolated_inputs = {UPSTREAM_KEY: changelog} if mode == "interpolate" else None
    io_manifest = _build_io_manifest(node, REPO_ROOT, interpolated_inputs)

    with tempfile.TemporaryDirectory(prefix="artalized-bench-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        mcp_config = build_mcp_config(run_id, NODE_STORAGE_KEY, db_path)
        mcp_path = write_mcp_config_file(mcp_config, tmp_path)

        cmd = _build_llm_command(
            ai_tool="claude",
            skill=None,
            model_id=model,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            inline_prompt=node.prompt,
            io_manifest=io_manifest,
            streaming=False,
        )
        # Request the single-shot JSON result (usage stats) instead of the
        # default plain-text output. Not part of the production command --
        # the running pipeline uses streaming/blocking text, never
        # `--output-format json` -- this flag exists only so the benchmark
        # can read `usage.*` and `duration_ms` back out.
        insert_at = cmd.index("-p")
        cmd = cmd[:insert_at] + ["--output-format", "json"] + cmd[insert_at:]

        started = time.perf_counter()
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                # Isolated, project-file-free cwd: without this the CLI picks
                # up this monorepo's own (large) CLAUDE.md / .claude/rules
                # dev-instruction content as fixed session overhead, swamping
                # the signal from the node's own prompt with tens of
                # thousands of unrelated tokens. A real target workspace
                # invoked by the engine typically carries far less project
                # context than this framework repository does, so an
                # isolated cwd is the more representative comparison, not a
                # less realistic one.
                cwd=str(isolated_cwd),
            )
        except subprocess.TimeoutExpired:
            elapsed_ms = (time.perf_counter() - started) * 1000
            return RunResult(
                mode=mode,
                run_index=run_index,
                ok=False,
                wall_clock_ms=elapsed_ms,
                error=f"timed out after {timeout_s}s",
            )
        elapsed_ms = (time.perf_counter() - started) * 1000

        if completed.returncode != 0:
            return RunResult(
                mode=mode,
                run_index=run_index,
                ok=False,
                wall_clock_ms=elapsed_ms,
                error=f"exit {completed.returncode}: {completed.stderr[-2000:]}",
            )
        try:
            payload = json.loads(completed.stdout)
        except json.JSONDecodeError as exc:
            return RunResult(
                mode=mode,
                run_index=run_index,
                ok=False,
                wall_clock_ms=elapsed_ms,
                error=f"non-JSON stdout ({exc}): {completed.stdout[-500:]}",
            )

        usage = payload.get("usage", {})
        return RunResult(
            mode=mode,
            run_index=run_index,
            ok=True,
            wall_clock_ms=elapsed_ms,
            cache_read_input_tokens=usage.get("cache_read_input_tokens"),
            cache_creation_input_tokens=usage.get("cache_creation_input_tokens"),
            input_tokens=usage.get("input_tokens"),
            duration_api_ms=payload.get("duration_api_ms"),
        )


def _render_markdown(
    *,
    results: list[RunResult],
    model: str,
    changelog_chars: int,
    runs_per_mode: int,
) -> str:
    lines = [
        "# Benchmark Results: REQ-PIPELINE-065",
        "",
        "Generated by `pipeline/scripts/benchmark_interpolation.py`. Exercises the SAME agent "
        "node (built through the production `_build_io_manifest` / `_build_llm_command` code "
        "path) against the real `claude` CLI in both input-delivery modes, "
        f"{runs_per_mode} runs per mode back to back, per AC-003/AC-004.",
        "",
        "## Setup",
        "",
        f"- Model: `{model}`",
        f"- Interpolated/resolved value size: {changelog_chars:,} characters "
        "(synthetic multi-line changelog text)",
        f"- Runs per mode: {runs_per_mode} (back to back, mode not interleaved)",
        "- Node: single `agent` node, inline `prompt:`, one declared input key "
        f"(`{UPSTREAM_KEY}`), no declared outputs",
        "",
        "## Results",
        "",
    ]
    for mode, label in (
        ("read_input", "read_input mode (default, interpolate_inputs: false)"),
        ("interpolate", "interpolate mode (interpolate_inputs: true)"),
    ):
        lines += [f"### {label}", ""]
        lines += [
            "| Run | cache_read_input_tokens | cache_creation_input_tokens | input_tokens | "
            "total_input_tokens | wall_clock_ms | duration_api_ms |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ]
        for r in [r for r in results if r.mode == mode]:
            if not r.ok:
                lines.append(
                    f"| {r.run_index} | FAILED: {r.error} | | | | {r.wall_clock_ms:.0f} | |"
                )
                continue
            lines.append(
                f"| {r.run_index} | {r.cache_read_input_tokens} | "
                f"{r.cache_creation_input_tokens} | {r.input_tokens} | "
                f"{r.total_input()} | {r.wall_clock_ms:.0f} | {r.duration_api_ms} |"
            )
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=2, help="Runs per mode (>=2 for AC-004)")
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--changelog-chars", type=int, default=20_000)
    parser.add_argument("--timeout", type=int, default=120, help="Per-run subprocess timeout (s)")
    parser.add_argument(
        "--output",
        type=Path,
        default=REPO_ROOT / "benchmark-results" / DEFAULT_TAG / "benchmark-results.md",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=None,
        help="SQLite state DB path (default: a fresh temp file, never the real ~/.artalized/state.db)",
    )
    args = parser.parse_args()

    if args.runs < 2:
        print("--runs must be >= 2 (AC-004 requires back-to-back runs per mode)", file=sys.stderr)
        return 2

    changelog = _synthetic_changelog(args.changelog_chars)

    with (
        tempfile.TemporaryDirectory(prefix="artalized-bench-db-") as tmp_db_dir,
        tempfile.TemporaryDirectory(prefix="artalized-bench-cwd-") as tmp_cwd_dir,
    ):
        db_path = args.db_path or (Path(tmp_db_dir) / "bench-state.db")
        isolated_cwd = Path(tmp_cwd_dir)

        results: list[RunResult] = []
        for mode in ("read_input", "interpolate"):
            node = _build_node(interpolate=(mode == "interpolate"))
            for run_index in range(1, args.runs + 1):
                print(f"[{mode}] run {run_index}/{args.runs}...", file=sys.stderr)
                result = _run_once(
                    mode=mode,
                    run_index=run_index,
                    node=node,
                    changelog=changelog,
                    model=args.model,
                    db_path=db_path,
                    timeout_s=args.timeout,
                    isolated_cwd=isolated_cwd,
                )
                results.append(result)
                status = "ok" if result.ok else f"FAILED ({result.error})"
                print(f"  -> {status}, wall_clock={result.wall_clock_ms:.0f}ms", file=sys.stderr)

    markdown = _render_markdown(
        results=results,
        model=args.model,
        changelog_chars=args.changelog_chars,
        runs_per_mode=args.runs,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(markdown)
    print(f"\nWrote {args.output}", file=sys.stderr)

    if any(not r.ok for r in results):
        print("One or more runs failed -- see the output file for details.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

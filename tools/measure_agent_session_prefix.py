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

"""Measure the per-turn prefix an agent node's Claude Code session loads, per isolation mode.

Reproduces the isolation-probe table of the pipeline authoring handbook
(``doc/pipeline-authoring.md#agent-session-context``). Measurement tooling, not
engine code: it runs ``claude -p <tiny prompt> --output-format json`` once per
mode and prints the handbook's markdown table -- mode, prefix tokens, and what
still loads. Prefix tokens are input plus cache-creation plus cache-read tokens
of that one call.

The modes, cumulative:

==========================  ===================================================
``ambient``                 no flags: everything the workspace and user load
``isolated``                the engine's own isolation flags
``isolated-tools``          plus a declared built-in tool set (``--tools``)
``isolated-tools-no-memory``  plus ``CLAUDE_CODE_DISABLE_AUTO_MEMORY=1``
``isolated-minimal-prompt``   plus ``--system-prompt`` replacing Claude Code's default prompt
==========================  ===================================================

The last mode is REQ-EXTENSION-096's replaced-prompt comparison: the engine passes no
``--system-prompt`` today, so the mode measures what replacing the default would save. Its
prefix says nothing about whether a node still produces its effects; the live probe run
(``tests/benchmarks/implement_probe``) decides adoption.

The isolation flags are imported from the engine, never restated, so the probe
always measures what the engine actually passes. ``--cwd`` matters: ancestor
instruction files and the per-project auto-memory index depend on the directory
the session starts in. ``--describe`` adds a second turn to each session asking
the model what it can see, filling the "what still loads" column; without it the
column says so. The model's answer is self-report, read it as a pointer to what
to check, not as a measurement. One sample per mode: re-run before quoting a
figure that moved.

``--engine-blocks`` measures instead what the engine adds around an agent node's own brief
(REQ-PIPELINE-118). It builds the reference node of ``pipeline/tests/test_engine_prompt_budget.py``
through the engine's real run path and runs four isolated sessions, each adding one block, so the
difference between neighbours is that block's live prefix cost:

==========================  ===================================================
``brief``                   the node's own 1.1 KB brief alone
``manifest``                plus the I/O manifest the engine composes ahead of it
``engine-mcp-deferred``     plus the artalized MCP server with every tool deferred
``reference``               the real command: ``write_output`` loaded up front
==========================  ===================================================

The MCP server framing the CLI generates for ``--mcp-config`` (deferred-tool listing and any
server notice) cannot be separated from the deferred listing by differencing, so the two share
one row.
"""

import argparse
import datetime
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.assistant_backends.claude_code import (
    CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE,
    CLAUDE_ISOLATION_FLAGS,
)
from artalized_pipeline.runner import ALWAYS_LOAD_TOOLS_ENV_VAR

REPO_ROOT = Path(__file__).resolve().parent.parent

#: The module defining the reference node. REQ-PIPELINE-118 keeps the reference in its budget
#: test so it does not change when a pipeline does; ``--engine-blocks`` measures that same node.
REFERENCE_MODULE_PATH = REPO_ROOT / "pipeline" / "tests" / "test_engine_prompt_budget.py"

#: The fixed prompt every mode is measured with: the smallest call that still starts a session.
PROBE_PROMPT = "Reply with the single word: ok"

#: The second turn ``--describe`` adds, asking for each item the handbook's rules govern.
DESCRIBE_PROMPT = (
    "Answer in one line per item, terse, 'none' when absent: "
    "1) skills listed to you; 2) agent or subagent types listed to you; "
    "3) memory or project instruction content in your context (name the files); "
    "4) the tools you can call."
)

AUTO_MEMORY_VARIABLE = CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE

#: The replacement system prompt the ``isolated-minimal-prompt`` mode passes with ``--system-prompt``.
#: Deliberately minimal: it states the role and the tool discipline, nothing the engine's own
#: per-node brief and I/O manifest already say.
MINIMAL_SYSTEM_PROMPT = (
    "You are an automated pipeline agent. Do exactly the task in the user message with the "
    "tools you are given, then stop. Do not ask questions unless a tool for asking is provided."
)

NOT_DESCRIBED = "not described (run with --describe)"

#: Runs one command and returns its completed process; ``subprocess.run`` in production.
Runner = Callable[..., subprocess.CompletedProcess]


@dataclass(frozen=True)
class ProbeMode:
    """One row of the table: how the session is started."""

    name: str
    label: str
    isolate: bool
    declare_tools: bool
    disable_auto_memory: bool
    replace_system_prompt: bool = False


MODES: tuple[ProbeMode, ...] = (
    ProbeMode("ambient", "Ambient (no flags)", False, False, False),
    ProbeMode("isolated", "Isolated: the engine's isolation flags", True, False, False),
    ProbeMode("isolated-tools", "Isolated plus a declared tool set", True, True, False),
    ProbeMode(
        "isolated-tools-no-memory",
        f"Isolated plus a declared tool set plus `{AUTO_MEMORY_VARIABLE}=1`",
        True,
        True,
        True,
    ),
    ProbeMode(
        "isolated-minimal-prompt",
        f"Isolated, tools, `{AUTO_MEMORY_VARIABLE}=1` plus a replaced system prompt",
        True,
        True,
        True,
        replace_system_prompt=True,
    ),
)


@dataclass(frozen=True)
class ModeResult:
    """What one mode measured."""

    mode: ProbeMode
    prefix_tokens: int
    still_loads: str


class ProbeError(RuntimeError):
    """A ``claude`` invocation failed, timed out or returned no usable result."""


def session_flags(mode: ProbeMode, tools: Sequence[str]) -> list[str]:
    """Return the flags that bound what ``mode``'s session loads, as the engine composes them."""
    flags: list[str] = []
    if mode.isolate:
        flags += list(CLAUDE_ISOLATION_FLAGS)
    if mode.declare_tools:
        flags += ["--tools", ",".join(tools)]
    if mode.replace_system_prompt:
        flags += ["--system-prompt", MINIMAL_SYSTEM_PROMPT]
    return flags


def build_command(
    mode: ProbeMode, *, prompt: str, model: str, tools: Sequence[str], resume: str | None = None
) -> list[str]:
    """Return the ``claude`` argv for one turn of ``mode``; ``resume`` continues a session."""
    command = ["claude", "-p", prompt, "--output-format", "json", "--model", model]
    if resume is not None:
        command += ["--resume", resume]
    return command + session_flags(mode, tools)


def mode_environment(mode: ProbeMode, base: Mapping[str, str]) -> dict[str, str]:
    """Return ``base`` with the auto-memory switch set only where ``mode`` asks for it."""
    environment = {key: value for key, value in base.items() if key != AUTO_MEMORY_VARIABLE}
    if mode.disable_auto_memory:
        environment[AUTO_MEMORY_VARIABLE] = "1"
    return environment


def prefix_tokens(result: Mapping) -> int:
    """Return input plus cache-creation plus cache-read tokens of a ``claude`` JSON result."""
    usage = result.get("usage") or {}
    return sum(
        int(usage.get(key) or 0)
        for key in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")
    )


def _invoke(
    command: list[str], *, environment: dict[str, str], cwd: Path, timeout: float, runner: Runner
) -> dict:
    """Run one ``claude`` turn and return its parsed JSON result."""
    try:
        completed = runner(
            command, cwd=cwd, env=environment, capture_output=True, text=True, timeout=timeout
        )
    except subprocess.TimeoutExpired as error:
        raise ProbeError(f"claude timed out after {timeout}s: {' '.join(command)}") from error
    if completed.returncode != 0:
        raise ProbeError(f"claude exited {completed.returncode}: {completed.stderr.strip()}")
    try:
        result = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise ProbeError(f"claude printed no JSON result: {completed.stdout[:200]!r}") from error
    if result.get("is_error"):
        raise ProbeError(f"claude reported an error: {result.get('result')!r}")
    return result


def measure_mode(mode: ProbeMode, args: argparse.Namespace, runner: Runner) -> ModeResult:
    """Measure ``mode``'s prefix and, with ``--describe``, ask what still loads."""
    tools = _tool_list(args.tools)
    environment = mode_environment(mode, os.environ)
    probe = _invoke(
        build_command(mode, prompt=PROBE_PROMPT, model=args.model, tools=tools),
        environment=environment,
        cwd=args.cwd,
        timeout=args.timeout,
        runner=runner,
    )
    still_loads = NOT_DESCRIBED
    if args.describe:
        described = _invoke(
            build_command(
                mode,
                prompt=DESCRIBE_PROMPT,
                model=args.model,
                tools=tools,
                resume=probe.get("session_id"),
            ),
            environment=environment,
            cwd=args.cwd,
            timeout=args.timeout,
            runner=runner,
        )
        still_loads = _one_line(str(described.get("result", "")))
    return ModeResult(mode=mode, prefix_tokens=prefix_tokens(probe), still_loads=still_loads)


def render_table(results: Sequence[ModeResult]) -> str:
    """Return the handbook's markdown table for ``results``."""
    lines = ["| Mode | Prefix | What still loads |", "| --- | --- | --- |"]
    lines += [
        f"| {result.mode.label} | {_kilotokens(result.prefix_tokens)} | {result.still_loads} |"
        for result in results
    ]
    return "\n".join(lines)


def render_header(
    *, version: str, model: str, cwd: Path, tools: Sequence[str], today: datetime.date
) -> str:
    """Return the conditions a table was measured under, printed above it."""
    return (
        f"Measured {today.isoformat()} with Claude Code {version}, "
        f"`claude -p --model {model} --output-format json`, cwd `{cwd}`, "
        f"declared tools `{','.join(tools)}`; prefix = input + cache-creation + cache-read tokens, "
        f"one sample per mode."
    )


def claude_version(runner: Runner, timeout: float) -> str:
    """Return ``claude --version``'s output, the first line."""
    try:
        completed = runner(["claude", "--version"], capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ProbeError(f"claude --version failed: {error}") from error
    if completed.returncode != 0:
        raise ProbeError(
            f"claude --version exited {completed.returncode}: {completed.stderr.strip()}"
        )
    return completed.stdout.strip().splitlines()[0] if completed.stdout.strip() else "unknown"


def _tool_list(raw: str) -> list[str]:
    return [tool.strip() for tool in raw.split(",") if tool.strip()]


def _kilotokens(tokens: int) -> str:
    return f"{tokens / 1000:.1f}k"


def _one_line(text: str) -> str:
    """Collapse a multi-line answer into one table cell."""
    return "; ".join(line.strip() for line in text.splitlines() if line.strip()).replace("|", "/")


def parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--model", default="haiku", help="Model alias passed to claude (default: haiku)"
    )
    parser.add_argument(
        "--cwd",
        type=Path,
        default=REPO_ROOT,
        help="Directory each session starts in; ancestor files and auto-memory depend on it (default: the repo)",
    )
    parser.add_argument(
        "--tools",
        default="Read,Bash",
        help="Declared tool set for the tool modes (default: Read,Bash)",
    )
    parser.add_argument(
        "--describe",
        action="store_true",
        help="Add a turn per mode asking what the session can see",
    )
    parser.add_argument(
        "--timeout", type=float, default=300.0, help="Seconds per claude call (default: 300)"
    )
    parser.add_argument(
        "--engine-blocks",
        action="store_true",
        help="Measure what the engine adds around the reference node's brief instead of the modes",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Where --engine-blocks writes its MCP configs (default: a fresh temporary directory)",
    )
    args = parser.parse_args(argv)
    if args.engine_blocks:
        args.work_dir = (
            Path(tempfile.mkdtemp(prefix="engine-blocks-"))
            if args.work_dir is None
            else args.work_dir
        ).resolve()
    if not _tool_list(args.tools):
        parser.error("--tools must name at least one tool")
    return args


@dataclass(frozen=True)
class EngineVariant:
    """One session of the engine-blocks measurement: a name, what it adds and its argv."""

    name: str
    label: str
    command: list[str]


@dataclass(frozen=True)
class EngineBlockResult:
    """The prefix of one variant and what it adds over the variant before it."""

    variant: EngineVariant
    prefix_tokens: int
    added_tokens: int | None


def load_reference_module():
    """Load the budget test's module by path, so only ``--engine-blocks`` needs pytest and the server.

    Loaded under a private name rather than imported as ``tests.<module>``, which any other
    ``tests`` package on ``sys.path`` would shadow.
    """
    spec = importlib.util.spec_from_file_location(
        "engine_prompt_budget_reference", REFERENCE_MODULE_PATH
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _engine_server_config(reference_config: Mapping, *, load_up_front: bool) -> dict:
    """Return the engine's MCP config for the reference node, optionally with every tool deferred."""
    server = json.loads(json.dumps(reference_config["mcpServers"]["artalized"]))
    if not load_up_front:
        server.pop("alwaysLoad", None)
        server["env"].pop(ALWAYS_LOAD_TOOLS_ENV_VAR, None)
    return {"mcpServers": {"artalized": server}}


def build_engine_variants(*, model: str, work_dir: Path) -> list[EngineVariant]:
    """Build the four sessions of the engine-blocks measurement from the engine's own command.

    The reference node's argv and MCP config come from the engine's real run path, so the
    measured session carries exactly what the engine passes; each earlier variant drops one block.
    """
    work_dir.mkdir(parents=True, exist_ok=True)
    reference = load_reference_module()
    captured = reference._run_node(reference._reference_node(), work_dir)
    prompt = captured["prompt"]
    base = [
        "claude",
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        model,
        *CLAUDE_ISOLATION_FLAGS,
    ]

    def _mcp_flags(name: str, *, load_up_front: bool) -> list[str]:
        config_path = work_dir / f"mcp-{name}.json"
        config_path.write_text(
            json.dumps(_engine_server_config(captured["mcp_config"], load_up_front=load_up_front)),
            encoding="utf-8",
        )
        return ["--mcp-config", str(config_path), "--allowedTools", "mcp__artalized"]

    return [
        EngineVariant(
            "brief", "the node's own brief alone", [*base, "-p", reference.REFERENCE_BRIEF]
        ),
        EngineVariant("manifest", "plus the I/O manifest", [*base, "-p", prompt]),
        EngineVariant(
            "engine-mcp-deferred",
            "plus the artalized MCP server, every tool deferred",
            [*base, *_mcp_flags("deferred", load_up_front=False), "-p", prompt],
        ),
        EngineVariant(
            "reference",
            "the real command: write_output loaded up front",
            [*base, *_mcp_flags("reference", load_up_front=True), "-p", prompt],
        ),
    ]


def first_turn_prefix(stdout: str) -> int:
    """Return the prefix tokens of the first model turn in a ``stream-json`` transcript.

    An engine-added block is paid on every turn, but a later turn also re-reads whatever the
    model did in between (tool calls, tool results), so only the first turn isolates the
    block. The first ``assistant`` event carries that turn's message-start usage.
    """
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict) and event.get("type") == "assistant":
            return prefix_tokens(event.get("message") or {})
    raise ProbeError("claude printed no assistant turn to measure")


def _first_turn(
    command: list[str], *, environment: dict[str, str], cwd: Path, timeout: float, runner: Runner
) -> int:
    """Run one ``stream-json`` session and return its first turn's prefix."""
    try:
        completed = runner(
            command, cwd=cwd, env=environment, capture_output=True, text=True, timeout=timeout
        )
    except subprocess.TimeoutExpired as error:
        raise ProbeError(f"claude timed out after {timeout}s: {' '.join(command)}") from error
    if completed.returncode != 0:
        raise ProbeError(f"claude exited {completed.returncode}: {completed.stderr.strip()}")
    return first_turn_prefix(completed.stdout)


def measure_engine_blocks(args: argparse.Namespace, runner: Runner) -> list[EngineBlockResult]:
    """Run every engine-blocks variant once and difference each against the one before."""
    variants = build_engine_variants(model=args.model, work_dir=args.work_dir)
    results: list[EngineBlockResult] = []
    previous: int | None = None
    for variant in variants:
        tokens = _first_turn(
            variant.command,
            environment=dict(os.environ),
            cwd=args.cwd,
            timeout=args.timeout,
            runner=runner,
        )
        results.append(
            EngineBlockResult(
                variant=variant,
                prefix_tokens=tokens,
                added_tokens=None if previous is None else tokens - previous,
            )
        )
        previous = tokens
    return results


def render_engine_header(*, version: str, model: str, cwd: Path, today: datetime.date) -> str:
    """Return the conditions an engine-blocks table was measured under, printed above it."""
    return (
        f"Measured {today.isoformat()} with Claude Code {version}, "
        f"`claude -p --model {model} --output-format stream-json` with the engine's isolation flags, "
        f"cwd `{cwd}`, the reference node of pipeline/tests/test_engine_prompt_budget.py; "
        f"prefix = input + cache-creation + cache-read tokens of the first turn, one sample per session."
    )


def render_engine_table(results: Sequence[EngineBlockResult]) -> str:
    """Return the markdown table of live prefix per variant and what each block adds."""
    lines = ["| Session | Prefix | Added by this block |", "| --- | --- | --- |"]
    lines += [
        f"| {result.variant.name}: {result.variant.label} | {result.prefix_tokens} | "
        f"{'-' if result.added_tokens is None else result.added_tokens} |"
        for result in results
    ]
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None, runner: Runner = subprocess.run) -> int:
    args = parse_arguments(argv)
    exit_status = 0
    try:
        version = claude_version(runner, args.timeout)
        results = (
            measure_engine_blocks(args, runner)
            if args.engine_blocks
            else [measure_mode(mode, args, runner) for mode in MODES]
        )
    except ProbeError as error:
        print(f"error: {error}", file=sys.stderr)
        exit_status = 1
    else:
        if args.engine_blocks:
            header = render_engine_header(
                version=version, model=args.model, cwd=args.cwd, today=datetime.date.today()
            )
        else:
            header = render_header(
                version=version,
                model=args.model,
                cwd=args.cwd,
                tools=_tool_list(args.tools),
                today=datetime.date.today(),
            )
        print(header)
        print()
        print(render_engine_table(results) if args.engine_blocks else render_table(results))
    return exit_status


if __name__ == "__main__":
    sys.exit(main())

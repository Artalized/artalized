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

"""Entry point for artalized-mock-agent CLI.

Reads scenario YAML files, streams stdout lines progressively, evaluates
branch conditions against input content, and invokes MCP tools via the
stdio server.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

from .effects import EFFECT_TOOL, EffectError, apply_effect, input_values
from .mcp_client import McpClient, McpClientError
from .scenario import Step, evaluate_branches, load_scenario

_INPUT_PREVIEW_LENGTH = 100


def _resolve_scenario_path(skill: str) -> Path:
    """Resolve the mock workflow YAML path from a skill reference.

    The skill format is ``mock:<workflow-name>``. The workflow file is located
    at ``<workspace>/mock-workflows/<name>.yaml`` (REQ-PIPELINE-039 AC-007).
    The legacy ``scenarios/`` directory is no longer consulted.

    Args:
        skill: Skill reference in format ``mock:<name>``.

    Returns:
        Path to the mock workflow YAML file.

    Raises:
        SystemExit: If the skill format is invalid, git toplevel cannot be
            determined, or the workflow file does not exist.
    """
    if ":" not in skill:
        print(f"error: invalid skill format '{skill}'; expected 'mock:<name>'", file=sys.stderr)
        sys.exit(1)

    prefix, name = skill.split(":", 1)
    if prefix != "mock":
        print(f"error: skill prefix must be 'mock', got '{prefix}'", file=sys.stderr)
        sys.exit(1)

    # First: look relative to CWD so that demo workspaces (which are not
    # git repositories) can ship mock workflow files alongside their pipelines.
    cwd_workflow = Path.cwd() / "mock-workflows" / f"{name}.yaml"
    if cwd_workflow.exists():
        return cwd_workflow.resolve()

    # Deployed-workspace lookup: target workspaces install mock workflows
    # under ``.artalized/mock-workflows/<name>.yaml``.
    deployed_workflow = Path.cwd() / ".artalized" / "mock-workflows" / f"{name}.yaml"
    if deployed_workflow.exists():
        return deployed_workflow.resolve()

    # Fallback: locate mock workflows at the git repository root.  This is the
    # path used when the agent is invoked directly inside a git checkout.
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            check=True,
        )
        project_root = Path(result.stdout.strip())
    except (subprocess.CalledProcessError, FileNotFoundError):
        print(
            f"error: mock workflow not found at {cwd_workflow} and could not "
            "determine git toplevel directory",
            file=sys.stderr,
        )
        sys.exit(1)

    workflow_path = project_root / "mock-workflows" / f"{name}.yaml"
    if not workflow_path.exists():
        print(f"error: mock workflow not found at {workflow_path}", file=sys.stderr)
        sys.exit(1)

    return workflow_path


def _substitute_template_vars(
    value: object,
    input_content: str,
    human_response: str = "",
) -> object:
    """Recursively substitute template variables in args values.

    Replaces ${input} with the full input content, ${input_preview} with a
    100-character truncation, and ${human_response} with the most recent
    human_input tool result (empty string if no human_input call has
    completed yet).

    Args:
        value: The value to process (may be string, dict, list, or scalar).
        input_content: Raw content of the input file.
        human_response: Text returned by the most recent human_input call.

    Returns:
        Value with template variables substituted.
    """
    if isinstance(value, str):
        preview = input_content[:_INPUT_PREVIEW_LENGTH]
        result = value.replace("${input}", input_content)
        result = result.replace("${input_preview}", preview)
        result = result.replace("${human_response}", human_response)
        for name, input_value in input_values(input_content).items():
            result = result.replace("${" + name + "}", input_value)
        return result
    if isinstance(value, dict):
        return {
            k: _substitute_template_vars(v, input_content, human_response) for k, v in value.items()
        }
    if isinstance(value, list):
        return [_substitute_template_vars(item, input_content, human_response) for item in value]
    return value


def _extract_text_content(result: dict) -> str:
    """Extract the concatenated text content from an MCP tool result.

    MCP tool results carry their payload as a list of content blocks; only
    blocks of type "text" contribute to the returned string.

    Args:
        result: The result dict returned by McpClient.call_tool.

    Returns:
        Concatenated text of all text content blocks (empty string if none).
    """
    content = result.get("content", [])
    if not isinstance(content, list):
        return ""

    texts = [
        str(block.get("text", ""))
        for block in content
        if isinstance(block, dict) and block.get("type") == "text"
    ]
    return "\n".join(texts)


def _stream_stdout(lines: list[str], delay_ms: int, input_content: str = "") -> None:
    """Emit stdout lines progressively with a configurable delay.

    Template variables (${input}, ${input_preview}) are substituted before
    printing so downstream nodes receive realistic content.

    Args:
        lines: Ordered list of strings to emit.
        delay_ms: Inter-line delay in milliseconds.
        input_content: Raw input content for template substitution.
    """
    delay_s = delay_ms / 1000.0
    for i, line in enumerate(lines):
        resolved = _substitute_template_vars(line, input_content)
        print(resolved, flush=True)
        if i < len(lines) - 1:
            time.sleep(delay_s)


def _execute_steps(
    steps: list[Step],
    mcp_client: McpClient | None,
    input_content: str,
    stdout_delay_ms: int = 100,
) -> None:
    """Execute branch steps by invoking MCP tools.

    The text result of a ``human_input`` call is captured and exposed to
    subsequent steps as the ``${human_response}`` template variable (latest
    response wins for multi-turn scenarios).

    REQ-PIPELINE-059: when a step declares its own ``stdout`` lines, they are
    streamed immediately before that step's tool call, so scripted
    reasoning/tool-call output can interleave with ``human_input`` turns
    instead of all being emitted up front (see ``run()``'s leading-stdout
    emission, which still covers scenario-/branch-level ``stdout``).

    Args:
        steps: Ordered list of steps to execute.
        mcp_client: Active MCP client, or None if no --mcp-config was provided.
        input_content: Raw input content for template substitution.
        stdout_delay_ms: Inter-line delay in milliseconds for step-level stdout.

    Raises:
        SystemExit: If an MCP tool call fails.
    """
    human_response = ""
    for step in steps:
        if step.stdout:
            _stream_stdout(step.stdout, stdout_delay_ms, input_content)

        args = _substitute_template_vars(step.args, input_content, human_response)
        if not isinstance(args, dict):
            args = {}

        if step.tool == EFFECT_TOOL:
            try:
                apply_effect(args)
            except EffectError as e:
                print(f"error: mock effect failed: {e}", file=sys.stderr)
                sys.exit(1)
            continue

        if mcp_client is None:
            print(
                f"warning: skipping tool '{step.tool}' — no --mcp-config provided",
                file=sys.stderr,
            )
            continue

        try:
            result = mcp_client.call_tool(step.tool, args)
        except McpClientError as e:
            print(f"error: MCP tool '{step.tool}' failed: {e}", file=sys.stderr)
            sys.exit(1)

        if step.tool == "human_input" and isinstance(result, dict):
            human_response = _extract_text_content(result)


def run_inline_prompt(
    prompt: str,
    input_path: Path,
    output_path: Path | None,
) -> None:
    """Execute the mock agent for an inline-prompt invocation.

    Produces a deterministic output without loading a scenario file, enabling
    inline-prompt pipeline nodes to be exercised in CI and demo runs.

    Args:
        prompt: The inline prompt text passed via ``--prompt``.
        input_path: Path to the input file.
        output_path: Path to write final output.
    """
    input_content = input_path.read_text(encoding="utf-8")
    print(f"[mock-inline-prompt] {prompt}", flush=True)

    if output_path:
        output_path.write_text(input_content, encoding="utf-8")


def run(
    skill: str,
    input_path: Path,
    output_path: Path | None,
    mcp_config_path: Path | None,
    workflow_file: Path | None = None,
) -> None:
    """Execute the mock agent for a single skill-based invocation.

    Args:
        skill: Skill reference (mock:<name>).
        input_path: Path to the input file.
        output_path: Path to write final output.
        mcp_config_path: Path to MCP server config JSON.
        workflow_file: Mock workflow the caller already resolved. The engine
            resolves the file through the layered pack lookup -- a workspace
            copy, or the platform source of a first-party pack -- so a workflow
            that lives outside the workspace is still found. When omitted, the
            skill reference is resolved against the working directory as before,
            which is the path a direct invocation takes.
    """
    scenario_path = workflow_file if workflow_file is not None else _resolve_scenario_path(skill)
    scenario = load_scenario(scenario_path)
    input_content = input_path.read_text(encoding="utf-8")

    # Evaluate branches first so branch-level stdout can override the
    # scenario-level stdout lines (conditional branch keys for mock logic
    # nodes depend on upstream input content).
    matched_branch = evaluate_branches(scenario.branches, input_content)
    if matched_branch is None:
        print(
            f"error: no branch matched input and no 'default' branch defined "
            f"in scenario '{scenario.name}'",
            file=sys.stderr,
        )
        sys.exit(1)

    # Use branch-level stdout when defined; fall back to scenario-level stdout.
    effective_stdout = (
        matched_branch.stdout if matched_branch.stdout is not None else scenario.stdout
    )
    _stream_stdout(effective_stdout, scenario.stdout_delay_ms, input_content)

    # Start MCP client if config provided
    mcp_client: McpClient | None = None
    if mcp_config_path:
        mcp_client = McpClient(mcp_config_path)
        mcp_client.start()

    try:
        _execute_steps(
            matched_branch.steps,
            mcp_client,
            input_content,
            scenario.stdout_delay_ms,
        )
    finally:
        if mcp_client:
            mcp_client.stop()

    # Write output
    if output_path:
        output_path.write_text("", encoding="utf-8")


def main() -> None:
    """CLI entry point for artalized-mock-agent."""
    parser = argparse.ArgumentParser(
        prog="artalized-mock-agent",
        description="Deterministic mock AI agent for CI and demo pipeline execution.",
    )
    parser.add_argument(
        "--skill",
        required=False,
        default=None,
        help="Scenario skill reference in format 'mock:<name>'.",
    )
    parser.add_argument(
        "--prompt",
        required=False,
        default=None,
        help="Inline prompt text for inline-prompt node invocations.",
    )
    parser.add_argument(
        "--input",
        required=True,
        type=Path,
        help="Path to the input file.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Path to write the output file.",
    )
    parser.add_argument(
        "--mcp-config",
        type=Path,
        default=None,
        help="Path to the MCP server configuration JSON.",
    )
    parser.add_argument(
        "--workflow-file",
        type=Path,
        default=None,
        help=(
            "Path to the mock workflow YAML the caller already resolved. "
            "Overrides the working-directory lookup that --skill would drive, "
            "so a workflow shipped by a platform-resolved pack is found."
        ),
    )

    args = parser.parse_args()

    if args.skill is None and args.prompt is None:
        parser.error("one of --skill or --prompt is required")

    if args.skill is not None and args.prompt is not None:
        # Composable form (amended AC-001): contract-based node with an inline
        # prompt.  Load the skill scenario (contract binding) and log the inline
        # prompt alongside it, mirroring the live path that emits the slash
        # command followed by the inline-prompt string.
        print(f"[mock-inline-prompt] {args.prompt}", flush=True)
        run(
            skill=args.skill,
            input_path=args.input,
            output_path=args.output,
            mcp_config_path=args.mcp_config,
            workflow_file=args.workflow_file,
        )
    elif args.prompt is not None:
        run_inline_prompt(
            prompt=args.prompt,
            input_path=args.input,
            output_path=args.output,
        )
    else:
        run(
            skill=args.skill,
            input_path=args.input,
            output_path=args.output,
            mcp_config_path=args.mcp_config,
            workflow_file=args.workflow_file,
        )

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

"""Scenario YAML parsing and data model for artalized-mock-agent."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass
class Step:
    """A single MCP tool invocation step within a branch."""

    tool: str
    args: dict[str, object]
    # REQ-PIPELINE-059: when set, these lines are streamed to stdout immediately
    # before this step's tool call, allowing scripted reasoning/tool-call output
    # to interleave with human_input turns rather than all emitting up front.
    stdout: list[str] | None = None


@dataclass
class Branch:
    """A conditional branch with an ordered list of steps."""

    condition_type: str  # "contains", "regex", or "default"
    condition_value: str | None  # None for "default"
    steps: list[Step] = field(default_factory=list)
    # REQ-PLATFORM-018: when set, overrides the scenario-level stdout lines
    # for this branch. Allows conditional stdout output (e.g. for mock logic
    # nodes that must emit different branch keys based on input content).
    stdout: list[str] | None = None


@dataclass
class Scenario:
    """A parsed scenario YAML defining mock agent behaviour."""

    name: str
    description: str
    stdout: list[str] = field(default_factory=list)
    stdout_delay_ms: int = 100
    branches: list[Branch] = field(default_factory=list)


def load_scenario(path: Path) -> Scenario:
    """Load and parse a scenario YAML file.

    Args:
        path: Path to the scenario YAML file.

    Returns:
        Parsed Scenario instance.

    Raises:
        FileNotFoundError: If the scenario file does not exist.
        ValueError: If the YAML structure is invalid.
    """
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Scenario file must be a YAML mapping, got {type(raw).__name__}")

    name = raw.get("name")
    if not name:
        raise ValueError("Scenario must have a 'name' field")

    description = raw.get("description", "")
    stdout = raw.get("stdout", [])
    stdout_delay_ms = raw.get("stdout_delay_ms", 100)

    branches: list[Branch] = []
    for branch_raw in raw.get("branches", []):
        branch = _parse_branch(branch_raw)
        branches.append(branch)

    return Scenario(
        name=name,
        description=description,
        stdout=stdout,
        stdout_delay_ms=stdout_delay_ms,
        branches=branches,
    )


def _parse_branch(raw: dict) -> Branch:
    """Parse a single branch definition from raw YAML dict."""
    if "contains" in raw:
        condition_type = "contains"
        condition_value = raw["contains"]
    elif "regex" in raw:
        condition_type = "regex"
        condition_value = raw["regex"]
    elif "default" in raw:
        condition_type = "default"
        condition_value = None
    else:
        raise ValueError(
            f"Branch must specify one of 'contains', 'regex', or 'default'; got keys: {list(raw.keys())}"
        )

    steps: list[Step] = []
    for step_raw in raw.get("steps", []):
        tool = step_raw.get("tool")
        if not tool:
            raise ValueError("Each step must have a 'tool' field")
        args = step_raw.get("args", {})
        step_stdout: list[str] | None = None
        raw_step_stdout = step_raw.get("stdout")
        if raw_step_stdout is not None:
            if not isinstance(raw_step_stdout, list):
                raise ValueError("Step 'stdout' must be a list of strings")
            step_stdout = [str(line) for line in raw_step_stdout]
        steps.append(Step(tool=tool, args=args, stdout=step_stdout))

    branch_stdout: list[str] | None = None
    raw_branch_stdout = raw.get("stdout")
    if raw_branch_stdout is not None:
        if not isinstance(raw_branch_stdout, list):
            raise ValueError("Branch 'stdout' must be a list of strings")
        branch_stdout = [str(line) for line in raw_branch_stdout]

    return Branch(
        condition_type=condition_type,
        condition_value=condition_value,
        steps=steps,
        stdout=branch_stdout,
    )


def evaluate_branches(branches: list[Branch], input_content: str) -> Branch | None:
    """Evaluate branches against input content, returning the first match.

    Args:
        branches: Ordered list of branches to evaluate.
        input_content: Full content of the input file.

    Returns:
        The first matching Branch, or None if no branch matches.
    """
    for branch in branches:
        if branch.condition_type == "contains":
            if branch.condition_value and branch.condition_value.lower() in input_content.lower():
                return branch
        elif branch.condition_type == "regex":
            if branch.condition_value and re.search(branch.condition_value, input_content):
                return branch
        elif branch.condition_type == "default":
            return branch

    return None

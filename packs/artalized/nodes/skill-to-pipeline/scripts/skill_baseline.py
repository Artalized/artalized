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

"""Baseline synthesis for skill-to-pipeline.

The baseline is the pipeline that runs the skill itself: start -> one agent node whose
instruction is the skill's `SKILL.md` body, on the highest model tier any agent node of the
generated pipeline uses, with the tools a skill usually works with (`SKILL_TOOLS`). Its YAML carries the skill's content hash, so
the improver's existing baseline cache key (a hash of the measured YAML bytes) changes exactly when
the skill content, the model tier or the declared inputs change. The output is deterministic: no
timestamp, no random identifier.

The instruction is the skill's `SKILL.md`, staged under `.artalized/skill-baselines/<baseline id>/`
and named by `prompt_file`, which the engine reads verbatim (no `${...}` resolution inside a skill's
text) and whose frontmatter it strips. The baseline thereby never depends on the caller's installed
skills.

Stdlib + PyYAML only, importable standalone like the improver's own modules.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SKILL_FILE_NAME = "SKILL.md"
STAGING_DIRECTORY = Path(".artalized") / "skill-baselines"
BASELINE_SUFFIX = "-skill-baseline"
# Stands for an agent node that declares no `model` (the AI tool's own default applies).
UNDECLARED_MODEL = "(no declared model)"
# Lowest to highest; a test ties it to the engine's default tier aliases. A model outside this
# order never outranks a listed one, and the closing report names it.
TIER_ORDER = ("haiku", "sonnet", "opus")
# What the skill's session may use. Declared, because an unattended session is refused every write
# and command that its node does not pre-allow, and the skill would then lose every comparison.
SKILL_TOOLS = (
    "Bash", "Read", "Write", "Edit", "Glob", "Grep", "WebFetch", "WebSearch", "Skill", "Agent",
)  # fmt: skip
_FRONTMATTER = re.compile(r"\A---\r?\n.*?\r?\n---\r?\n?", re.DOTALL)
_UUID_NAMESPACE = uuid.UUID("5b7c1c2e-5d1a-4f0e-9a43-3f6d0b7a9c11")


@dataclass(frozen=True)
class Baseline:
    """A synthesized baseline: its YAML text, pipeline id, skill hash and tier facts."""

    yaml_text: str
    pipeline_id: str
    skill_hash: str
    model_tier: str | None
    tiers_seen: tuple[str, ...]


def skill_content_hash(skill_directory: Path) -> str:
    """`sha256:<hex>` over every file of the skill directory: relative path, then bytes, in sorted order."""
    digest = hashlib.sha256()
    for path in sorted(p for p in Path(skill_directory).rglob("*") if p.is_file()):
        digest.update(path.relative_to(skill_directory).as_posix().encode("utf-8") + b"\0")
        digest.update(path.read_bytes() + b"\0")
    return f"sha256:{digest.hexdigest()}"


def staged_skill_directory(baseline_id: str) -> Path:
    """The workspace-relative directory the baseline's skill is staged in."""
    return STAGING_DIRECTORY / baseline_id


def skill_name(skill_directory: Path) -> str:
    """The skill's frontmatter `name`, else its directory name."""
    text = (Path(skill_directory) / SKILL_FILE_NAME).read_text(encoding="utf-8")
    match = _FRONTMATTER.match(text)
    if match:
        frontmatter = yaml.safe_load(match.group(0).strip().strip("-")) or {}
        if isinstance(frontmatter, dict) and frontmatter.get("name"):
            return str(frontmatter["name"])
    return Path(skill_directory).resolve().name


def agent_tiers(pipeline_document: dict[str, Any]) -> list[str]:
    """The distinct `model` values of the pipeline's agent nodes, in first-seen order.

    An agent node without one is listed as `UNDECLARED_MODEL`.
    """
    tiers: list[str] = []
    for node in (pipeline_document.get("pipeline", {}).get("nodes") or {}).values():
        if not isinstance(node, dict) or node.get("type") != "agent":
            continue
        model = str(node.get("model") or UNDECLARED_MODEL)
        if model not in tiers:
            tiers.append(model)
    return tiers


def highest_tier(tiers: list[str]) -> str | None:
    """The highest tier of `tiers` by the fixed order; the first declared one when none is a known tier."""
    ranked = [tier for tier in tiers if tier in TIER_ORDER]
    if ranked:
        return max(ranked, key=TIER_ORDER.index)
    return next((tier for tier in tiers if tier != UNDECLARED_MODEL), None)


def synthesize_baseline(skill_directory: Path, generated_document: dict[str, Any]) -> Baseline:
    """Build the start -> agent baseline for `skill_directory` beside a generated pipeline."""
    generated = generated_document["pipeline"]
    skill_hash = skill_content_hash(skill_directory)
    pipeline_id = f"{generated['id']}{BASELINE_SUFFIX}"
    tiers = agent_tiers(generated_document)
    tier = highest_tier(tiers)
    declared_inputs = generated.get("inputs") or {}

    def node_uuid(name: str) -> str:
        return str(uuid.uuid5(_UUID_NAMESPACE, f"{skill_hash}:{pipeline_id}:{name}"))

    agent_input = {name: f"${{pipeline.{name}}}" for name in declared_inputs}
    if not agent_input:
        agent_input = {"upstream_output": "${nodes.begin.output}"}
    staged = staged_skill_directory(pipeline_id)
    agent: dict[str, Any] = {
        "uuid": node_uuid("run_skill"),
        "type": "agent",
        "label": "Run the skill",
        "prompt_file": (staged / SKILL_FILE_NAME).as_posix(),
        "additional_context": (
            f"The skill's own directory is `{staged.as_posix()}/`, relative to the workspace root. "
            "Relative paths to supporting files in the skill's text resolve against it."
        ),
        "tools": list(SKILL_TOOLS),
        "input": agent_input,
    }
    if tier:
        agent["model"] = tier
    pipeline: dict[str, Any] = {"id": pipeline_id}
    for key in ("pack", "binding_profile"):
        if generated.get(key):
            pipeline[key] = generated[key]
    pipeline["user_invocable"] = True
    pipeline["description"] = f"Baseline: runs the skill itself in one agent node (skill {skill_hash})."
    if declared_inputs:
        pipeline["inputs"] = declared_inputs
    pipeline["nodes"] = {
        "begin": {"uuid": node_uuid("begin"), "type": "start", "run_lane": "main"},
        "run_skill": agent,
    }
    header = (
        "# Skill baseline synthesized by skill-to-pipeline. Do not edit by hand.\n"
        f"# skill-content-hash: {skill_hash}\n"
        f"# model-tier: {tier or 'default'}\n"
    )
    body = yaml.safe_dump({"pipeline": pipeline}, sort_keys=False, allow_unicode=True, width=100)
    return Baseline(header + body, pipeline_id, skill_hash, tier, tuple(tiers))

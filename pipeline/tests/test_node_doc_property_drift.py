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

"""Documented node properties are verified against the implementation (REQ-PLATFORM-051).

Every property row of every ``doc/nodes/<type>.md`` table (and the shared table in
``doc/nodes/README.md``) is checked against ``_parse_node`` /
``_validate_node_type_fields`` by *probing*: a minimal raw node is parsed with the
documented key present or absent and the behaviour is compared with the table cell.

Mechanical, derived from the table cell itself:

* name   -- the documented key is read by the parser (the probed value reaches the node)
* required -- ``Yes`` rows fail when the key is dropped; ``No`` rows parse without it
* default -- a single backticked literal in the Default cell equals the parsed value
  of a node that omits the key
* type   -- a wrongly typed value is rejected where the parser guards; enum cells
  equal the code's allowed set

Prose cells (conditional required-ness, prose defaults) are pinned by the curated
``ROW_REGISTRY`` below, which is also the durable per-row audit disposition record.
A row with no registry entry fails, as does a registry entry whose row disappeared.
"""

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import pytest

from artalized_pipeline import engine
from artalized_pipeline.engine import _parse_node, _validate_node_type_fields
from artalized_pipeline.identity import OnCapReached
from artalized_pipeline.models import (
    VALID_FAN_OUT_CONCURRENCY,
    VALID_FAN_OUT_POLICIES,
    VALID_WATCH_CONDITION_TYPES,
    CacheTtl,
    ContextMode,
    NodeType,
    OutputDelivery,
    PipelineConfig,
    PipelineNode,
    SideEffects,
)

_REPO_ROOT = Path(__file__).parent.parent.parent
_NODE_DOCS = _REPO_ROOT / "doc" / "nodes"

_CANONICAL_HEADER = ("Property", "Required", "Type", "Default", "Validation", "Honored on")
_HONORED_ON_VOCABULARY = frozenset(
    {
        "both paths",
        "prefab only",
        "pipeline node only",
        "n/a -- not resolvable through prefab/binding",
    }
)
# Keys the minimal node of a type needs to exist at all; omission is tested via `required_drop`.
_STRUCTURAL_KEYS = frozenset({"input", "script", "pipeline", "items", "condition", "run_lane"})
_ROW_SPLIT = re.compile(r"(?<!\\)\|")
_BACKTICKED = re.compile(r"`([^`]+)`")

# Minimal valid raw node per type, used as the probing baseline.
_UPSTREAM = {"x": "${nodes.up.output}"}
MINIMAL_RAW: dict[str, dict[str, Any]] = {
    "agent": {"type": "agent", "prompt": "do it"},
    "agent_router": {"type": "agent_router", "contract": "c", "additional_context": "route"},
    "script": {"type": "script", "script": "run.sh"},
    "start": {"type": "start", "run_lane": "main"},
    "watch": {
        "type": "watch",
        "run_lane": "main",
        "condition": {"type": "schedule", "cron": "* * * * *"},
    },
    "fan-out": {"type": "fan-out", "items": ["a"]},
    "merge": {"type": "merge", "input": {"x": "${nodes.f.output}"}},
    "review": {"type": "review", "input": {"x": "${nodes.p.output}"}},
    "pipeline": {"type": "pipeline", "pipeline": "child"},
}


def _build(doc: str, extra: dict[str, Any] | None = None, drop: tuple[str, ...] = ()) -> dict:
    base_type = "script" if doc == "README" else doc
    raw = {key: value for key, value in MINIMAL_RAW[base_type].items() if key not in drop}
    raw.update(extra or {})
    return raw


def _problems(raw: dict) -> list[str]:
    """Every rejection the parse and per-type startup validation produce for ``raw``."""
    try:
        node = _parse_node("probe", raw)
    except ValueError as error:
        return [str(error)]
    errors: list[str] = []
    _validate_node_type_fields(node, errors)
    return errors


def _parsed(
    doc: str, extra: dict[str, Any] | None = None, drop: tuple[str, ...] = ()
) -> PipelineNode:
    return _parse_node("probe", _build(doc, extra, drop))


def _plain(value: Any) -> Any:
    """Enum members compare by their value, tuples by list, so a doc literal can match."""
    if hasattr(value, "value") and not isinstance(value, (str, int)):
        return value.value
    if isinstance(value, tuple):
        return list(value)
    return value


# --------------------------------------------------------------------------- registry


@dataclass(frozen=True)
class Row:
    """Curated, per-row assertions beyond what the table cell lets a test derive."""

    disposition: str
    note: str
    probes: tuple[tuple[dict, Callable[[PipelineNode], Any], Any], ...] = ()
    defaults: tuple[tuple[Callable[[PipelineNode], Any], Any], ...] = ()
    bad: tuple[dict, ...] = ()
    required_drop: tuple[str, ...] = ()
    enum_code_values: frozenset[str] | None = None
    extra_check: Callable[[], None] | None = None
    conditional_required: bool = False
    default_is_alias: bool = False
    base_extra: tuple[tuple[str, Any], ...] = ()


def _is_refused(doc: str, extra: dict, drop: tuple[str, ...] = ()) -> bool:
    return bool(_problems(_build(doc, extra, drop)))


def _agent_model_omitted_emits_no_flag() -> None:
    from pathlib import Path as _Path

    from artalized_pipeline.runner import _build_llm_command

    command = _build_llm_command(
        ai_tool="claude",
        skill=None,
        model_id=None,
        context=ContextMode.FRESH,
        additional_context=None,
        predecessor_session_id=None,
        mcp_config_path=_Path("/tmp/mcp.json"),
        inline_prompt="go",
    )
    assert "--model" not in command


def _cache_ttl_falls_back_to_pipeline_level() -> None:
    node = _parse_node("probe", MINIMAL_RAW["agent"])
    assert node.cache_ttl is None
    assert engine.effective_cache_ttl(node, PipelineConfig(id="p", nodes=[])) is None
    from artalized_pipeline import engine_config

    assert engine_config._DEFAULT_CACHE_TTL == CacheTtl.FIVE_MINUTES
    assert (
        engine.effective_cache_ttl(
            node, PipelineConfig(id="p", nodes=[]), engine_config._DEFAULT_CACHE_TTL
        )
        == CacheTtl.FIVE_MINUTES
    )
    pipeline_level = PipelineConfig(id="p", nodes=[], cache_ttl=CacheTtl.ONE_HOUR)
    assert engine.effective_cache_ttl(node, pipeline_level) == CacheTtl.ONE_HOUR


def _retry_budget_env_default_is_two() -> None:
    from artalized_pipeline import engine_config

    assert engine_config.AGENT_OUTPUT_RETRY_BUDGET_ENV_VAR == "ARTALIZED_AGENT_OUTPUT_RETRY_BUDGET"
    assert engine_config._DEFAULT_AGENT_OUTPUT_RETRY_BUDGET == 2


def _bundle_fields_are_model_and_context() -> None:
    assert set(engine._BUNDLE_EXECUTION_FIELDS) == {"model", "context"}


def _none(node: PipelineNode) -> None:
    return None


def _attr(name: str) -> Callable[[PipelineNode], Any]:
    return lambda node: _plain(getattr(node, name))


def _cfg(config: str, name: str) -> Callable[[PipelineNode], Any]:
    return lambda node: _plain(getattr(getattr(node, config), name))


_SESSION_PROBES = (
    ({"context": "shared"}, _attr("context"), "shared"),
    ({"context": "shared", "base_session": "up"}, _attr("base_session"), "up"),
    ({"tools": ["Bash"]}, _attr("tools"), ["Bash"]),
)
_SESSION_DEFAULTS = (
    (_attr("context"), "fresh"),
    (_attr("base_session"), None),
    (_attr("tools"), None),
)
_SESSION_BAD = ({"context": "isolated"}, {"tools": "Bash"}, {"base_session": "up"})

# REQ-PIPELINE-085: what an isolated invocation loads back in. Absent inherits
# the pipeline-level list (``None`` on the node); a declared list replaces it.
_AGENT_CONTEXT_PROBES = (
    ({"mcp_servers": ["jira"]}, _attr("mcp_servers"), ["jira"]),
    ({"instruction_files": ["CLAUDE.md"]}, _attr("instruction_files"), ["CLAUDE.md"]),
    ({"mcp_servers": []}, _attr("mcp_servers"), []),
    # REQ-PIPELINE-124: named presets, and ``[]`` loading none.
    (
        {"context_sources": ["project_memory", "rules"]},
        _attr("context_sources"),
        ["project_memory", "rules"],
    ),
    ({"context_sources": []}, _attr("context_sources"), []),
)
_AGENT_CONTEXT_DEFAULTS = (
    (_attr("mcp_servers"), None),
    (_attr("instruction_files"), None),
    (_attr("context_sources"), None),
)
_AGENT_CONTEXT_BAD = (
    {"mcp_servers": "jira"},
    {"mcp_servers": [""]},
    {"instruction_files": "CLAUDE.md"},
    {"context_sources": "project_memory"},
    {"context_sources": ["no_such_preset"]},
)
_AGENT_CONTEXT_ROW = Row(
    "verified",
    "None -> the pipeline-level list; resolution refusals happen at startup",
    _AGENT_CONTEXT_PROBES,
    _AGENT_CONTEXT_DEFAULTS,
    _AGENT_CONTEXT_BAD,
)

_PRODUCES_PROBE = (
    (
        {"produces": {"in_band": False, "out_of_band": ["a.txt"]}},
        lambda node: (node.output_contract.in_band, list(node.output_contract.out_of_band_paths)),
        (False, ["a.txt"]),
    ),
)
_PRODUCES_DEFAULT = (
    (
        lambda node: (node.output_contract.in_band, list(node.output_contract.out_of_band_paths)),
        (True, []),
    ),
)
_PRODUCES_BAD = ({"produces": {"in_band": "yes"}}, {"produces": {"in_band": False}})

_MODEL_ROW = Row(
    "doc-corrected",
    "AC-004: no contract/binding fallback; omitted -> no --model flag, the AI tool default applies",
    probes=(({"model": "sonnet"}, _attr("model"), "sonnet"),),
    defaults=((_attr("model"), None),),
    extra_check=_agent_model_omitted_emits_no_flag,
)
_SINGLE_SHOT_ROW = Row(
    "verified",
    "bool, agent and agent_router only",
    probes=(({"single_shot": True}, _attr("single_shot"), True),),
    defaults=((_attr("single_shot"), False),),
    bad=({"single_shot": "yes"},),
)
_BATCH_ROW = Row(
    "verified",
    "bool, agent only (with single_shot)",
    probes=(({"batch": True}, _attr("batch"), True),),
    defaults=((_attr("batch"), False),),
    bad=({"batch": "yes"},),
)

_CACHE_TTL_ROW = Row(
    "verified",
    "node value wins, else pipeline-level cache_ttl, else the engine default (built-in 5m)",
    probes=(({"cache_ttl": "1h"}, _attr("cache_ttl"), "1h"),),
    defaults=((_attr("cache_ttl"), None),),
    bad=({"cache_ttl": "2h"},),
    enum_code_values=frozenset(member.value for member in CacheTtl),
    extra_check=_cache_ttl_falls_back_to_pipeline_level,
)
_SIDE_EFFECTS_ROW = Row(
    "verified",
    "replay environment selector; a missing value resolves to external; structural types refuse it",
    probes=(
        ({"side_effects": "none"}, _attr("side_effects"), "none"),
        ({"side_effects": "workspace"}, _attr("side_effects"), "workspace"),
    ),
    defaults=((_attr("side_effects"), "external"),),
    bad=({"side_effects": "live"},),
    enum_code_values=frozenset(member.value for member in SideEffects),
)
_MODEL_REASON_ROW = Row(
    "verified",
    "REQ-PIPELINE-095: declared reason silences the cross-model warning; no runtime effect",
    probes=(({"model_reason": "needs more depth"}, _attr("model_reason"), "needs more depth"),),
    defaults=((_attr("model_reason"), None),),
)
_MODEL_WHEN_ROW = Row(
    "verified",
    "REQ-PIPELINE-095: a tier chosen at dispatch from an ancestor's output",
    probes=(
        (
            {"model_when": {"when": "nodes.up.done", "model": "haiku"}},
            lambda node: node.model_when.model,
            "haiku",
        ),
    ),
    defaults=((_attr("model_when"), None),),
    bad=(
        {"model_when": "haiku"},
        {"model_when": {"model": "haiku"}},
        {"model_when": {"when": "config.on", "model": "haiku"}},
    ),
)
_OPEN_PRODUCES_ROW = Row(
    "verified", "common property", _PRODUCES_PROBE, _PRODUCES_DEFAULT, _PRODUCES_BAD
)

ROW_REGISTRY: dict[tuple[str, str], Row] = {
    # ---- README: properties shared by every node type
    ("README", "input"): Row(
        "verified",
        "mapping only; string and list forms refused",
        probes=(({"input": _UPSTREAM}, _attr("input_map"), _UPSTREAM),),
        defaults=((_attr("input_map"), {}),),
        bad=({"input": "${nodes.up.output}"}, {"input": ["a"]}),
    ),
    ("README", "when"): Row(
        "verified",
        "no default; syntax checked at load",
        probes=(({"when": "config.enabled"}, lambda node: node.when is not None, True),),
        defaults=((_attr("when"), None),),
        bad=({"when": "== =="},),
    ),
    ("README", "when_false"): Row(
        "verified",
        "prune/continue, requires when; default prune is runtime behaviour",
        probes=(
            ({"when": "config.enabled", "when_false": "continue"}, _attr("when_false"), "continue"),
            ({"when": "config.enabled", "when_false": "prune"}, _attr("when_false"), "prune"),
        ),
        bad=({"when": "config.enabled", "when_false": "skip"}, {"when_false": "prune"}),
    ),
    ("README", "retry"): Row(
        "verified",
        "three keys exact; needs declared outputs",
        probes=(
            (
                {
                    "outputs": {"output": "stdout"},
                    "retry": {"max_attempts": 2, "from": "up", "when": "nodes.probe.ok"},
                },
                lambda node: node.retry.max_attempts,
                2,
            ),
        ),
        defaults=((_attr("retry"), None),),
        bad=(
            {"retry": {"max_attempts": 2}},
            {"retry": {"max_attempts": True, "from": "up", "when": "nodes.probe.ok"}},
        ),
    ),
    ("README", "delivery_verdict"): Row(
        "verified",
        "two keys exact, both non-empty strings; outputs checked at startup",
        probes=(
            (
                {"delivery_verdict": {"output": "verdict", "reason": "reason"}},
                lambda node: node.delivery_verdict.output,
                "verdict",
            ),
            (
                {"delivery_verdict": {"output": "verdict", "reason": "reason"}},
                lambda node: node.delivery_verdict.reason,
                "reason",
            ),
        ),
        defaults=((_attr("delivery_verdict"), None),),
        bad=(
            {"delivery_verdict": {"output": "verdict"}},
            {"delivery_verdict": {"output": "verdict", "reason": ""}},
            {"delivery_verdict": "verdict"},
        ),
    ),
    ("README", "ends_run"): Row(
        "verified",
        "status and message required, optional own-outcome when; status enum; node type and region checked at startup",
        probes=(
            (
                {"ends_run": {"status": "halted", "message": "m"}},
                lambda node: node.ends_run.status,
                "halted",
            ),
            (
                {"ends_run": {"status": "failed", "message": "why ${nodes.up.x}"}},
                lambda node: node.ends_run.message,
                "why ${nodes.up.x}",
            ),
            (
                {"ends_run": {"status": "completed", "message": "m", "when": {"channel": "c"}}},
                lambda node: node.ends_run.when.channel,
                "c",
            ),
            (
                {
                    "ends_run": {
                        "status": "completed",
                        "message": "m",
                        "when": {"output": "k", "equals": False},
                    }
                },
                lambda node: node.ends_run.when.equals,
                False,
            ),
        ),
        defaults=((_attr("ends_run"), None),),
        bad=(
            {"ends_run": {"status": "halted", "message": "m", "when": {"colour": "red"}}},
            {
                "ends_run": {
                    "status": "halted",
                    "message": "m",
                    "when": {"channel": "c", "output": "k"},
                }
            },
            {"ends_run": {"status": "halted"}},
            {"ends_run": {"status": "paused", "message": "m"}},
            {"ends_run": {"status": "halted", "message": ""}},
            {"ends_run": "halted"},
        ),
    ),
    ("README", "non_interactive"): Row(
        "verified",
        "exactly one of outputs/ends_run; gate-only and output keys checked at startup",
        probes=(
            (
                {"non_interactive": {"outputs": {"answer": "no"}}},
                lambda node: node.non_interactive.outputs,
                {"answer": "no"},
            ),
            (
                {"non_interactive": {"ends_run": {"status": "completed", "message": "m"}}},
                lambda node: node.non_interactive.ends_run.status,
                "completed",
            ),
        ),
        defaults=((_attr("non_interactive"), None),),
        bad=(
            {"non_interactive": {"outputs": {}}},
            {"non_interactive": {}},
            {"non_interactive": "no"},
            {
                "non_interactive": {
                    "outputs": {"a": "b"},
                    "ends_run": {"status": "halted", "message": "m"},
                }
            },
        ),
    ),
    ("README", "uuid"): Row(
        "verified",
        "v4-style pattern, optional",
        probes=(
            (
                {"uuid": "123e4567-e89b-42d3-a456-426614174000"},
                _attr("uuid"),
                "123e4567-e89b-42d3-a456-426614174000",
            ),
        ),
        defaults=((_attr("uuid"), None),),
        bad=({"uuid": "not-a-uuid"},),
    ),
    ("README", "headline"): Row(
        "verified",
        "non-empty string",
        probes=(({"headline": "working"}, _attr("headline"), "working"),),
        defaults=((_attr("headline"), None),),
        bad=({"headline": ""},),
    ),
    ("README", "result"): Row(
        "verified",
        "bool default false",
        probes=(({"result": True}, _attr("result"), True),),
        defaults=((_attr("result"), False),),
        bad=({"result": "yes"},),
    ),
    ("README", "group"): Row(
        "verified",
        "non-empty string, trimmed; display only, valid on every node type",
        probes=(
            ({"group": "Release"}, _attr("group"), "Release"),
            ({"group": "  Release  "}, _attr("group"), "Release"),
        ),
        defaults=((_attr("group"), None),),
        bad=({"group": ""}, {"group": "   "}, {"group": 3}),
    ),
    ("README", "produces"): Row(
        "verified",
        "in_band default true, out_of_band default []; must declare one",
        _PRODUCES_PROBE,
        _PRODUCES_DEFAULT,
        _PRODUCES_BAD,
    ),
    # ---- agent
    ("agent", "contract"): Row(
        "verified",
        "one-of contract/prompt enforced; skill rejected",
        probes=(({"contract": "c"}, _attr("contract"), "c"),),
        required_drop=("contract", "prompt"),
    ),
    ("agent", "prompt"): Row(
        "verified",
        "non-empty string; may combine with contract",
        probes=(
            ({"prompt": "other"}, _attr("prompt"), "other"),
            ({"contract": "c", "prompt": "both"}, _attr("prompt"), "both"),
        ),
        required_drop=("contract", "prompt"),
    ),
    ("agent", "prompt_file"): Row(
        "verified",
        "non-empty string; exclusive with prompt; may combine with contract",
        probes=(
            ({"prompt": None, "prompt_file": "p.md"}, _attr("prompt_file"), "p.md"),
            (
                {"prompt": None, "contract": "c", "prompt_file": "both.md"},
                _attr("prompt_file"),
                "both.md",
            ),
        ),
        defaults=((_attr("prompt_file"), None),),
        bad=({"prompt_file": "p.md"}, {"prompt": None, "prompt_file": ""}),
        required_drop=("contract", "prompt"),
    ),
    ("agent", "interactive"): Row(
        "verified",
        "bool, script/agent only",
        probes=(({"interactive": True}, _attr("interactive"), True),),
        defaults=((_attr("interactive"), False),),
        bad=({"interactive": "yes"},),
    ),
    ("agent", "interpolate_inputs"): Row(
        "verified",
        "bool, agent only",
        probes=(({"interpolate_inputs": True}, _attr("interpolate_inputs"), True),),
        defaults=((_attr("interpolate_inputs"), False),),
        bad=({"interpolate_inputs": "yes"},),
    ),
    ("agent", "single_shot"): _SINGLE_SHOT_ROW,
    ("agent", "batch"): _BATCH_ROW,
    ("agent", "output_delivery"): Row(
        "verified",
        "write_output/final_message, agent only",
        probes=(
            (
                {"output_delivery": "final_message"},
                _attr("output_delivery"),
                "final_message",
            ),
        ),
        defaults=((_attr("output_delivery"), "write_output"),),
        bad=({"output_delivery": "stdout"}, {"output_delivery": True}),
        enum_code_values=frozenset(member.value for member in OutputDelivery),
    ),
    ("agent", "context"): Row(
        "verified",
        "fresh/shared/fork; no isolated member",
        probes=(
            ({"context": "shared"}, _attr("context"), "shared"),
            ({"context": "fork"}, _attr("context"), "fork"),
        ),
        defaults=((_attr("context"), "fresh"),),
        bad=({"context": "isolated"},),
        enum_code_values=frozenset(member.value for member in ContextMode),
    ),
    ("agent", "cache_ttl"): _CACHE_TTL_ROW,
    ("agent", "side_effects"): _SIDE_EFFECTS_ROW,
    ("agent", "model_reason"): _MODEL_REASON_ROW,
    ("agent", "model_when"): _MODEL_WHEN_ROW,
    ("agent", "base_session"): Row(
        "doc-corrected",
        "also accepts inputs.<name>; valid on pipeline nodes; an omitted field "
        "is stored as None, which the engine treats identically to the literal `predecessor`",
        default_is_alias=True,
        probes=(
            ({"context": "shared", "base_session": "up"}, _attr("base_session"), "up"),
            (
                {"context": "shared", "base_session": "predecessor"},
                _attr("base_session"),
                "predecessor",
            ),
            ({"context": "fork", "base_session": "inputs.s"}, _attr("base_session"), "inputs.s"),
        ),
        defaults=((_attr("base_session"), None),),
        bad=({"base_session": "up"},),
    ),
    ("agent", "tools"): Row(
        "verified",
        "None -> no --tools flag, tool default set",
        probes=(({"tools": ["Bash", "Read"]}, _attr("tools"), ["Bash", "Read"]),),
        defaults=((_attr("tools"), None),),
        bad=({"tools": "Bash"}, {"tools": [""]}),
    ),
    ("agent", "mcp_servers"): _AGENT_CONTEXT_ROW,
    ("agent", "instruction_files"): _AGENT_CONTEXT_ROW,
    ("agent", "context_sources"): _AGENT_CONTEXT_ROW,
    ("agent", "optional_instruction_files"): Row(
        "verified",
        "None -> the pipeline-level list; an unmatched entry is never refused",
        (
            (
                {"optional_instruction_files": ["notes.md"]},
                _attr("optional_instruction_files"),
                ["notes.md"],
            ),
            ({"optional_instruction_files": []}, _attr("optional_instruction_files"), []),
        ),
        ((_attr("optional_instruction_files"), None),),
        ({"optional_instruction_files": "notes.md"}, {"optional_instruction_files": [""]}),
    ),
    ("agent", "additional_context"): Row(
        "verified",
        "no type check on the parser",
        probes=(({"additional_context": "more"}, _attr("additional_context"), "more"),),
        defaults=((_attr("additional_context"), None),),
    ),
    ("agent", "model"): _MODEL_ROW,
    ("agent", "output_schema (via outputs:)"): Row(
        "verified",
        "schema only with inline prompt; contract plus outputs is an error",
        probes=(
            (
                {"outputs": {"answer": {"type": "string"}}},
                lambda node: sorted(node.output_schema),
                ["answer"],
            ),
        ),
        defaults=((_attr("output_schema"), {}),),
        bad=({"contract": "c", "outputs": {"answer": {"type": "string"}}},),
    ),
    ("agent", "headline"): Row(
        "verified",
        "common property",
        probes=(({"headline": "go"}, _attr("headline"), "go"),),
        defaults=((_attr("headline"), None),),
    ),
    ("agent", "result"): Row(
        "verified",
        "common property",
        probes=(({"result": True}, _attr("result"), True),),
        defaults=((_attr("result"), False),),
    ),
    ("agent", "produces"): _OPEN_PRODUCES_ROW,
    ("agent", "retry_budget"): Row(
        "verified",
        "agent only, integer 0-10, engine default 2",
        probes=(
            ({"retry_budget": 3}, _attr("output_retry_budget"), 3),
            ({"retry_budget": 0}, _attr("output_retry_budget"), 0),
        ),
        defaults=((_attr("output_retry_budget"), None),),
        bad=({"retry_budget": 11}, {"retry_budget": -1}, {"retry_budget": "2"}),
        extra_check=_retry_budget_env_default_is_two,
    ),
    ("agent", "working_directory"): Row(
        "verified",
        "agent and pipeline only; non-empty string; resolved and confined to the workspace at run time",
        probes=(
            (
                {"working_directory": "${pipeline.checkout}"},
                _attr("working_directory"),
                "${pipeline.checkout}",
            ),
        ),
        defaults=((_attr("working_directory"), None),),
        bad=({"working_directory": ""}, {"working_directory": 5}),
    ),
    ("agent", "capabilities"): Row(
        "verified",
        "deny-by-default; credentials only on an agent",
        probes=(
            (
                {"capabilities": {"credentials": ["GH_TOKEN"]}},
                lambda node: node.capabilities is not None,
                True,
            ),
        ),
        defaults=((_attr("capabilities"), None),),
        bad=({"capabilities": "network"},),
    ),
    # ---- logic
    ("agent_router", "contract"): Row(
        "verified",
        "required at startup",
        probes=(({"contract": "other"}, _attr("contract"), "other"),),
    ),
    ("agent_router", "additional_context"): Row(
        "verified",
        "required at startup",
        probes=(({"additional_context": "pick"}, _attr("additional_context"), "pick"),),
    ),
    ("agent_router", "input"): Row(
        "verified",
        "common property",
        probes=(({"input": _UPSTREAM}, _attr("input_map"), _UPSTREAM),),
        defaults=((_attr("input_map"), {}),),
    ),
    ("agent_router", "model"): _MODEL_ROW,
    ("agent_router", "context / base_session / tools"): Row(
        "doc-corrected",
        "pipeline-node only; bundle model/context silently ignored on logic",
        _SESSION_PROBES,
        _SESSION_DEFAULTS,
        _SESSION_BAD,
        extra_check=_bundle_fields_are_model_and_context,
    ),
    ("agent_router", "mcp_servers / instruction_files / context_sources"): _AGENT_CONTEXT_ROW,
    ("agent_router", "cache_ttl"): _CACHE_TTL_ROW,
    ("agent_router", "single_shot"): _SINGLE_SHOT_ROW,
    ("agent_router", "side_effects"): _SIDE_EFFECTS_ROW,
    ("agent_router", "model_reason"): _MODEL_REASON_ROW,
    # ---- script
    ("script", "script"): Row(
        "doc-corrected",
        "neither-set and both-set have different messages",
        probes=(({"script": "other.sh"}, _attr("script"), "other.sh"),),
        required_drop=("script", "command"),
    ),
    ("script", "command"): Row(
        "doc-corrected",
        "both-set message added",
        probes=(({"script": None, "command": "echo hi"}, _attr("command"), "echo hi"),),
        required_drop=("script", "command"),
        bad=({"command": "echo hi"},),
    ),
    ("script", "interpreter"): Row(
        "verified",
        "REQ-PIPELINE-139: script only, 'platform' only; refused on command: nodes at parse",
        probes=(
            (
                {"interpreter": "platform"},
                lambda node: node.interpreter.value,
                "platform",
            ),
        ),
        defaults=((_attr("interpreter"), None),),
        bad=({"interpreter": "system"},),
    ),
    ("script", "interactive"): Row(
        "verified",
        "bool, script/agent only",
        probes=(({"interactive": True}, _attr("interactive"), True),),
        defaults=((_attr("interactive"), False),),
        bad=({"interactive": "yes"},),
    ),
    ("script", "additional_context"): Row(
        "verified",
        "delivered through ARTALIZED_ADDITIONAL_CONTEXT",
        probes=(({"additional_context": "ctx"}, _attr("additional_context"), "ctx"),),
        defaults=((_attr("additional_context"), None),),
    ),
    ("script", "outputs"): Row(
        "doc-corrected",
        "routing block vs typed schema; stdout shorthand; no implicit output channel",
        probes=(
            (
                {"outputs": {"mode": "stdout", "map": {"ok": "OK"}}},
                lambda node: node.outputs_config.mode,
                "stdout",
            ),
        ),
        defaults=((_attr("outputs_config"), None),),
    ),
    ("script", "produces"): _OPEN_PRODUCES_ROW,
    ("script", "capabilities"): Row(
        "verified",
        "deny-by-default; script only",
        probes=(
            ({"capabilities": {"network": True}}, lambda node: node.capabilities is not None, True),
        ),
        defaults=((_attr("capabilities"), None),),
        bad=({"capabilities": "network"},),
    ),
    ("script", "side_effects"): _SIDE_EFFECTS_ROW,
    ("script", "reference"): Row(
        "verified",
        "REQ-PIPELINE-125: script only, a .md pack address or workspace path; resolved at startup, "
        "read only by the watchdog's repair",
        probes=(
            (
                {"reference": "docs/step.md"},
                _attr("reference"),
                "docs/step.md",
            ),
        ),
        defaults=((_attr("reference"), None),),
        bad=(
            {"reference": ""},
            {"reference": 5},
            {"reference": "notes.txt"},
            {"reference": "../outside.md"},
        ),
    ),
    ("script", "invoke"): Row(
        "doc-corrected",
        "script only; args non-empty list of non-empty strings",
        probes=(
            (
                {"invoke": {"args": ["--flag"]}},
                lambda node: list(node.invoke_config.args),
                ["--flag"],
            ),
        ),
        defaults=((_attr("invoke_config"), None),),
        bad=({"invoke": {"args": []}},),
    ),
    # ---- start
    ("start", "run_lane"): Row(
        "doc-corrected",
        "non-empty required; parse message added",
        probes=(({"run_lane": "other"}, _cfg("start_config", "run_lane"), "other"),),
        bad=({"run_lane": ""},),
    ),
    ("start", "max_concurrent_runs"): Row(
        "code-fixed",
        "booleans were accepted as 1; fixed in 77bb5db0",
        probes=(({"max_concurrent_runs": 3}, _cfg("start_config", "max_concurrent_runs"), 3),),
        defaults=((_cfg("start_config", "max_concurrent_runs"), 1),),
        bad=(
            {"max_concurrent_runs": 0},
            {"max_concurrent_runs": True},
            {"max_concurrent_runs": 1.5},
        ),
    ),
    ("start", "on_cap_reached"): Row(
        "verified",
        "queue/drop/cancel_oldest",
        probes=(({"on_cap_reached": "drop"}, _cfg("start_config", "on_cap_reached"), "drop"),),
        defaults=((_cfg("start_config", "on_cap_reached"), "queue"),),
        bad=({"on_cap_reached": "explode"},),
        enum_code_values=frozenset(member.value for member in OnCapReached),
    ),
    ("start", "concurrency_key"): Row(
        "verified",
        "start only; non-empty string; input references are checked at pipeline startup",
        probes=(
            (
                {"concurrency_key": "item:${pipeline.item}"},
                _cfg("start_config", "concurrency_key"),
                "item:${pipeline.item}",
            ),
        ),
        defaults=((_cfg("start_config", "concurrency_key"), None),),
        bad=({"concurrency_key": ""}, {"concurrency_key": 5}),
    ),
    # ---- watch
    ("watch", "run_lane"): Row(
        "doc-corrected",
        "required on entry-point AND activatable watch",
        probes=(({"run_lane": "other"}, _cfg("watch_config", "run_lane"), "other"),),
        required_drop=("run_lane",),
    ),
    ("watch", "max_concurrent_runs"): Row(
        "code-fixed",
        "bool guard added with start",
        probes=(({"max_concurrent_runs": 2}, _cfg("watch_config", "max_concurrent_runs"), 2),),
        defaults=((_cfg("watch_config", "max_concurrent_runs"), 1),),
        bad=({"max_concurrent_runs": 0}, {"max_concurrent_runs": True}),
    ),
    ("watch", "on_cap_reached"): Row(
        "verified",
        "queue/drop/cancel_oldest",
        probes=(
            (
                {"on_cap_reached": "cancel_oldest"},
                _cfg("watch_config", "on_cap_reached"),
                "cancel_oldest",
            ),
        ),
        defaults=((_cfg("watch_config", "on_cap_reached"), "queue"),),
        bad=({"on_cap_reached": "explode"},),
        enum_code_values=frozenset(member.value for member in OnCapReached),
    ),
    ("watch", "condition"): Row(
        "doc-corrected",
        "required mapping with non-empty string type",
        probes=(
            (
                {"condition": {"type": "fs.change", "path": "*.py"}},
                lambda node: node.watch_config.condition.type,
                "fs.change",
            ),
        ),
        required_drop=("condition",),
        bad=({"condition": "schedule"}, {"condition": {"type": ""}}),
    ),
    ("watch", "condition.type"): Row(
        "doc-corrected",
        "one of VALID_WATCH_CONDITION_TYPES; unknown refused at startup",
        conditional_required=True,
        probes=tuple(
            ({"condition": {"type": kind}}, lambda node: node.watch_config.condition.type, kind)
            for kind in sorted(VALID_WATCH_CONDITION_TYPES)
        ),
        bad=({"condition": {"type": "no.such.type"}}, {"condition": {"events": ["approved"]}}),
    ),
    ("watch", "condition.events"): Row(
        "doc-corrected",
        base_extra=(("condition", {"type": "fs.change"}),),
        note="documented default [approved] is applied nowhere; parser stores None",
        probes=(
            (
                {"condition": {"type": "git.pr_review", "events": ["approved"]}},
                lambda node: node.watch_config.condition.events,
                ["approved"],
            ),
        ),
        defaults=((lambda node: node.watch_config.condition.events, None),),
        bad=({"condition": {"type": "git.pr_review", "events": "approved"}},),
    ),
    ("watch", "condition.path"): Row(
        "doc-corrected",
        base_extra=(("condition", {"type": "fs.change"}),),
        note="not validated at load; row added",
        probes=(
            (
                {"condition": {"type": "fs.change", "path": "src/**"}},
                lambda node: node.watch_config.condition.path,
                "src/**",
            ),
        ),
        defaults=((lambda node: node.watch_config.condition.path, None),),
    ),
    ("watch", "condition.cron"): Row(
        "doc-corrected",
        base_extra=(("condition", {"type": "fs.change"}),),
        note="not validated at load; row added",
        probes=(
            (
                {"condition": {"type": "schedule", "cron": "0 9 * * *"}},
                lambda node: node.watch_config.condition.cron,
                "0 9 * * *",
            ),
        ),
        defaults=((lambda node: node.watch_config.condition.cron, None),),
    ),
    # ---- fan-out
    ("fan-out", "items"): Row(
        "doc-corrected",
        "required unless dynamic; scalar list non-empty; exclusive with dynamic",
        probes=(
            ({"items": ["a", "b"]}, _cfg("fan_out_config", "items"), ["a", "b"]),
            ({"items": [1, 2]}, _cfg("fan_out_config", "items"), ["1", "2"]),
        ),
        required_drop=("items",),
        bad=({"items": [{"k": "v"}]}, {"items": ["a"], "dynamic": True}),
    ),
    ("fan-out", "dynamic"): Row(
        "doc-corrected",
        "boolean enforced",
        probes=(
            (
                {"dynamic": True, "items": None, "input": _UPSTREAM},
                _cfg("fan_out_config", "dynamic"),
                True,
            ),
        ),
        defaults=((_cfg("fan_out_config", "dynamic"), False),),
        bad=({"dynamic": "yes"},),
    ),
    ("fan-out", "policy"): Row(
        "verified",
        "VALID_FAN_OUT_POLICIES",
        probes=(
            ({"policy": "partial_success"}, _cfg("fan_out_config", "policy"), "partial_success"),
        ),
        defaults=((_cfg("fan_out_config", "policy"), "fail_fast"),),
        bad=({"policy": "whatever"},),
        enum_code_values=frozenset(VALID_FAN_OUT_POLICIES),
    ),
    ("fan-out", "concurrency"): Row(
        "verified",
        "VALID_FAN_OUT_CONCURRENCY",
        probes=(
            ({"concurrency": "sequential"}, _cfg("fan_out_config", "concurrency"), "sequential"),
        ),
        defaults=((_cfg("fan_out_config", "concurrency"), "parallel"),),
        bad=({"concurrency": "whatever"},),
        enum_code_values=frozenset(VALID_FAN_OUT_CONCURRENCY),
    ),
    ("fan-out", "max_parallel"): Row(
        "verified",
        "positive integer, else the engine setting ARTALIZED_MAX_FAN_OUT_PARALLEL",
        probes=(({"max_parallel": 2}, _cfg("fan_out_config", "max_parallel"), 2),),
        defaults=((_cfg("fan_out_config", "max_parallel"), None),),
        bad=({"max_parallel": 0}, {"max_parallel": True}, {"max_parallel": "two"}),
    ),
    ("fan-out", "outputs"): Row(
        "verified",
        "aggregation block of ${nodes.<inner>.<key>}[]",
        probes=(
            (
                {"outputs": {"all": "${nodes.inner.out}[]"}},
                lambda node: sorted(node.fan_out_config.aggregated_outputs),
                ["all"],
            ),
        ),
        defaults=((_cfg("fan_out_config", "aggregated_outputs"), {}),),
    ),
    ("fan-out", "as"): Row(
        "doc-corrected",
        "reserved pipeline/nodes/item refused",
        probes=(({"as": "outer"}, _cfg("fan_out_config", "as_alias"), "outer"),),
        defaults=((_cfg("fan_out_config", "as_alias"), None),),
        bad=({"as": "item"}, {"as": "nodes"}, {"as": ""}),
    ),
    ("fan-out", "stub_arity"): Row(
        "doc-corrected",
        "dynamic only; bool refused; positive int",
        conditional_required=True,
        probes=(
            (
                {"dynamic": True, "items": None, "input": _UPSTREAM, "stub_arity": 3},
                _cfg("fan_out_config", "stub_arity"),
                3,
            ),
        ),
        defaults=((_cfg("fan_out_config", "stub_arity"), None),),
        bad=(
            {"dynamic": True, "items": None, "input": _UPSTREAM, "stub_arity": True},
            {"dynamic": True, "items": None, "input": _UPSTREAM, "stub_arity": 0},
        ),
    ),
    # ---- merge
    ("merge", "input"): Row(
        "doc-corrected",
        "needs a fan-out ancestor (startup); converge form wins when both set",
        conditional_required=True,
        probes=(
            ({"input": {"y": "${nodes.f.output}"}}, _attr("input_map"), {"y": "${nodes.f.output}"}),
        ),
    ),
    ("merge", "converge"): Row(
        "doc-corrected",
        "at least 2 entries; one-hop logic trace; named literal rejected",
        conditional_required=True,
        probes=(
            (
                {"input": None, "converge": ["a.out", "b.out"]},
                lambda node: len(node.merge_inputs),
                2,
            ),
        ),
        bad=({"input": None, "converge": ["a.out"]},),
    ),
    # ---- review
    ("review", "side_effects"): _SIDE_EFFECTS_ROW,
    ("review", "input"): Row(
        "verified",
        "exactly one key and exactly one node ref, both at parse time",
        probes=(
            ({"input": {"y": "${nodes.q.output}"}}, _attr("input_map"), {"y": "${nodes.q.output}"}),
        ),
        required_drop=("input",),
        bad=(
            {"input": {"a": "${nodes.p.output}", "b": "${nodes.q.output}"}},
            {"input": {"a": "literal"}},
        ),
    ),
    ("review", "— (producer-side) produces"): Row(
        "verified",
        "declared on the producer; the OutputContract shape",
    ),
    ("review", "— (producer-side) produces.decision_form"): Row(
        "verified",
        "declared on the producer; validated at startup by parse_decision_form",
    ),
    # ---- pipeline
    ("pipeline", "pipeline"): Row(
        "verified",
        "non-empty string required",
        probes=(({"pipeline": "other"}, _cfg("pipeline_node_config", "name"), "other"),),
        required_drop=("pipeline",),
    ),
    ("pipeline", "inputs"): Row(
        "doc-corrected",
        "mapping; list refused; mapping value only {default}",
        probes=(
            (
                {"inputs": {"p": "${pipeline.q}"}},
                _cfg("pipeline_node_config", "inputs"),
                {"p": "${pipeline.q}"},
            ),
        ),
        defaults=((_cfg("pipeline_node_config", "inputs"), {}),),
        bad=({"inputs": ["p"]}, {"inputs": {"p": {"other": 1}}}),
    ),
    ("pipeline", "inputs.<name>.default"): Row(
        "verified",
        "scalar; non-scalar refused",
        probes=(
            (
                {"inputs": {"p": {"default": "v"}}},
                _cfg("pipeline_node_config", "defaults"),
                {"p": "v"},
            ),
        ),
        bad=({"inputs": {"p": {"default": ["v"]}}},),
    ),
    ("pipeline", "working_directory"): Row(
        "verified",
        "agent and pipeline only; non-empty string; resolved and confined to the workspace at run time",
        probes=(({"working_directory": "checkout"}, _attr("working_directory"), "checkout"),),
        defaults=((_attr("working_directory"), None),),
        bad=({"working_directory": ""}, {"working_directory": 5}),
    ),
    ("pipeline", "capture_ending"): Row(
        "verified",
        "list of strings; statuses, emptiness, node type and region are checked at startup",
        probes=(
            (
                {"capture_ending": ["halted", "failed"]},
                _attr("capture_ending"),
                ["halted", "failed"],
            ),
        ),
        defaults=((_attr("capture_ending"), None),),
        bad=({"capture_ending": "halted"}, {"capture_ending": [1]}),
    ),
    ("pipeline", "base_session"): Row(
        "doc-corrected",
        "predecessor also accepted; pairing verified",
        probes=(
            ({"base_session": "up"}, _attr("base_session"), "up"),
            ({"base_session": "predecessor"}, _attr("base_session"), "predecessor"),
        ),
        defaults=((_attr("base_session"), None),),
    ),
}


# --------------------------------------------------------------------------- doc parsing


@dataclass(frozen=True)
class DocRow:
    doc: str
    label: str
    cells: tuple[str, ...]

    @property
    def location(self) -> str:
        return f"doc/nodes/{self.doc}.md row `{self.label}`"


def _split_row(line: str) -> list[str]:
    return [cell.strip() for cell in _ROW_SPLIT.split(line.strip())[1:-1]]


def _parse_tables(doc: str) -> tuple[list[DocRow], list[tuple[str, ...]]]:
    """Return every canonical-header table row of ``doc`` and each header seen."""
    rows: list[DocRow] = []
    headers: list[tuple[str, ...]] = []
    in_table = False
    for line in (_NODE_DOCS / f"{doc}.md").read_text().splitlines():
        if not line.startswith("|"):
            in_table = False
            continue
        cells = _split_row(line)
        if cells and cells[0] == "Property":
            headers.append(tuple(cells))
            in_table = True
        elif in_table and not cells[0].startswith("---"):
            rows.append(DocRow(doc, _BACKTICKED.sub(r"\1", cells[0]), tuple(cells)))
    return rows, headers


_DOC_STEMS = ["README"] + sorted(member.value for member in NodeType)
_ALL_ROWS: list[DocRow] = []
_HEADERS: dict[str, list[tuple[str, ...]]] = {}
for _stem in _DOC_STEMS:
    _doc_rows, _doc_headers = _parse_tables(_stem)
    _ALL_ROWS.extend(_doc_rows)
    _HEADERS[_stem] = _doc_headers

_ROW_IDS = [f"{row.doc}:{row.label}" for row in _ALL_ROWS]


def _property_names(row: DocRow) -> list[str]:
    """Backticked property names in the first cell (handles ``a / b / c`` rows)."""
    return [
        name
        for name in _BACKTICKED.findall(row.cells[0])
        if name != "produces" or "—" not in row.cells[0]
    ]


def _common_types_for(doc: str) -> list[str]:
    return [member.value for member in NodeType] if doc == "README" else [doc]


# --------------------------------------------------------------------------- structure


class TestDocStructure:
    def test_every_node_type_has_a_reference_with_a_property_table(self):
        for stem in _DOC_STEMS:
            assert _HEADERS[stem], f"doc/nodes/{stem}.md has no property table"

    def test_every_property_table_uses_the_canonical_header(self):
        for stem, headers in _HEADERS.items():
            for header in headers:
                assert header == _CANONICAL_HEADER, (
                    f"doc/nodes/{stem}.md property table header {header} is not {_CANONICAL_HEADER}"
                )

    def test_every_honored_on_cell_uses_the_closed_vocabulary(self):
        for row in _ALL_ROWS:
            assert row.cells[5] in _HONORED_ON_VOCABULARY, (
                f"{row.location}: Honored on cell {row.cells[5]!r} is outside {_HONORED_ON_VOCABULARY}"
            )

    def test_every_documented_row_has_exactly_one_registry_entry(self):
        missing = [
            f"{row.doc}:{row.label}"
            for row in _ALL_ROWS
            if (row.doc, row.label) not in ROW_REGISTRY
        ]
        assert not missing, f"documented rows with no curated registry entry: {missing}"

    def test_no_registry_entry_outlives_its_documented_row(self):
        documented = {(row.doc, row.label) for row in _ALL_ROWS}
        stale = sorted(set(ROW_REGISTRY) - documented)
        assert not stale, f"registry entries with no documented row: {stale}"

    def test_every_row_carries_a_known_disposition(self):
        for key, row in ROW_REGISTRY.items():
            assert row.disposition in {"verified", "doc-corrected", "code-fixed"}, (
                f"registry entry {key}: unknown disposition {row.disposition!r}"
            )


class TestResolutionPathStatements:
    def test_model_and_context_rows_state_they_are_read_from_the_pipeline_node_only(self):
        # engine._BUNDLE_EXECUTION_FIELDS is what the bundle validator refuses; the docs
        # must say so for every AI-invoking type that documents the field.
        refused_fields = set(engine._BUNDLE_EXECUTION_FIELDS)
        assert refused_fields == {"model", "context"}
        for row in _ALL_ROWS:
            if row.doc not in {"agent", "agent_router"}:
                continue
            names = _property_names(row)
            if refused_fields & set(names):
                assert "pipeline node" in row.cells[4], (
                    f"{row.location}: must state it is read from the pipeline node only, not a "
                    f"contract-plus-binding bundle"
                )

    def test_the_model_default_never_claims_a_contract_or_binding_default(self):
        for row in _ALL_ROWS:
            if "model" in _property_names(row):
                default_cell = row.cells[3].lower()
                assert "contract" not in default_cell and "binding" not in default_cell, (
                    f"{row.location}: Default cell names a contract/binding default"
                )


# --------------------------------------------------------------------------- mechanical


def _literal(cell: str) -> tuple[bool, Any]:
    """A Default cell that is exactly one backticked literal -> (True, python value)."""
    match = re.fullmatch(r"`([^`]*)`", cell.strip())
    if not match:
        return False, None
    text = match.group(1)
    table = {"false": False, "true": True, "[]": [], "{}": {}, "null": None}
    if text in table:
        return True, table[text]
    if re.fullmatch(r"-?\d+", text):
        return True, int(text)
    return True, text.strip('"')


@pytest.mark.parametrize("row", _ALL_ROWS, ids=_ROW_IDS)
class TestRowAgainstImplementation:
    def _entry(self, row: DocRow) -> Row:
        return ROW_REGISTRY[(row.doc, row.label)]

    def test_name_is_read_by_the_parser(self, row):
        entry = self._entry(row)
        for doc in (
            _common_types_for(row.doc)
            if row.doc == "README" and row.label in {"group", "headline", "result", "uuid"}
            else [row.doc]
        ):
            for extra, reader, expected in entry.probes:
                probe = {key: value for key, value in extra.items() if value is not None}
                drop = tuple(key for key, value in extra.items() if value is None)
                node = _parsed(doc, probe, drop)
                assert reader(node) == expected, (
                    f"{row.location} ({doc} node): probing {extra} parsed to {reader(node)!r}, "
                    f"documented behaviour expects {expected!r}"
                )

    def test_required_cell_matches_omission_behaviour(self, row):
        entry = self._entry(row)
        required = row.cells[1]
        top_level = tuple(name.split(".")[0] for name in _property_names(row) if "." not in name)
        base = dict(entry.base_extra)
        if entry.required_drop:
            assert _problems(_build(row.doc, base, drop=entry.required_drop)), (
                f"{row.location}: documented as required but a node without "
                f"{entry.required_drop} is accepted"
            )
        elif entry.conditional_required:
            assert required, f"{row.location}: empty Required cell"
        elif required == "Yes":
            assert _problems(_build(row.doc, base, drop=top_level)), (
                f"{row.location}: documented `Yes` but a node without it is accepted"
            )
        elif required.startswith("No"):
            droppable = tuple(key for key in top_level if key not in _STRUCTURAL_KEYS)
            problems = _problems(_build(row.doc, base, drop=droppable))
            assert not problems, (
                f"{row.location}: documented `No` but a node without it is refused: {problems}"
            )
        else:
            pytest.fail(
                f"{row.location}: prose Required cell {required!r} needs `required_drop` "
                f"or `conditional_required` in the registry"
            )

    def test_default_cell_matches_the_parsed_default(self, row):
        entry = self._entry(row)
        is_literal, documented = _literal(row.cells[3])
        top_level = tuple(name.split(".")[0] for name in _property_names(row) if "." not in name)
        droppable = tuple(key for key in top_level if key not in _STRUCTURAL_KEYS)
        for reader, registry_expected in entry.defaults:
            observed = reader(_parsed(row.doc, dict(entry.base_extra), drop=droppable))
            assert observed == registry_expected, (
                f"{row.location}: parsed default {observed!r}, registry expects {registry_expected!r}"
            )
            if (
                is_literal
                and isinstance(documented, (bool, int, str))
                and not entry.default_is_alias
            ):
                assert observed == documented, (
                    f"{row.location}: Default cell documents {documented!r} but the parser "
                    f"yields {observed!r}"
                )

    def test_type_cell_matches_the_probed_value_type(self, row):
        scalar_checks = {
            "boolean": lambda value: isinstance(value, bool),
            "integer": lambda value: isinstance(value, int) and not isinstance(value, bool),
            "string": lambda value: isinstance(value, str),
        }
        documented_type = row.cells[2].strip()
        check = scalar_checks.get(documented_type)
        names = _property_names(row)
        if check is None or len(names) != 1:
            return
        for extra, _reader, _expected in self._entry(row).probes:
            value = extra.get(names[0])
            if value is not None:
                assert check(value), (
                    f"{row.location}: Type cell documents {documented_type!r} but the accepted "
                    f"probe value is {value!r}"
                )

    def test_wrongly_typed_values_are_rejected(self, row):
        for extra in self._entry(row).bad:
            drop = tuple(key for key, value in extra.items() if value is None)
            probe = {key: value for key, value in extra.items() if value is not None}
            assert _problems(_build(row.doc, probe, drop)), (
                f"{row.location} ({row.doc} node): {extra} is accepted but the documented "
                f"type/validation says it is refused"
            )

    def test_enum_cell_equals_the_code_set(self, row):
        code_values = self._entry(row).enum_code_values
        if code_values is None:
            return
        type_literals = set(_BACKTICKED.findall(row.cells[2]))
        if type_literals:
            assert type_literals == set(code_values), (
                f"{row.location}: Type cell enumerates {sorted(type_literals)} but the code "
                f"allows {sorted(code_values)}"
            )
        else:
            documented = set(_BACKTICKED.findall(row.cells[4]))
            assert set(code_values) <= documented, (
                f"{row.location}: Validation cell omits allowed values "
                f"{sorted(set(code_values) - documented)}"
            )

    def test_curated_prose_assertion_holds(self, row):
        check = self._entry(row).extra_check
        if check is not None:
            check()


# --------------------------------------------------------------------------- reverse


# `type`/`prefab`/`fragment` are structural; `skill` is a refused legacy key; `branch` is a
# refused key; `mode` is the `outputs:` routing sub-key, documented in script.md.
_UNDOCUMENTED_BUT_INTERNAL = frozenset(
    {"type", "prefab", "fragment", "skill", "command", "branch", "mode"}
)


class TestEveryAcceptedKeyIsDocumented:
    def test_every_key_the_parser_reads_appears_in_the_node_reference(self):
        source = Path(engine.__file__).read_text()
        start = source.index("def _parse_node(")
        end = source.index("\ndef ", start + 1)
        read_keys = set(re.findall(r'raw\.get\("([a-z_]+)"', source[start:end]))
        read_keys |= set(re.findall(r'"([a-z_]+)" in raw', source[start:end]))
        documented = {name.split(".")[0] for row in _ALL_ROWS for name in _property_names(row)}
        documented |= {"outputs", "converge", "as", "input", "dynamic", "stub_arity", "inputs"}
        undocumented = sorted(read_keys - documented - _UNDOCUMENTED_BUT_INTERNAL)
        assert not undocumented, (
            f"_parse_node reads keys no doc/nodes/*.md property table documents: {undocumented}"
        )

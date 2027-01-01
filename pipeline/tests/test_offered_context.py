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
"""REQ-PLATFORM-062 task-01: offered-context recording."""

from __future__ import annotations

import asyncio
import json
import sqlite3

from artalized_pipeline.identity import (
    IdentityStore,
    RunStatus,
    _migrate_node_run_offered_context_table,
)
from artalized_pipeline.invocation_evidence import InvocationEvidence
from artalized_pipeline.node_turns import NodeTurn
from artalized_pipeline.offered_context import (
    OfferedContext,
    complete_offered_context,
    estimate_tokens,
    offered_context_from_init,
    prefix_from_turns,
)
from artalized_pipeline.runner import _stream_agent_json
from artalized_pipeline.sandbox import SandboxPolicy

INIT = {
    "type": "system",
    "subtype": "init",
    "session_id": "s1",
    "tools": ["Read", "Bash", "mcp__ws__read_file", "mcp__ws__write_file", "mcp__other__ping"],
    "mcp_servers": [{"name": "ws", "status": "connected"}, {"name": "dead", "status": "failed"}],
}


def _turn0(input_tokens=5, write=100, read=20):
    return NodeTurn(0, "human_prompt", "node_prompt", None, None, input_tokens, 1, write, read)


class TestParsing:
    def test_splits_builtin_and_mcp_tools(self):
        offered = offered_context_from_init(INIT)
        assert offered.builtin_tools == ["Read", "Bash"]
        by_name = {s["name"]: s for s in offered.mcp_servers}
        assert by_name["ws"]["tools"] == ["mcp__ws__read_file", "mcp__ws__write_file"]
        assert by_name["ws"]["status"] == "connected"
        assert by_name["dead"]["tools"] == []
        assert by_name["other"]["tools"] == ["mcp__other__ping"]
        assert offered.source == "claude_code.init"

    def test_malformed_returns_none(self):
        assert offered_context_from_init({"type": "assistant"}) is None
        assert (
            offered_context_from_init({"type": "system", "subtype": "init", "tools": "x"}) is None
        )
        assert offered_context_from_init("nope") is None

    def test_prefix(self):
        assert prefix_from_turns([_turn0()]) == (125, "turn0.input+cache_write+cache_read")
        assert prefix_from_turns([]) == (None, None)


def _setup(tmp_path):
    store = IdentityStore(tmp_path / "state.db")
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="n1")
    return store, run, node_run


def _drive(tmp_path, store, run, node_run, events, **kwargs):
    lines = [json.dumps(event) for event in events]
    script = "\n".join(f'printf "%s\\n" {json.dumps(line)}' for line in lines)
    script_path = tmp_path / "agent.sh"
    script_path.write_text(script or "true", encoding="utf-8")
    asyncio.run(
        _stream_agent_json(
            ["/bin/sh", str(script_path)],
            policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="n1",
            registry=None,
            chunk_sink=None,
            workspace_root=tmp_path,
            db_path=store._db_path,
            **kwargs,
        )
    )
    return store.list_offered_context(run["id"], "n1")


def _assistant():
    return {
        "type": "assistant",
        "message": {
            "id": "m1",
            "usage": {
                "input_tokens": 5,
                "output_tokens": 1,
                "cache_creation_input_tokens": 100,
                "cache_read_input_tokens": 20,
            },
            "content": [{"type": "text", "text": "hi"}],
        },
    }


class TestRecording:
    def test_isolated_row(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        rows = _drive(
            tmp_path, store, run, node_run, [INIT, _assistant()], isolate=True, exec_cwd=tmp_path
        )
        assert len(rows) == 1
        row = rows[0]
        assert row["builtin_tools"] == ["Read", "Bash"]
        assert row["instruction_files"] == []
        assert row["instruction_files_best_effort"] is False
        assert row["prefix_tokens"] == 125
        assert row["attempt_number"] == 1

    def test_ambient_row_discovers_files(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        (tmp_path / "CLAUDE.md").write_text("x")
        (tmp_path / ".claude" / "rules").mkdir(parents=True)
        (tmp_path / ".claude" / "rules" / "a.md").write_text("x")
        store, run, node_run = _setup(tmp_path)
        rows = _drive(tmp_path, store, run, node_run, [INIT, _assistant()], exec_cwd=tmp_path)
        row = rows[0]
        assert row["instruction_files"] == [
            str(tmp_path / "CLAUDE.md"),
            str(tmp_path / ".claude" / "rules" / "a.md"),
        ]
        assert row["instruction_files_best_effort"] is True
        assert row["mcp_servers"][0]["name"] == "ws"

    def test_no_init_event_gives_null_lists(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        rows = _drive(
            tmp_path, store, run, node_run, [_assistant()], isolate=True, exec_cwd=tmp_path
        )
        assert rows[0]["builtin_tools"] is None
        assert rows[0]["mcp_servers"] is None
        assert rows[0]["source"] == "unreported"


class TestStore:
    def test_null_vs_empty_round_trip(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
        )
        store.record_offered_context(
            usage_id, OfferedContext(builtin_tools=[], instruction_files=None)
        )
        row = store.list_offered_context(run["id"])[0]
        assert row["builtin_tools"] == []
        assert row["instruction_files"] is None

    def test_instruction_sources_round_trip_through_the_store(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
        )
        sources = [
            {
                "source": "preset:rules",
                "level": "workspace",
                "tokens": 4,
                "files": [{"path": "a.md", "tokens": 4, "note": None, "attributed_to": None}],
                "skipped": [{"path": "e.md", "reason": "resolves_outside_workspace"}],
            }
        ]
        store.record_offered_context(usage_id, OfferedContext(prefix_instruction_sources=sources))
        assert store.list_offered_context(run["id"])[0]["prefix_instruction_sources"] == sources

    def test_unrecorded_instruction_sources_read_back_as_null(self, tmp_path):
        store, run, node_run = _setup(tmp_path)
        usage_id = store.append_invocation_usage(
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="n1",
            invocation_kind="agent_node",
            outcome_status="success",
            usage_reported=False,
        )
        store.record_offered_context(usage_id, OfferedContext())
        assert store.list_offered_context(run["id"])[0]["prefix_instruction_sources"] is None

    def test_migration_is_idempotent(self, tmp_path):
        conn = sqlite3.connect(tmp_path / "x.db")
        _migrate_node_run_offered_context_table(conn)
        _migrate_node_run_offered_context_table(conn)
        assert conn.execute("SELECT COUNT(*) FROM node_run_offered_context").fetchone()[0] == 0


def _evidence(tmp_path, **overrides):
    values = {
        "command": ("claude", "-p", "x" * 40),
        "node_prompt": "x" * 40,
        "instructions_text": None,
        "resumed_session_id": None,
        "session_id": "s1",
        "stdout": "",
        "stderr": "",
        "isolate": False,
        "exec_cwd": tmp_path,
    }
    values.update(overrides)
    return InvocationEvidence(**values)


def _listing_report(**overrides):
    values = {
        "builtin_tools": ["Read"],
        "mcp_servers": [],
        "listed_skills": ["demo-skill"],
        "listed_agents": ["demo-agent"],
        "listed_commands": [],
    }
    values.update(overrides)
    return OfferedContext(**values)


_COMPONENT_KEYS = {
    "total",
    "assistant_base",
    "mcp_tool_schemas",
    "instruction_files",
    "listings",
    "node_prompt",
    "unattributed",
}


class TestEstimateTokens:
    def test_boundaries(self):
        assert estimate_tokens("") == 0
        assert estimate_tokens("abcd") == 1
        assert estimate_tokens("abcde") == 2


class TestInitListings:
    def test_listing_names_are_kept(self):
        event = {**INIT, "skills": ["a"], "agents": [], "slash_commands": ["compact"]}
        parsed = offered_context_from_init(event)
        assert parsed.listed_skills == ["a"]
        assert parsed.listed_agents == []
        assert parsed.listed_commands == ["compact"]

    def test_absent_listing_keys_stay_none(self):
        parsed = offered_context_from_init(INIT)
        assert parsed.listed_skills is None
        assert parsed.listed_agents is None
        assert parsed.listed_commands is None


class TestPrefixComposition:
    def _fresh_workspace(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        (tmp_path / "CLAUDE.md").write_text("c" * 80)
        skill_dir = tmp_path / ".claude" / "skills" / "demo-skill"
        skill_dir.mkdir(parents=True)
        (skill_dir / "SKILL.md").write_text(
            "---\nname: demo-skill\ndescription: does things\n---\nbody"
        )
        agents_dir = tmp_path / ".claude" / "agents"
        agents_dir.mkdir(parents=True)
        (agents_dir / "demo-agent.md").write_text(
            "---\nname: demo-agent\ndescription: helps\n---\nbody"
        )

    def test_fresh_ambient_invocation(self, tmp_path, monkeypatch):
        self._fresh_workspace(tmp_path, monkeypatch)
        result = complete_offered_context(
            _listing_report(), turns=[_turn0(5, 400, 20)], evidence=_evidence(tmp_path)
        )
        assert set(result.prefix_derivation) == _COMPONENT_KEYS
        assert all(result.prefix_derivation.values())
        assert result.prefix_tokens == 425
        assert result.prefix_node_prompt_tokens == 10
        assert result.prefix_instruction_file_tokens == 20
        assert result.prefix_listing_tokens == estimate_tokens(
            "demo-skilldoes things"
        ) + estimate_tokens("demo-agenthelps")
        assert result.prefix_mcp_tool_schema_tokens is None
        assert result.prefix_derivation["mcp_tool_schemas"].startswith("unknown:")
        assert result.prefix_assistant_base_tokens is None
        assert result.prefix_derivation["assistant_base"] == "unknown:needs_all_components"
        known = (
            result.prefix_node_prompt_tokens
            + result.prefix_instruction_file_tokens
            + result.prefix_listing_tokens
        )
        assert result.prefix_unattributed_tokens == 425 - known
        assert result.prefix_derivation["total"] == "measured:turn0.input+cache_write+cache_read"
        assert result.prefix_derivation["instruction_files"].endswith(";best_effort")

    def test_isolated_with_injected_instructions(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        evidence = _evidence(tmp_path, isolate=True, instructions_text="i" * 40)
        result = complete_offered_context(
            _listing_report(listed_skills=[], listed_agents=[]),
            turns=[_turn0()],
            evidence=evidence,
        )
        assert result.prefix_instruction_file_tokens == 10
        assert result.prefix_derivation["instruction_files"] == "estimated:chars/4"
        assert result.prefix_listing_tokens == 0
        assert result.prefix_derivation["listings"] == "reported_empty"

    def test_per_source_figures_replace_and_sum_to_the_component(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        sources = (
            {
                "source": "preset:project_memory",
                "level": "node",
                "tokens": 7,
                "files": [],
                "skipped": [],
            },
            {"source": "file:docs/a.md", "level": "node", "tokens": 5, "files": [], "skipped": []},
        )
        evidence = _evidence(
            tmp_path, isolate=True, instructions_text="i" * 400, instruction_sources=sources
        )
        result = complete_offered_context(
            _listing_report(listed_skills=[], listed_agents=[]),
            turns=[_turn0()],
            evidence=evidence,
        )
        assert result.prefix_instruction_file_tokens == 12
        assert result.prefix_derivation["instruction_files"] == "estimated:chars/4"
        assert [entry["source"] for entry in result.prefix_instruction_sources] == [
            "preset:project_memory",
            "file:docs/a.md",
        ]
        assert result.prefix_instruction_file_tokens == sum(
            entry["tokens"] for entry in result.prefix_instruction_sources
        )

    def test_declared_sources_that_loaded_nothing_record_zero_entries(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        sources = (
            {
                "source": "preset:rules",
                "level": "pipeline",
                "tokens": 0,
                "files": [],
                "skipped": [],
            },
        )
        evidence = _evidence(tmp_path, isolate=True, instruction_sources=sources)
        result = complete_offered_context(_listing_report(), turns=[_turn0()], evidence=evidence)
        assert result.prefix_instruction_file_tokens == 0
        assert result.prefix_instruction_sources == [dict(sources[0])]

    def test_no_declared_sources_leaves_the_attribution_unknown(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        result = complete_offered_context(
            _listing_report(),
            turns=[_turn0()],
            evidence=_evidence(tmp_path, isolate=True, instructions_text="i" * 40),
        )
        assert result.prefix_instruction_sources is None

    def test_isolated_without_instructions_is_exactly_zero(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        result = complete_offered_context(
            _listing_report(), turns=[_turn0()], evidence=_evidence(tmp_path, isolate=True)
        )
        assert result.prefix_instruction_file_tokens == 0
        assert result.prefix_derivation["instruction_files"] == "exact:none_loaded"

    def test_resumed_invocation_has_no_base_or_unattributed(self, tmp_path, monkeypatch):
        self._fresh_workspace(tmp_path, monkeypatch)
        result = complete_offered_context(
            _listing_report(),
            turns=[_turn0()],
            evidence=_evidence(tmp_path, resumed_session_id="prev"),
        )
        assert result.prefix_assistant_base_tokens is None
        assert result.prefix_unattributed_tokens is None
        label = "unknown:resumed_session_history_in_total"
        assert result.prefix_derivation["assistant_base"] == label
        assert result.prefix_derivation["unattributed"] == label

    def test_missing_listing_keys_give_null_listings(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        result = complete_offered_context(
            offered_context_from_init(INIT), turns=[_turn0()], evidence=_evidence(tmp_path)
        )
        assert result.prefix_listing_tokens is None
        assert result.prefix_derivation["listings"] == "unknown:not_reported"

    def test_unresolved_listing_is_unknown(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        result = complete_offered_context(
            _listing_report(), turns=[_turn0()], evidence=_evidence(tmp_path)
        )
        assert result.prefix_listing_tokens is None
        assert result.prefix_derivation["listings"] == "unknown:unresolved_listing"

    def test_no_turn_zero_leaves_everything_unknown(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        result = complete_offered_context(None, turns=[], evidence=_evidence(tmp_path))
        assert result.prefix_tokens is None
        assert result.prefix_assistant_base_tokens is None
        assert result.prefix_unattributed_tokens is None
        assert result.prefix_derivation["total"] == "unknown:no_turn0"

    def test_missing_evidence_is_all_unknown(self):
        result = complete_offered_context(None, turns=[_turn0()], evidence=None)
        assert result.prefix_node_prompt_tokens is None
        assert result.prefix_derivation["node_prompt"] == "unknown:no_evidence"

    def test_all_components_known_gives_residual_base(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        report = _listing_report(listed_skills=[], listed_agents=[])
        result = complete_offered_context(
            report, turns=[_turn0(5, 400, 20)], evidence=_evidence(tmp_path, isolate=True)
        )
        # mcp schemas are never reported by the Claude Code backend, so base stays unknown
        assert result.prefix_assistant_base_tokens is None

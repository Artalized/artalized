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
"""REQ-UI-109: the skill.read / skill.write verbs (TC-003, TC-004 server half)."""

import hashlib
import json

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, VerifiedIdentity
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore


class _Verifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        return VerifiedIdentity(user_sub="test-user", email="test@example.com")


@pytest.fixture
async def server(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    sessions = SessionStore(tmp_path / "sessions.db")
    sessions.open()
    instance = WebSocketAPI(
        PipelineRegistry(store),
        store,
        PipelineRunner(PipelineRegistry(store), pipeline_fn=lambda *args, **kwargs: None),
        ProjectRegistry(store),
        object(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_Verifier(),
        session_store=sessions,
    )
    await instance.start(host="127.0.0.1", port=0)
    yield instance
    await instance.stop()
    store.close()


async def _call(server, message: dict) -> dict:
    port = server._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


def _hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _workspace_skill(tmp_path, node="analyse", body="# Skill\n"):
    workspace = tmp_path / "ws"
    skill_dir = workspace / ".artalized" / "nodes" / node
    skill_dir.mkdir(parents=True)
    (skill_dir / "context.md").write_text(body, encoding="utf-8")
    return workspace, skill_dir / "context.md"


def _read(workspace, ref):
    return {"type": "skill.read", "workspace": str(workspace), "skill_ref": ref}


def _write(workspace, ref, content, expected_hash):
    return {
        "type": "skill.write",
        "workspace": str(workspace),
        "skill_ref": ref,
        "content": content,
        "expected_hash": expected_hash,
    }


async def test_read_bare_ref_returns_content_hash_and_path(server, tmp_path):
    workspace, _ = _workspace_skill(tmp_path)
    reply = await _call(server, _read(workspace, "analyse"))
    assert reply["type"] == "skill.read_ok"
    assert reply["content"] == "# Skill\n"
    assert reply["content_hash"] == _hash("# Skill\n")
    assert reply["path"] == ".artalized/nodes/analyse/context.md"
    assert reply["read_only"] is False
    assert "read_only_reason" not in reply


async def test_read_missing_fields_and_not_found(server, tmp_path):
    workspace, _ = _workspace_skill(tmp_path)
    reply = await _call(server, {"type": "skill.read", "workspace": str(workspace)})
    assert (reply["type"], reply["code"]) == ("skill.read_error", "missing_fields")
    reply = await _call(server, _read(workspace, "ghost"))
    assert reply["code"] == "not_found"
    assert reply["skill_ref"] == "ghost"


@pytest.mark.parametrize("ref", ["a:b:c", ":node", "pack:", "../x", "pack:../x"])
async def test_read_malformed_ref_is_invalid(server, tmp_path, ref):
    workspace, _ = _workspace_skill(tmp_path)
    reply = await _call(server, _read(workspace, ref))
    assert reply["type"] == "skill.read_error"
    assert reply["code"] in {"invalid_reference", "not_found"}
    if ref in {"a:b:c", ":node", "pack:", "pack:../x"}:
        assert reply["code"] == "invalid_reference"


async def test_read_first_party_skill_is_read_only_without_leaking_path(
    server, tmp_path, monkeypatch
):
    pack_source = tmp_path / "platform" / "packs"
    skill = pack_source / "reference" / "nodes" / "judge" / "context.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("# Judge\n", encoding="utf-8")
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    workspace = tmp_path / "ws"
    workspace.mkdir()

    reply = await _call(server, _read(workspace, "reference:judge"))

    assert reply["type"] == "skill.read_ok"
    assert reply["read_only"] is True
    assert "ships with the platform" in reply["read_only_reason"]
    assert reply["path"] == "platform:reference/nodes/judge/context.md"
    assert str(tmp_path) not in reply["path"]


async def test_write_first_party_skill_is_refused_with_same_reason(server, tmp_path, monkeypatch):
    pack_source = tmp_path / "platform" / "packs"
    skill = pack_source / "reference" / "nodes" / "judge" / "context.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("# Judge\n", encoding="utf-8")
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    workspace = tmp_path / "ws"
    workspace.mkdir()
    read = await _call(server, _read(workspace, "reference:judge"))

    reply = await _call(server, _write(workspace, "reference:judge", "x", None))

    assert (reply["type"], reply["code"]) == ("skill.write_error", "read_only")
    assert reply["message"] == read["read_only_reason"]
    assert skill.read_text(encoding="utf-8") == "# Judge\n"


async def test_write_with_matching_hash_saves_and_returns_new_hash(server, tmp_path):
    workspace, path = _workspace_skill(tmp_path)
    reply = await _call(server, _write(workspace, "analyse", "# New\n", _hash("# Skill\n")))
    assert reply["type"] == "skill.write_ok"
    assert reply["content_hash"] == _hash("# New\n")
    assert path.read_text(encoding="utf-8") == "# New\n"
    assert [p.name for p in path.parent.iterdir()] == ["context.md"]


async def test_write_with_stale_hash_conflicts_and_leaves_file(server, tmp_path):
    workspace, path = _workspace_skill(tmp_path)
    reply = await _call(server, _write(workspace, "analyse", "# New\n", _hash("old")))
    assert (reply["type"], reply["code"]) == ("skill.write_error", "conflict")
    assert reply["current_hash"] == _hash("# Skill\n")
    assert path.read_text(encoding="utf-8") == "# Skill\n"


async def test_write_with_null_hash_overwrites(server, tmp_path):
    workspace, path = _workspace_skill(tmp_path)
    reply = await _call(server, _write(workspace, "analyse", "# Forced\n", None))
    assert reply["type"] == "skill.write_ok"
    assert path.read_text(encoding="utf-8") == "# Forced\n"


async def test_write_missing_content_and_missing_skill(server, tmp_path):
    workspace, _ = _workspace_skill(tmp_path)
    reply = await _call(
        server,
        {"type": "skill.write", "workspace": str(workspace), "skill_ref": "analyse"},
    )
    assert reply["code"] == "missing_fields"
    reply = await _call(server, _write(workspace, "ghost", "x", None))
    assert reply["code"] == "not_found"
    assert not (workspace / ".artalized" / "nodes" / "ghost").exists()


async def test_symlinked_skill_pointing_outside_workspace_is_refused(server, tmp_path):
    workspace, path = _workspace_skill(tmp_path)
    outside = tmp_path / "secret.md"
    outside.write_text("hunter2", encoding="utf-8")
    path.unlink()
    path.symlink_to(outside)

    read = await _call(server, _read(workspace, "analyse"))
    write = await _call(server, _write(workspace, "analyse", "pwn", None))

    assert read["code"] == "outside_workspace"
    assert "hunter2" not in json.dumps(read)
    assert write["code"] == "outside_workspace"
    assert outside.read_text(encoding="utf-8") == "hunter2"


async def test_ui_skill_wire_fixture_matches_real_reply_shapes(server, tmp_path, monkeypatch):
    """server/artalized_server/wire_fixtures/skill_wire.json mirrors the real handlers' key sets."""
    from pathlib import Path

    fixture = json.loads(
        (
            Path(__file__).resolve().parents[2]
            / "server"
            / "artalized_server"
            / "wire_fixtures"
            / "skill_wire.json"
        ).read_text(encoding="utf-8")
    )
    pack_source = tmp_path / "platform" / "packs"
    first_party = pack_source / "reference" / "nodes" / "judge" / "context.md"
    first_party.parent.mkdir(parents=True)
    first_party.write_text("# Judge\n", encoding="utf-8")
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    workspace, _ = _workspace_skill(tmp_path)

    real = {
        "read_ok": await _call(server, _read(workspace, "analyse")),
        "read_only_read_ok": await _call(server, _read(workspace, "reference:judge")),
        "write_ok": await _call(server, _write(workspace, "analyse", "# New\n", None)),
        "write_conflict": await _call(server, _write(workspace, "analyse", "# X\n", _hash("old"))),
    }

    assert set(fixture) == set(real)
    for name, reply in real.items():
        assert set(fixture[name]) == set(reply), name
        assert fixture[name]["type"] == reply["type"], name


# ---------------------------------------------------------------------------
# REQ-UI-117: skill.read / skill.write resolve a node's contract through the
# pipeline's active binding.
# ---------------------------------------------------------------------------

_PACK = "flowpack"
_CONTRACT = "flow.step"


def _bound_pack(
    pack_root,
    *,
    profile_entries=None,
    declared_profile=None,
    skill_body="# Step\n",
    pack=_PACK,
):
    """Lay out a pack with one pipeline, bindings and a slash-nested node."""
    profile_entries = profile_entries or {
        "default": {_CONTRACT: f"{pack}:flow/step"},
    }
    (pack_root / "pipelines").mkdir(parents=True)
    header = "pipeline:\n  id: flow\n"
    if declared_profile is not None:
        header += f"  binding_profile: {declared_profile}\n"
    (pack_root / "pipelines" / "flow.yaml").write_text(
        header + f"  nodes:\n    step:\n      type: agent\n      contract: {_CONTRACT}\n",
        encoding="utf-8",
    )
    (pack_root / "bindings").mkdir()
    for profile, resolve in profile_entries.items():
        entries = "".join(f"    {key}: {value}\n" for key, value in resolve.items())
        (pack_root / "bindings" / f"flow.{profile}.binding.yaml").write_text(
            f"binding:\n  pipeline: flow\n  profile: {profile}\n  ai_tool: claude\n"
            f"  resolve:\n{entries}",
            encoding="utf-8",
        )
    skill = pack_root / "nodes" / "flow" / "step" / "context.md"
    skill.parent.mkdir(parents=True)
    skill.write_text(skill_body, encoding="utf-8")
    return skill


def _authored_workspace(tmp_path, **kwargs):
    workspace = tmp_path / "ws"
    skill = _bound_pack(workspace / ".artalized" / "packs" / _PACK, **kwargs)
    return workspace, skill


def _register(server, workspace, config):
    return server._registry.register(str(workspace), config).id


def _bound_read(workspace, pipeline_id, contract=_CONTRACT, **extra):
    return {**_read(workspace, contract), "pipeline_id": pipeline_id, **extra}


def _bound_write(workspace, pipeline_id, content, contract=_CONTRACT, **extra):
    return {**_write(workspace, contract, content, None), "pipeline_id": pipeline_id, **extra}


_AUTHORED_CONFIG = f".artalized/packs/{_PACK}/pipelines/flow.yaml"


async def test_bound_contract_opens_the_slash_nested_pack_skill(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    reply = await _call(server, _bound_read(workspace, pipeline_id))

    assert reply["type"] == "skill.read_ok"
    assert reply["skill_ref"] == _CONTRACT
    assert reply["content"] == "# Step\n"
    assert reply["path"] == f".artalized/packs/{_PACK}/nodes/flow/step/context.md"
    assert reply["read_only"] is False


async def test_workspace_copy_saves_and_rereads_unchanged(server, tmp_path):
    workspace, skill = _authored_workspace(tmp_path)
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    written = await _call(server, _bound_write(workspace, pipeline_id, "# Edited\n"))
    reread = await _call(server, _bound_read(workspace, pipeline_id))

    assert written["type"] == "skill.write_ok"
    assert skill.read_text(encoding="utf-8") == "# Edited\n"
    assert reread["content"] == "# Edited\n"
    assert reread["content_hash"] == written["content_hash"] == _hash("# Edited\n")


async def test_first_party_bound_skill_is_read_only_with_copy_hint(server, tmp_path, monkeypatch):
    pack_source = tmp_path / "platform" / "packs"
    skill = _bound_pack(pack_source / _PACK)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    workspace = tmp_path / "ws"
    workspace.mkdir()
    pipeline_id = _register(server, workspace, f"{_PACK}:pipelines/flow.yaml")

    read = await _call(server, _bound_read(workspace, pipeline_id))
    write = await _call(server, _bound_write(workspace, pipeline_id, "pwn"))

    assert read["type"] == "skill.read_ok"
    assert read["read_only"] is True
    assert "Copy the node into .artalized/nodes/" in read["read_only_reason"]
    assert read["path"] == f"platform:{_PACK}/nodes/flow/step/context.md"
    assert str(tmp_path) not in read["path"]
    assert (write["type"], write["code"]) == ("skill.write_error", "read_only")
    assert skill.read_text(encoding="utf-8") == "# Step\n"


async def test_contract_without_binding_entry_falls_back_to_the_pipelines_pack(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    pack_root = workspace / ".artalized" / "packs" / _PACK
    other = pack_root / "nodes" / "flow.other" / "context.md"
    other.parent.mkdir(parents=True)
    other.write_text("# Other\n", encoding="utf-8")
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    reply = await _call(server, _bound_read(workspace, pipeline_id, contract="flow.other"))

    assert reply["type"] == "skill.read_ok"
    assert reply["content"] == "# Other\n"


async def test_explicit_profile_selects_that_bindings_entry(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path,
        profile_entries={
            "default": {_CONTRACT: f"{_PACK}:flow/step"},
            "mock": {_CONTRACT: f"{_PACK}:flow/mocked"},
        },
    )
    mocked = workspace / ".artalized" / "packs" / _PACK / "nodes" / "flow" / "mocked" / "context.md"
    mocked.parent.mkdir(parents=True)
    mocked.write_text("# Mocked\n", encoding="utf-8")
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    default = await _call(server, _bound_read(workspace, pipeline_id))
    mock = await _call(server, _bound_read(workspace, pipeline_id, binding_profile="mock"))

    assert default["content"] == "# Step\n"
    assert mock["content"] == "# Mocked\n"


async def test_pipeline_declared_profile_applies_when_none_is_sent(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path,
        declared_profile="mock",
        profile_entries={
            "default": {_CONTRACT: f"{_PACK}:flow/step"},
            "mock": {_CONTRACT: f"{_PACK}:flow/mocked"},
        },
    )
    mocked = workspace / ".artalized" / "packs" / _PACK / "nodes" / "flow" / "mocked" / "context.md"
    mocked.parent.mkdir(parents=True)
    mocked.write_text("# Mocked\n", encoding="utf-8")
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    reply = await _call(server, _bound_read(workspace, pipeline_id))

    assert reply["content"] == "# Mocked\n"


async def test_missing_skill_is_not_found_naming_contract_and_profile(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path, profile_entries={"default": {_CONTRACT: f"{_PACK}:flow/absent"}}
    )
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    reply = await _call(server, _bound_read(workspace, pipeline_id))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert _CONTRACT in reply["message"]
    assert "'default'" in reply["message"]


async def test_unknown_profile_is_not_found_and_never_falls_back(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    bare = workspace / ".artalized" / "nodes" / _CONTRACT / "context.md"
    bare.parent.mkdir(parents=True)
    bare.write_text("# Bare\n", encoding="utf-8")
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    reply = await _call(server, _bound_read(workspace, pipeline_id, binding_profile="staging"))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert "'staging'" in reply["message"]
    assert _CONTRACT in reply["message"]


async def test_unknown_pipeline_is_not_found_naming_the_pipeline(server, tmp_path):
    workspace, _ = _workspace_skill(tmp_path, node="analyse")

    reply = await _call(server, _bound_read(workspace, "no-such-pipeline", contract="analyse"))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert "no-such-pipeline" in reply["message"]


async def test_workspace_owned_contract_still_resolves_without_pipeline_context(server, tmp_path):
    workspace, _ = _workspace_skill(tmp_path, node="analyse")

    reply = await _call(server, _read(workspace, "analyse"))

    assert reply["type"] == "skill.read_ok"
    assert reply["path"] == ".artalized/nodes/analyse/context.md"


async def test_slash_reference_is_refused_without_pipeline_context(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)

    reply = await _call(server, _read(workspace, f"{_PACK}:flow/step"))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "invalid_reference")


@pytest.mark.parametrize(
    "target",
    [
        f"{_PACK}:flow/../../../../outside",
        f"{_PACK}:flow\\step",
        f"{_PACK}:/etc/passwd",
        f"{_PACK}:flow//step",
    ],
)
async def test_bound_reference_with_traversal_is_refused(server, tmp_path, target):
    workspace, _ = _authored_workspace(tmp_path, profile_entries={"default": {_CONTRACT: target}})
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    read = await _call(server, _bound_read(workspace, pipeline_id))
    write = await _call(server, _bound_write(workspace, pipeline_id, "pwn"))

    assert (read["type"], read["code"]) == ("skill.read_error", "invalid_reference")
    assert (write["type"], write["code"]) == ("skill.write_error", "invalid_reference")


async def test_bound_contract_with_traversal_is_refused(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    for contract in ("../flow.step", "flow\\step"):
        reply = await _call(server, _bound_read(workspace, pipeline_id, contract=contract))
        assert (reply["type"], reply["code"]) == ("skill.read_error", "invalid_reference")


async def test_bound_symlink_escaping_the_packs_nodes_directory_is_refused(server, tmp_path):
    workspace, skill = _authored_workspace(tmp_path)
    inside_workspace = workspace / "elsewhere.md"
    inside_workspace.write_text("secret", encoding="utf-8")
    skill.unlink()
    skill.symlink_to(inside_workspace)
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    read = await _call(server, _bound_read(workspace, pipeline_id))
    write = await _call(server, _bound_write(workspace, pipeline_id, "pwn"))

    assert (read["type"], read["code"]) == ("skill.read_error", "outside_workspace")
    assert "secret" not in json.dumps(read)
    assert write["code"] == "outside_workspace"
    assert inside_workspace.read_text(encoding="utf-8") == "secret"


async def test_mock_profile_mapping_to_a_scripted_workflow_opens_the_default_skill(
    server, tmp_path
):
    """A contract the active profile hands to the mock pseudo-pack has no skill of its own."""
    workspace, _ = _authored_workspace(
        tmp_path,
        declared_profile="mock",
        profile_entries={
            "default": {_CONTRACT: f"{_PACK}:flow/step"},
            "mock": {_CONTRACT: f"mock:{_CONTRACT}"},
        },
    )
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    declared = await _call(server, _bound_read(workspace, pipeline_id))
    explicit = await _call(server, _bound_read(workspace, pipeline_id, binding_profile="mock"))

    assert declared["type"] == explicit["type"] == "skill.read_ok"
    assert declared["content"] == explicit["content"] == "# Step\n"


# ---------------------------------------------------------------------------
# REQ-BUG-031: skill.read / skill.write resolve a contract through the node run
# named by run_id and node_run_id, at any call depth.
# ---------------------------------------------------------------------------

_TOP_CONFIG = ".artalized/pipelines/top.yaml"
_CALLEE = f"{_PACK}:flow"
_GENERATED_PACK = "reference-generated"


def _pipeline_level(callees: list[str], level: int) -> dict:
    """The recorded DAG of call level *level*: a pipeline node per call, then the agent node."""
    if level == len(callees):
        nodes = [{"id": "step", "type": "agent", "config": {"contract": _CONTRACT}}]
        return {"nodes": nodes, "edges": [], "sub_dags": {}}
    call_id = f"call{level}"
    nodes = [{"id": call_id, "type": "pipeline", "config": {"pipeline": callees[level]}}]
    return {
        "nodes": nodes,
        "edges": [],
        "sub_dags": {call_id: _pipeline_level(callees, level + 1)},
    }


def _insert_node_run(server, run_id: str, node_id: str, scope: str) -> str:
    import sqlite3
    import uuid

    node_run_id = str(uuid.uuid4())
    conn = sqlite3.connect(server._run_monitor._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
        "variable_scope) VALUES (?, ?, ?, ?, 'completed', '2026-01-01T00:00:00Z', ?)",
        (node_run_id, run_id, node_id, node_id, scope),
    )
    conn.commit()
    conn.close()
    return node_run_id


def _seed_run(
    server,
    workspace,
    callees: list[str],
    *,
    binding_profile=None,
    generated_key=None,
    top_config=_TOP_CONFIG,
) -> tuple[str, str]:
    """Record a run whose pipeline calls *callees* in a chain, ending in an agent node.

    Returns ``(run_id, node_run_id)`` of the agent node's run in the deepest scope.
    """
    import sqlite3

    if top_config == _TOP_CONFIG:
        top = workspace / ".artalized" / "pipelines" / "top.yaml"
        top.parent.mkdir(parents=True, exist_ok=True)
        top.write_text("pipeline:\n  id: top\n  nodes: {}\n", encoding="utf-8")
    pipeline_id = _register(server, workspace, top_config)
    level = _pipeline_level(callees, 0)
    snapshot_id = server._run_monitor.save_dag_snapshot(
        pipeline_id, level["nodes"], level["edges"], level["sub_dags"]
    )
    branch = server._run_monitor.get_or_create_branch(pipeline_id, "main")
    run = server._run_monitor.create_run(
        pipeline_id, branch["id"], "api", snapshot_id, binding_profile=binding_profile
    )
    scope = run["id"]
    for index in range(len(callees)):
        _insert_node_run(server, run["id"], f"call{index}", scope)
        scope = f"{scope}/call{index}"
    node_run_id = _insert_node_run(server, run["id"], "step", scope)
    if generated_key is not None:
        conn = sqlite3.connect(server._run_monitor._db_path)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS run_generated_packs (run_id TEXT NOT NULL, "
            "pack TEXT NOT NULL, extension TEXT NOT NULL, generation_key TEXT NOT NULL, "
            "runtime_digests TEXT NOT NULL, recorded_at TEXT NOT NULL, PRIMARY KEY (run_id, pack))"
        )
        conn.execute(
            "INSERT INTO run_generated_packs VALUES (?, ?, 'reference', ?, '{}', "
            "'2026-01-01T00:00:00Z')",
            (run["id"], _GENERATED_PACK, generated_key),
        )
        conn.commit()
        conn.close()
    return run["id"], node_run_id


def _node_read(workspace, run_id, node_run_id, contract=_CONTRACT, **extra):
    return {**_read(workspace, contract), "run_id": run_id, "node_run_id": node_run_id, **extra}


def _node_write(workspace, run_id, node_run_id, content, contract=_CONTRACT, **extra):
    return {
        **_write(workspace, contract, content, None),
        "run_id": run_id,
        "node_run_id": node_run_id,
        **extra,
    }


def _staged_skill(workspace, body="# Staged\n"):
    staged = workspace / ".artalized" / "packs" / _PACK / "nodes" / "flow" / "staged" / "context.md"
    staged.parent.mkdir(parents=True)
    staged.write_text(body, encoding="utf-8")
    return staged


_STAGED_ENTRIES = {
    "default": {_CONTRACT: f"{_PACK}:flow/step"},
    "staging": {_CONTRACT: f"{_PACK}:flow/staged"},
}


@pytest.mark.parametrize("callees", [[_CALLEE], [f"{_PACK}:mid", _CALLEE]])
async def test_node_run_read_resolves_through_the_called_pipeline(server, tmp_path, callees):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, callees)

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["type"] == "skill.read_ok"
    assert reply["content"] == "# Step\n"
    assert reply["path"] == f".artalized/packs/{_PACK}/nodes/flow/step/context.md"
    assert reply["read_only"] is False


async def test_node_run_of_the_top_level_pipeline_resolves_without_a_called_pipeline(
    server, tmp_path
):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [], top_config=_AUTHORED_CONFIG)

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["type"] == "skill.read_ok"
    assert reply["path"] == f".artalized/packs/{_PACK}/nodes/flow/step/context.md"


async def test_node_run_write_saves_a_workspace_owned_skill(server, tmp_path):
    workspace, skill = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    written = await _call(server, _node_write(workspace, run_id, node_run_id, "# Edited\n"))

    assert written["type"] == "skill.write_ok"
    assert skill.read_text(encoding="utf-8") == "# Edited\n"


async def test_node_run_of_another_run_is_not_found(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, _ = _seed_run(server, workspace, [_CALLEE])
    _, other_node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(workspace, run_id, other_node_run_id))
    write = await _call(server, _node_write(workspace, run_id, other_node_run_id, "pwn"))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert other_node_run_id in reply["message"]
    assert (write["type"], write["code"]) == ("skill.write_error", "not_found")


async def test_unknown_node_run_is_not_found(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, _ = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(workspace, run_id, "no-such-node-run"))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert "no-such-node-run" in reply["message"]


async def test_node_run_of_a_run_in_another_workspace_resolves_nothing(server, tmp_path):
    workspace, skill = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])
    foreign = tmp_path / "foreign"
    foreign.mkdir()

    read = await _call(server, _node_read(foreign, run_id, node_run_id))
    write = await _call(server, _node_write(foreign, run_id, node_run_id, "pwn"))

    assert (read["type"], read["code"]) == ("skill.read_error", "not_found")
    assert run_id in read["message"] and node_run_id in read["message"]
    assert "# Step" not in json.dumps(read)
    assert (write["type"], write["code"]) == ("skill.write_error", "not_found")
    assert run_id in write["message"] and node_run_id in write["message"]
    assert skill.read_text(encoding="utf-8") == "# Step\n"


async def test_node_run_workspace_comparison_ignores_a_trailing_slash(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(f"{workspace}/", run_id, node_run_id))

    assert reply["type"] == "skill.read_ok"


async def test_requests_without_a_node_run_keep_their_behaviour(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path)
    pipeline_id = _register(server, workspace, _AUTHORED_CONFIG)

    bare = await _call(server, _read(workspace, _CONTRACT))
    bound = await _call(server, _bound_read(workspace, pipeline_id))

    assert (bare["type"], bare["code"], bare["message"]) == (
        "skill.read_error",
        "not_found",
        f"Skill not found: {_CONTRACT}",
    )
    assert bound["type"] == "skill.read_ok"


async def test_node_run_missing_skill_names_contract_pipeline_and_profile(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path, profile_entries={"default": {_CONTRACT: f"{_PACK}:flow/absent"}}
    )
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert reply["message"] != f"Skill not found: {_CONTRACT}"
    assert _CONTRACT in reply["message"]
    assert _CALLEE in reply["message"]
    assert "'default'" in reply["message"]


async def test_node_run_unknown_recorded_profile_names_contract_pipeline_and_profile(
    server, tmp_path
):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE], binding_profile="staging")

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert _CONTRACT in reply["message"]
    assert _CALLEE in reply["message"]
    assert "'staging'" in reply["message"]


async def test_node_run_write_not_found_names_contract_pipeline_and_profile(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path, profile_entries={"default": {_CONTRACT: f"{_PACK}:flow/absent"}}
    )
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_write(workspace, run_id, node_run_id, "x"))

    assert (reply["type"], reply["code"]) == ("skill.write_error", "not_found")
    assert reply["message"] != f"Skill not found: {_CONTRACT}"
    assert _CONTRACT in reply["message"]
    assert _CALLEE in reply["message"]
    assert "'default'" in reply["message"]


async def test_node_run_write_when_the_file_disappears_names_the_resolution(
    server, tmp_path, monkeypatch
):
    from artalized_server import api

    workspace, skill = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])
    resolve = api._resolve_skill_file

    async def resolve_then_delete(*args, **kwargs):
        resolved = await resolve(*args, **kwargs)
        resolved.path.unlink()
        return resolved

    monkeypatch.setattr(api, "_resolve_skill_file", resolve_then_delete)

    reply = await _call(server, _node_write(workspace, run_id, node_run_id, "x"))

    assert (reply["type"], reply["code"]) == ("skill.write_error", "not_found")
    assert reply["message"] != f"Skill not found: {_CONTRACT}"
    assert _CONTRACT in reply["message"]
    assert _CALLEE in reply["message"]
    assert "'default'" in reply["message"]
    assert not skill.exists()


@pytest.mark.parametrize(
    "extra",
    [
        {"run_id": "r1"},
        {"node_run_id": "n1"},
        {"run_id": "r1", "node_run_id": "n1", "pipeline_id": "p1"},
        {"run_id": "r1", "pipeline_id": "p1"},
        {"node_run_id": "n1", "pipeline_id": "p1"},
        {"run_id": "", "node_run_id": "n1"},
        {"run_id": "r1", "node_run_id": 7},
    ],
)
async def test_node_run_field_combinations_are_invalid_references(server, tmp_path, extra):
    workspace, _ = _authored_workspace(tmp_path)

    read = await _call(server, {**_read(workspace, _CONTRACT), **extra})
    write = await _call(server, {**_write(workspace, _CONTRACT, "x", None), **extra})

    assert (read["type"], read["code"]) == ("skill.read_error", "invalid_reference")
    assert (write["type"], write["code"]) == ("skill.write_error", "invalid_reference")


async def test_node_run_recorded_profile_selects_that_bindings_entry(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path, profile_entries=_STAGED_ENTRIES)
    _staged_skill(workspace)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE], binding_profile="staging")

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["content"] == "# Staged\n"


async def test_node_run_without_recorded_profile_uses_the_called_pipelines_declared_one(
    server, tmp_path
):
    workspace, _ = _authored_workspace(
        tmp_path, profile_entries=_STAGED_ENTRIES, declared_profile="staging"
    )
    _staged_skill(workspace)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["content"] == "# Staged\n"


async def test_node_run_without_recorded_or_declared_profile_uses_default(server, tmp_path):
    workspace, _ = _authored_workspace(tmp_path, profile_entries=_STAGED_ENTRIES)
    _staged_skill(workspace)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["content"] == "# Step\n"


async def test_node_run_recorded_profile_beats_the_declared_one(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path, profile_entries=_STAGED_ENTRIES, declared_profile="staging"
    )
    _staged_skill(workspace)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE], binding_profile="default")

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["content"] == "# Step\n"


async def test_node_run_mock_profile_shows_the_default_skill(server, tmp_path):
    workspace, _ = _authored_workspace(
        tmp_path,
        profile_entries={
            "default": {_CONTRACT: f"{_PACK}:flow/step"},
            "mock": {_CONTRACT: f"mock:{_CONTRACT}"},
        },
    )
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE], binding_profile="mock")

    reply = await _call(server, _node_read(workspace, run_id, node_run_id))

    assert reply["type"] == "skill.read_ok"
    assert reply["content"] == "# Step\n"


def _generated_workspace(tmp_path, monkeypatch):
    """A workspace whose generating extension publishes ``reference-generated``."""
    from pathlib import Path

    from artalized_pipeline.generated_packs import compute_generation_key, generated_pack_directory
    from artalized_pipeline.pack_generator import generating_extensions

    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(Path(__file__).resolve().parents[2] / "packs"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "reference-generator").mkdir(parents=True)
    (workspace / ".artalized" / "reference-generator" / "input.json").write_text("{}")
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": ["reference"]})
    )
    owner = generating_extensions(workspace)[_GENERATED_PACK]
    key = compute_generation_key(workspace, owner)
    key_directory = generated_pack_directory(workspace, _GENERATED_PACK, key)
    skill = _bound_pack(key_directory, pack=_GENERATED_PACK)
    return workspace, key, skill


async def test_node_run_generated_pack_skill_is_read_only_and_write_is_refused(
    server, tmp_path, monkeypatch
):
    workspace, key, skill = _generated_workspace(tmp_path, monkeypatch)
    run_id, node_run_id = _seed_run(
        server, workspace, [f"{_GENERATED_PACK}:flow"], generated_key=key
    )

    read = await _call(server, _node_read(workspace, run_id, node_run_id))
    write = await _call(server, _node_write(workspace, run_id, node_run_id, "pwn"))

    assert read["type"] == "skill.read_ok"
    assert read["content"] == "# Step\n"
    assert read["read_only"] is True
    assert "generated by extension 'reference'" in read["read_only_reason"]
    assert (write["type"], write["code"]) == ("skill.write_error", "read_only")
    assert write["message"] == read["read_only_reason"]
    assert skill.read_text(encoding="utf-8") == "# Step\n"


async def test_pipeline_id_request_keeps_a_generated_pack_skill_writable(
    server, tmp_path, monkeypatch
):
    """A request naming a pipeline, not a node run, keeps today's behaviour for a generated pack."""
    workspace, _key, skill = _generated_workspace(tmp_path, monkeypatch)
    pipeline_id = _register(
        server, workspace, str(skill.parents[3].relative_to(workspace) / "pipelines" / "flow.yaml")
    )

    read = await _call(server, _bound_read(workspace, pipeline_id))
    write = await _call(server, _bound_write(workspace, pipeline_id, "# Edited\n"))

    assert read["type"] == "skill.read_ok"
    assert read["read_only"] is False
    assert write["type"] == "skill.write_ok"
    assert skill.read_text(encoding="utf-8") == "# Edited\n"


async def test_node_run_workspace_owned_skill_stays_writable(server, tmp_path):
    workspace, skill = _authored_workspace(tmp_path)
    run_id, node_run_id = _seed_run(server, workspace, [_CALLEE])

    read = await _call(server, _node_read(workspace, run_id, node_run_id))
    written = await _call(server, _node_write(workspace, run_id, node_run_id, "# New\n"))

    assert read["read_only"] is False
    assert "read_only_reason" not in read
    assert written["type"] == "skill.write_ok"
    assert skill.read_text(encoding="utf-8") == "# New\n"


@pytest.mark.parametrize("segment", ["ghost", "step__agent_watchdog_recovery_1"])
async def test_node_run_in_an_unmatched_or_repair_scope_is_not_found(server, tmp_path, segment):
    workspace, _ = _authored_workspace(tmp_path)
    run_id, _ = _seed_run(server, workspace, [_CALLEE])
    stray = _insert_node_run(server, run_id, "step", f"{run_id}/{segment}")

    reply = await _call(server, _node_read(workspace, run_id, stray))

    assert (reply["type"], reply["code"]) == ("skill.read_error", "not_found")
    assert _CONTRACT in reply["message"]
    assert stray in reply["message"]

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

"""A Claude agent node must not write the Claude CLI's own files into the workspace (REQ-BUG-020).

Observed at the level the bug was found: a real `artalized-engine` subprocess
started by `subprocess_pipeline_fn`, a git-initialised workspace, and a stub
`claude` on PATH that does what the real CLI does with `$HOME` (creates
`.claude.json`, `.claude/` and `.cache/`) if it is ever spawned. With no
authenticating credential in the environment the node must be refused before
the CLI spawns, and the workspace -- tracked, untracked, ignored and dot files
alike -- must be identical before and after the run.

The state DB lives outside the workspace so SQLite's `-wal` / `-shm` files never
enter the listing, and the stub's spawn marker does too.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.engine_config import (
    SANDBOX_MODE_DISABLED,
    SANDBOX_MODE_ENFORCED,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
)
from artalized_pipeline.run_launcher import grant_unqualified_capability
from artalized_pipeline.runner import _NODE_TMP_ROOT
from artalized_pipeline.sandbox import sandbox_available
from artalized_server.pipeline_fn import (
    PipelineSubprocessError,
    resolve_executable,
    subprocess_pipeline_fn,
)
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.state import PipelineRecord
from artalized_server.store import SQLiteStateStore

_PIPELINE_CONFIG = ".artalized/pipelines/session-probe.yaml"
_PIPELINE_ID = "session-probe"
_RUN_SUBDIRECTORIES = ("home", "claude-home", "claude-oauth-session")

try:
    resolve_executable("artalized-engine")
    _SKIP_REASON = None
except Exception as exc:  # noqa: BLE001 -- any resolution failure means skip
    _SKIP_REASON = f"artalized-engine cannot be resolved: {exc}"

pytestmark = [
    pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or ""),
    pytest.mark.no_claude_session,
]

_AGENT_ONLY_NODES = """
    probe:
      uuid: 6e1e0000-0000-0000-0000-000000000002
      type: agent
      contract: session-probe
      input:
        text: "${nodes.begin.output}"
"""


def _script_then_agent_nodes(script: str) -> str:
    indented = "\n".join(f"        {line}" for line in script.splitlines())
    return f"""
    work:
      uuid: 6e1e0000-0000-0000-0000-000000000003
      type: script
      script: |
{indented}
      outputs:
        result: stdout
      input:
        upstream_output: "${{nodes.begin.output}}"
    probe:
      uuid: 6e1e0000-0000-0000-0000-000000000002
      type: agent
      contract: session-probe
      input:
        text: "${{nodes.work.result}}"
"""


def _script_only_nodes(script: str) -> str:
    indented = "\n".join(f"        {line}" for line in script.splitlines())
    return f"""
    work:
      uuid: 6e1e0000-0000-0000-0000-000000000003
      type: script
      script: |
{indented}
      input:
        upstream_output: "${{nodes.begin.output}}"
"""


def _write_workspace(root: Path, nodes_yaml: str) -> None:
    for sub in ("pipelines", "bindings", "contracts"):
        (root / ".artalized" / sub).mkdir(parents=True)
    subprocess.run(["git", "init"], cwd=root, capture_output=True, check=True)
    (root / _PIPELINE_CONFIG).write_text(
        f"""
pipeline:
  id: {_PIPELINE_ID}
  user_invocable: true
  nodes:
    begin:
      uuid: 6e1e0000-0000-0000-0000-000000000001
      type: start
      run_lane: main
{nodes_yaml}""",
        encoding="utf-8",
    )
    (root / ".artalized" / "bindings" / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        f"binding:\n  pipeline: {_PIPELINE_ID}\n  profile: default\n"
        "  ai_tool: claude\n  resolve:\n    session-probe: acme:session-probe\n",
        encoding="utf-8",
    )
    (root / ".artalized" / "contracts" / "session-probe.json").write_text(
        json.dumps(
            {
                "name": "session-probe",
                "input": "text",
                "output": {"processed_output": {"type": "string"}},
                "description": "Probe",
                "tools": ["write_output"],
            }
        ),
        encoding="utf-8",
    )
    node_dir = root / ".artalized" / "packs" / "acme" / "nodes" / "session-probe"
    node_dir.mkdir(parents=True)
    (node_dir / "context.md").write_text("Probe node.\n", encoding="utf-8")
    (node_dir / "node.yaml").write_text("type: agent\n", encoding="utf-8")


@pytest.fixture
def spawn_marker(tmp_path: Path, monkeypatch) -> Path:
    """Put a fake `claude` on PATH that writes where the real CLI does, if ever spawned."""
    marker_file = tmp_path / "spawned.marker"
    bin_dir = tmp_path / "stub-bin"
    bin_dir.mkdir()
    stub = bin_dir / "claude"
    stub.write_text(
        "#!/bin/sh\n"
        'mkdir -p "$HOME/.claude/sessions" "$HOME/.cache/x"\n'
        'echo {} > "$HOME/.claude.json"\n'
        f'echo "$HOME" > "{marker_file}"\n'
        "echo ok\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    monkeypatch.delenv(SANDBOX_OAUTH_SESSION_ENV_VAR, raising=False)
    return marker_file


def _workspace_listing(workspace: Path) -> list[str]:
    """List every file in the workspace, ignored and dot files included."""
    completed = subprocess.run(
        ["git", "-C", str(workspace), "ls-files", "--cached", "--others"],
        capture_output=True,
        text=True,
        check=True,
    )
    return sorted(completed.stdout.splitlines())


def _dispatch(
    workspace: Path, db_path: Path, sandbox_mode: str
) -> tuple[str, list[str], list[str]]:
    """Register and run the pipeline for real; return the run id and both listings."""
    monitor = RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        record = PipelineRecord.new(
            workspace_path=str(workspace),
            pipeline_config=_PIPELINE_CONFIG,
            pack="acme/tools",
        )
        store.save_pipeline(record)
    finally:
        store.close()
    run_id = monitor.activate_for_trigger(
        pipeline_id=record.id,
        workspace_path=str(workspace),
        pipeline_config=_PIPELINE_CONFIG,
        trigger_source="manual",
    )
    before = _workspace_listing(workspace)
    with pytest.raises(PipelineSubprocessError):
        subprocess_pipeline_fn(
            record.id,
            str(workspace),
            _PIPELINE_CONFIG,
            run_id=run_id,
            db_path=db_path,
            sandbox_mode=sandbox_mode,
        )
    return run_id, before, _workspace_listing(workspace)


def _failed_node_runs(db_path: Path, run_id: str) -> list[tuple[str, str, str]]:
    with sqlite3.connect(db_path) as connection:
        rows = connection.execute(
            "SELECT node_id, COALESCE(failure_reason, ''), COALESCE(failure_diagnostic, '') "
            "FROM node_runs WHERE run_id = ? AND status = 'failed'",
            (run_id,),
        ).fetchall()
    return [(str(node), str(reason), str(diagnostic)) for node, reason, diagnostic in rows]


def _refusal(db_path: Path, run_id: str) -> tuple[str, str, int]:
    """The run's failure kind and reason, and how many steps it started."""
    with sqlite3.connect(db_path) as connection:
        return connection.execute(
            "SELECT failure_kind, failure_reason, "
            "(SELECT COUNT(*) FROM node_runs WHERE run_id = runs.id) FROM runs WHERE id = ?",
            (run_id,),
        ).fetchone()


def _sandbox_modes() -> list:
    return [
        pytest.param(SANDBOX_MODE_DISABLED, id="sandbox-disabled"),
        pytest.param(
            SANDBOX_MODE_ENFORCED,
            id="sandbox-enforced",
            marks=pytest.mark.skipif(
                not sandbox_available(), reason="bubblewrap sandbox is not available"
            ),
        ),
    ]


@pytest.mark.parametrize("sandbox_mode", _sandbox_modes())
def test_sessionless_claude_agent_leaves_the_workspace_unchanged(
    tmp_path: Path, spawn_marker: Path, sandbox_mode: str
) -> None:
    workspace = (tmp_path / "workspace").resolve()
    workspace.mkdir()
    _write_workspace(workspace, _AGENT_ONLY_NODES)

    run_id, before, after = _dispatch(workspace, tmp_path / "state.db", sandbox_mode)

    assert after == before
    assert not spawn_marker.exists(), "the Claude CLI was spawned without a session"
    kind, reason, started_steps = _refusal(tmp_path / "state.db", run_id)
    assert (kind, started_steps) == ("configuration_error", 0)
    assert "assistant login missing: AI step 'probe'" in reason
    assert "artalized pack grant --capability oauth_session --pack acme/tools" in reason


@pytest.mark.parametrize(
    "script_failing",
    [
        pytest.param(True, id="script-node-fails"),
        pytest.param(False, id="claude-node-fails-the-session-check"),
    ],
)
def test_run_homes_are_removed_after_a_failed_run(
    tmp_path: Path, spawn_marker: Path, script_failing: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The run starts with a login, and its script step takes it away before the agent step.
    host_login = tmp_path / "host-claude" / ".credentials.json"
    host_login.parent.mkdir()
    host_login.write_text('{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}')
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(host_login.parent))
    grant_unqualified_capability(tmp_path / "state.db", "oauth_session")
    home_marker = tmp_path / "script-home.marker"
    script = f'mkdir -p "$HOME/.cache/x"\necho "$HOME" > "{home_marker}"\n' + (
        "exit 1" if script_failing else f'rm "{host_login}"\necho done'
    )
    workspace = (tmp_path / "workspace").resolve()
    workspace.mkdir()
    _write_workspace(
        workspace,
        _script_only_nodes(script) if script_failing else _script_then_agent_nodes(script),
    )

    run_id, before, after = _dispatch(workspace, tmp_path / "state.db", SANDBOX_MODE_DISABLED)

    run_root = _NODE_TMP_ROOT / run_id
    recorded_home = Path(home_marker.read_text(encoding="utf-8").strip())
    assert recorded_home.is_relative_to(run_root)
    for subdirectory in _RUN_SUBDIRECTORIES:
        assert not (run_root / subdirectory).exists(), f"{subdirectory} survived the run"
    assert after == before
    assert not spawn_marker.exists()
    assert _failed_node_runs(tmp_path / "state.db", run_id), "the run recorded no failed node"

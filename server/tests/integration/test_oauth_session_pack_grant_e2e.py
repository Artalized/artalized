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

"""Pack-qualified oauth_session grant through the real dispatch (REQ-SECURITY-008).

Crosses the seam the bug crossed: a server registration row whose id differs
from the pipeline YAML's own `id`, a server-style pre-created `runs` row, and a
real `artalized-engine` subprocess started by `subprocess_pipeline_fn` with
`--run-id`. A stub `claude` executable on PATH records the `CLAUDE_CONFIG_DIR`
it was launched with, so the grant decision is observed from the node itself:
a granted node runs in the run's `claude-oauth-session` directory, any other in
the credential-free `claude-home` one.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.engine_config import (
    SANDBOX_MODE_DISABLED,
    SANDBOX_MODE_ENFORCED,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
)
from artalized_pipeline.runner import cleanup_run_home_dirs
from artalized_pipeline.sandbox import sandbox_available
from artalized_server.capabilities import NO_PACK, PackSandboxCapability
from artalized_server.pipeline_fn import (
    PipelineSubprocessError,
    resolve_executable,
    subprocess_pipeline_fn,
)
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.state import PipelineRecord
from artalized_server.store import SQLiteStateStore

_YAML_PIPELINE_ID = "yaml-literal-id"
_GRANTED_PACK = "acme/tools"
_OTHER_PACK = "acme/other"
_PIPELINE_CONFIG = ".artalized/pipelines/oauth-probe.yaml"
_UNSET = "<unset>"

try:
    resolve_executable("artalized-engine")
    _SKIP_REASON = None
except Exception as exc:  # noqa: BLE001 -- any resolution failure means skip
    _SKIP_REASON = f"artalized-engine cannot be resolved: {exc}"

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = (tmp_path / "workspace").resolve()
    for sub in ("pipelines", "bindings", "contracts"):
        (root / ".artalized" / sub).mkdir(parents=True)
    subprocess.run(["git", "init"], cwd=root, capture_output=True, check=True)
    (root / _PIPELINE_CONFIG).write_text(
        f"""
pipeline:
  id: {_YAML_PIPELINE_ID}
  user_invocable: true
  nodes:
    begin:
      uuid: 5d1e0000-0000-0000-0000-000000000001
      type: start
      run_lane: main
    probe:
      uuid: 5d1e0000-0000-0000-0000-000000000002
      type: agent
      contract: oauth-probe
      input:
        text: "${{nodes.begin.output}}"
""",
        encoding="utf-8",
    )
    (root / ".artalized" / "bindings" / f"{_YAML_PIPELINE_ID}.default.binding.yaml").write_text(
        f"binding:\n  pipeline: {_YAML_PIPELINE_ID}\n  profile: default\n"
        "  ai_tool: claude\n  resolve:\n    oauth-probe: acme:oauth-probe\n",
        encoding="utf-8",
    )
    (root / ".artalized" / "contracts" / "oauth-probe.json").write_text(
        json.dumps(
            {
                "name": "oauth-probe",
                "input": "text",
                "output": {"processed_output": {"type": "string"}},
                "description": "Probe",
                "tools": ["write_output"],
            }
        ),
        encoding="utf-8",
    )
    node_dir = root / ".artalized" / "packs" / "acme" / "nodes" / "oauth-probe"
    node_dir.mkdir(parents=True)
    (node_dir / "context.md").write_text("Probe node.\n", encoding="utf-8")
    (node_dir / "node.yaml").write_text("type: agent\n", encoding="utf-8")
    return root


@pytest.fixture
def marker(workspace: Path, tmp_path: Path, monkeypatch) -> Path:
    """Stub `claude` on PATH that records the CLAUDE_CONFIG_DIR it receives."""
    marker_file = workspace / "claude-config-dir.marker"
    bin_dir = tmp_path / "stub-bin"
    bin_dir.mkdir()
    stub = bin_dir / "claude"
    stub.write_text(
        f'#!/bin/sh\necho "${{CLAUDE_CONFIG_DIR:-{_UNSET}}}" > "{marker_file}"\necho ok\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    return marker_file


@pytest.fixture
def host_session(tmp_path: Path, monkeypatch) -> Path:
    config_dir = tmp_path / "host-claude-config"
    config_dir.mkdir()
    (config_dir / ".credentials.json").write_text(
        json.dumps(
            {
                "claudeAiOauth": {
                    "accessToken": "fake-token",
                    "refreshToken": "fake-refresh",
                    "expiresAt": 4102444800000,
                }
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    return config_dir


def _dispatch(workspace: Path, *, grant_pack: str) -> str:
    """Register the pipeline, pre-create its run, dispatch for real, return the marker."""
    db_path = workspace / ".artalized" / "state.db"
    monitor = RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        record = PipelineRecord.new(
            workspace_path=str(workspace),
            pipeline_config=_PIPELINE_CONFIG,
            pack=_GRANTED_PACK,
        )
        assert record.id != _YAML_PIPELINE_ID
        store.save_pipeline(record)
        store.grant_pack_capability(grant_pack, PackSandboxCapability.OAUTH_SESSION)
    finally:
        store.close()
    precreated = monitor.activate_for_trigger(
        pipeline_id=record.id,
        workspace_path=str(workspace),
        pipeline_config=_PIPELINE_CONFIG,
        trigger_source="manual",
    )
    mode = SANDBOX_MODE_ENFORCED if sandbox_available() else SANDBOX_MODE_DISABLED
    try:
        subprocess_pipeline_fn(
            record.id,
            str(workspace),
            _PIPELINE_CONFIG,
            run_id=precreated,
            db_path=db_path,
            sandbox_mode=mode,
        )
    except PipelineSubprocessError:
        pass  # the stub's output does not satisfy the node; the grant is decided before it runs
    cleanup_run_home_dirs(precreated)
    marker_file = workspace / "claude-config-dir.marker"
    return (
        marker_file.read_text(encoding="utf-8").strip() if marker_file.exists() else "<no-marker>"
    )


class TestOAuthSessionPackGrantThroughRealDispatch:
    def test_grant_to_the_registered_pack_reaches_the_node(self, workspace, marker, host_session):
        observed = _dispatch(workspace, grant_pack=_GRANTED_PACK)

        assert Path(observed).name == "claude-oauth-session"
        assert observed != str(host_session)

    def test_grant_to_a_different_pack_is_denied(self, workspace, marker, host_session):
        observed = _dispatch(workspace, grant_pack=_OTHER_PACK)

        assert Path(observed).name == "claude-home"

    def test_unqualified_grant_reaches_the_node(self, workspace, marker, host_session):
        observed = _dispatch(workspace, grant_pack=NO_PACK)

        assert Path(observed).name == "claude-oauth-session"

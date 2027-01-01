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

"""A run whose AI steps have no Claude login is refused before its first step."""

import json
import sqlite3
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.assistant_backends import ClaudeCodeBackend
from artalized_pipeline.engine import (
    PipelineStartupError,
    issues_of,
    load_pipeline_config,
    run_pipeline,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_launcher import activate_run_row, grant_unqualified_capability

pytestmark = pytest.mark.no_claude_session

_MARK = {"type": "script", "command": "touch started; echo done", "outputs": {"result": "stdout"}}
_ASK = {"type": "agent", "prompt": "Say hello.", "input": {"text": "${nodes.mark.result}"}}


class _Reached(Exception):
    """The AI step was dispatched."""


@pytest.fixture(autouse=True)
def host_login(tmp_path_factory, monkeypatch) -> Path:
    config_dir = tmp_path_factory.mktemp("host-claude")
    (config_dir / ".credentials.json").write_text(
        '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}', encoding="utf-8"
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    return config_dir


@pytest.fixture(autouse=True)
def ai_step_is_not_run(monkeypatch) -> None:
    def reached(*_args, **_kwargs):
        raise _Reached

    monkeypatch.setattr(ClaudeCodeBackend, "run_agent_node", reached)


class _Run:
    """One run of ``pipeline.yaml`` in *root*, recorded as the server records it."""

    def __init__(self, root: Path, nodes: dict, *, ai_tool: str = "claude") -> None:
        self.root = root
        h.write_model_mapping(root)
        self.path = h.write_pipeline(root, h.minimal_pipeline(nodes))
        config = load_pipeline_config(self.path, workspace_root=root)
        h.write_binding(root, config.id, "default", {}, ai_tool=ai_tool)
        self.db_path = root / "state.db"
        self.store = h.make_store(root)
        h.register(self.store, config.id)
        self.identity_store = IdentityStore(self.db_path)
        self.pipeline_id = config.id
        self.run_id = activate_run_row(config, self.path, self.identity_store, "{}")["id"]

    def start(self) -> None:
        run_pipeline(
            self.pipeline_id,
            self.path,
            self.root,
            self.store,
            run_id=self.run_id,
            identity_store=self.identity_store,
            hitl_db_path=self.db_path,
        )

    @property
    def a_step_started(self) -> bool:
        return (self.root / "started").exists()


def _write_child(root: Path, nodes: dict) -> None:
    directory = root / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "child.yaml").write_text(yaml.dump({"pipeline": {"id": "child", "nodes": nodes}}))
    h.write_binding(root, "child", "default", {})


def test_a_run_without_a_login_is_refused_before_its_first_step(tmp_path):
    run = _Run(tmp_path, {"mark": _MARK, "ask": _ASK})

    with pytest.raises(PipelineStartupError) as refusal:
        run.start()

    message = str(refusal.value)
    assert "assistant login missing: AI step 'ask' has no Claude login" in message
    assert "`artalized pack grant --capability oauth_session`" in message
    assert "artalized pack grant" in issues_of(refusal.value)[0].remedy
    assert not run.a_step_started


def test_the_ai_step_of_a_called_pipeline_is_found(tmp_path):
    _write_child(tmp_path, {"ask": {"type": "agent", "prompt": "Say hello."}})
    run = _Run(tmp_path, {"mark": _MARK, "call": {"type": "pipeline", "pipeline": "child"}})

    with pytest.raises(PipelineStartupError, match="AI step 'call/ask'"):
        run.start()

    assert not run.a_step_started


def test_a_granted_login_lets_the_run_reach_its_ai_step(tmp_path):
    run = _Run(tmp_path, {"mark": _MARK, "ask": _ASK})
    grant_unqualified_capability(run.db_path, "oauth_session")

    with pytest.raises(_Reached):
        run.start()

    assert run.a_step_started


def test_a_grant_without_a_host_login_is_refused(tmp_path, host_login):
    (host_login / ".credentials.json").unlink()
    run = _Run(tmp_path, {"mark": _MARK, "ask": _ASK})
    grant_unqualified_capability(run.db_path, "oauth_session")

    with pytest.raises(PipelineStartupError, match="Sign in with `claude`") as refusal:
        run.start()

    assert "artalized pack grant" not in str(refusal.value)


def test_an_api_key_needs_no_grant(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "placeholder")
    run = _Run(tmp_path, {"mark": _MARK, "ask": _ASK})

    with pytest.raises(_Reached):
        run.start()


@pytest.mark.parametrize("gated", ["step", "called pipeline"])
def test_an_ai_step_that_a_gate_prunes_needs_no_login(tmp_path, gated):
    (tmp_path / ".artalized").mkdir()
    (tmp_path / ".artalized" / "config.json").write_text(json.dumps({"use_ai": False}))
    if gated == "step":
        pruned = {**_ASK, "when": "config.use_ai"}
    else:
        _write_child(tmp_path, {"ask": {"type": "agent", "prompt": "Say hello."}})
        pruned = {"type": "pipeline", "pipeline": "child", "when": "config.use_ai"}
    run = _Run(tmp_path, {"mark": _MARK, "ask": pruned})

    run.start()

    assert run.a_step_started


def test_a_pipeline_without_ai_steps_needs_no_login(tmp_path):
    run = _Run(tmp_path, {"mark": _MARK})

    run.start()

    assert run.a_step_started


def test_a_run_that_already_has_results_is_not_refused_as_a_whole(tmp_path):
    run = _Run(tmp_path, {"mark": _MARK, "ask": _ASK})
    grant_unqualified_capability(run.db_path, "oauth_session")
    with pytest.raises(_Reached):
        run.start()
    with sqlite3.connect(run.db_path) as connection:
        connection.execute("DELETE FROM pack_capability_grants")

    with pytest.raises(_Reached):
        run.start()

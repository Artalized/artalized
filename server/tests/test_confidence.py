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

"""Tests for target-pipeline confidence-threshold resolution (REQ-PLATFORM-030)."""

from pathlib import Path

import pytest

from artalized_server.confidence import resolve_target_confidence_threshold
from artalized_server.registry import PipelineRegistry
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


def _register_pipeline(tmp_path: Path, db_path: Path, yaml_text: str) -> str:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    (workspace / "pipeline.yaml").write_text(yaml_text, encoding="utf-8")

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        registry = PipelineRegistry(store)
        record = registry.register(str(workspace), "pipeline.yaml")
        return record.id
    finally:
        store.close()


def test_resolves_numeric_threshold(tmp_path, db_path):
    pipeline_id = _register_pipeline(
        tmp_path,
        db_path,
        'pipeline:\n  id: p1\n  confidence_threshold: "0.7"\n  nodes: {}\n',
    )
    assert resolve_target_confidence_threshold(db_path, pipeline_id) == 0.7


def test_resolves_numeric_threshold_written_as_yaml_float(tmp_path, db_path):
    pipeline_id = _register_pipeline(
        tmp_path,
        db_path,
        "pipeline:\n  id: p1\n  confidence_threshold: 0.5\n  nodes: {}\n",
    )
    assert resolve_target_confidence_threshold(db_path, pipeline_id) == 0.5


def test_returns_none_when_field_absent(tmp_path, db_path):
    pipeline_id = _register_pipeline(
        tmp_path,
        db_path,
        "pipeline:\n  id: p1\n  nodes: {}\n",
    )
    assert resolve_target_confidence_threshold(db_path, pipeline_id) is None


def test_returns_none_when_value_not_numeric(tmp_path, db_path):
    pipeline_id = _register_pipeline(
        tmp_path,
        db_path,
        'pipeline:\n  id: p1\n  confidence_threshold: "HIGH"\n  nodes: {}\n',
    )
    assert resolve_target_confidence_threshold(db_path, pipeline_id) is None


def test_returns_none_when_pipeline_id_unknown(tmp_path, db_path):
    # No pipeline registered at all -- the DB still needs to exist.
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    store.close()
    assert resolve_target_confidence_threshold(db_path, "does-not-exist") is None


def test_returns_none_when_yaml_file_missing(tmp_path, db_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        registry = PipelineRegistry(store)
        record = registry.register(str(workspace), "does-not-exist.yaml")
        pipeline_id = record.id
    finally:
        store.close()

    assert resolve_target_confidence_threshold(db_path, pipeline_id) is None


def test_refuses_config_path_escaping_workspace(tmp_path, db_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    outside = tmp_path / "outside.yaml"
    outside.write_text(
        'pipeline:\n  id: p1\n  confidence_threshold: "0.9"\n  nodes: {}\n',
        encoding="utf-8",
    )
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        registry = PipelineRegistry(store)
        record = registry.register(str(workspace), "../outside.yaml")
        pipeline_id = record.id
    finally:
        store.close()

    assert resolve_target_confidence_threshold(db_path, pipeline_id) is None

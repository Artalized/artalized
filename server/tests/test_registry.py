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

import pytest

from artalized_server.registry import PipelineNotFoundError, PipelineRegistry
from artalized_server.state import PipelineStatus
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def registry(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield PipelineRegistry(store)
    store.close()


def test_register_creates_pipeline(registry):
    record = registry.register("/workspace", ".artalized/pipelines/dev.yaml")

    assert record.id
    assert record.workspace_path == "/workspace"
    assert record.pipeline_config == ".artalized/pipelines/dev.yaml"
    assert record.status == PipelineStatus.REGISTERED
    assert record.retry_count == 0


def test_get_returns_registered_pipeline(registry):
    record = registry.register("/ws", "pipeline.yaml")

    result = registry.get(record.id)

    assert result.id == record.id


def test_get_raises_for_unknown_id(registry):
    with pytest.raises(PipelineNotFoundError):
        registry.get("nonexistent-id")


def test_list_returns_all_registered(registry):
    registry.register("/ws1", "pipeline.yaml")
    registry.register("/ws2", "pipeline.yaml")

    results = registry.list()

    assert len(results) == 2


def test_set_running_updates_status_and_pid(registry):
    record = registry.register("/ws", "pipeline.yaml")

    result = registry.set_running(record.id, pid=4242)

    assert result.status == PipelineStatus.RUNNING
    assert result.pid == 4242


def test_set_completed_clears_pid(registry):
    record = registry.register("/ws", "pipeline.yaml")
    registry.set_running(record.id, pid=99)

    result = registry.set_completed(record.id)

    assert result.status == PipelineStatus.COMPLETED
    assert result.pid is None


def test_set_failed_stores_error(registry):
    record = registry.register("/ws", "pipeline.yaml")

    result = registry.set_failed(record.id, "subprocess exited with code 1")

    assert result.status == PipelineStatus.FAILED
    assert result.last_error == "subprocess exited with code 1"
    assert result.pid is None


def test_increment_retry_increments_counter(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)

    result = registry.increment_retry(record.id, "transient failure")

    assert result.status == PipelineStatus.RETRYING
    assert result.retry_count == 1
    assert result.last_error == "transient failure"


def test_increment_retry_accumulates(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    registry.increment_retry(record.id, "first")
    result = registry.increment_retry(record.id, "second")

    assert result.retry_count == 2


def test_state_changes_persist(registry, tmp_path):
    record = registry.register("/ws", "pipeline.yaml")
    registry.set_running(record.id, pid=111)
    registry.set_failed(record.id, "crash")

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert result.last_error == "crash"


def test_register_defaults_to_no_pack_provenance(registry):
    """A manually registered / workspace-local pipeline carries no pack (REQ-SERVER-033)."""
    record = registry.register("/ws", "pipeline.yaml")
    assert record.pack is None
    assert registry.get(record.id).pack is None


def test_register_persists_the_installing_pack(registry):
    record = registry.register("/ws", "pipeline.yaml", pack="artalized/demo")
    assert record.pack == "artalized/demo"
    assert registry.get(record.id).pack == "artalized/demo"


def test_register_captures_registrant_identity(registry):
    record = registry.register(
        "/ws",
        "pipeline.yaml",
        registrant_subject="sub-9",
        registrant_email="owner@example.com",
        registrant_via_localhost=True,
    )
    fetched = registry.get(record.id)
    assert fetched.registrant_subject == "sub-9"
    assert fetched.registrant_email == "owner@example.com"
    assert fetched.registrant_via_localhost is True
    assert fetched.quarantined is False


def test_set_quarantined_flags_and_clears(registry):
    record = registry.register("/ws", "pipeline.yaml")

    quarantined = registry.set_quarantined(record.id, True)
    assert quarantined.quarantined is True
    assert registry.get(record.id).quarantined is True

    cleared = registry.set_quarantined(record.id, False)
    assert cleared.quarantined is False
    assert registry.get(record.id).quarantined is False

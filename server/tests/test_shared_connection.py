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

"""REQ-BUG-042: a store that shares one connection never leaves a transaction open.

A write that fails between its statement and its commit used to keep SQLite's write lock,
so every other connection to the state database failed with "database is locked".
"""

import sqlite3
import threading
from contextlib import closing

import pytest

from artalized_server import store as store_module
from artalized_server.auth import SessionStore, VerifiedIdentity
from artalized_server.registry import PipelineRegistry
from artalized_server.state import NodeMessage, Project, ProjectCollisionError, ThreadType
from artalized_server.store import SQLiteStateStore

_THREADS = 6
_ROUNDS = 10


@pytest.fixture
def database(tmp_path):
    return tmp_path / "state.db"


@pytest.fixture
def store(database):
    opened = SQLiteStateStore(db_path=database)
    opened.open()
    yield opened
    opened.close()


@pytest.fixture
def sessions(database):
    opened = SessionStore(database)
    opened.open()
    yield opened
    opened.close()


def _assert_another_connection_can_write(database) -> None:
    with closing(sqlite3.connect(database, timeout=0)) as other:
        other.execute("BEGIN IMMEDIATE")
        other.rollback()


def _run_in_threads(work) -> list[Exception]:
    """Run `work(thread_number)` in every thread at once and return what the threads raised."""
    errors: list[Exception] = []
    barrier = threading.Barrier(_THREADS)

    def guarded(number: int) -> None:
        barrier.wait()
        for round_number in range(_ROUNDS):
            try:
                work(number, round_number)
            except Exception as error:  # noqa: BLE001 -- collected for the assertion
                errors.append(error)

    threads = [threading.Thread(target=guarded, args=(number,)) for number in range(_THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def test_an_exception_between_execute_and_commit_leaves_no_write_lock(store, database, monkeypatch):
    def fail(*_arguments):
        raise RuntimeError("between execute and commit")

    monkeypatch.setattr(store_module, "record_blob_reference", fail)
    with pytest.raises(RuntimeError, match="between execute and commit"):
        store.set_variable("run", "scope", "key", "value", "string")

    _assert_another_connection_can_write(database)
    assert store.get_variable("run", "scope", "key") is None


def test_a_refused_project_name_leaves_no_write_lock(store, database, tmp_path):
    store.save_project(Project.new("Taken", str(tmp_path / "first")))
    with pytest.raises(ProjectCollisionError):
        store.save_project(Project.new("Taken", str(tmp_path / "second")))

    _assert_another_connection_can_write(database)


def test_a_message_of_an_unknown_pipeline_leaves_no_write_lock(store, database):
    message = NodeMessage.new("no-such-pipeline", "node", ThreadType.AGENT, "author", "text")
    with pytest.raises(sqlite3.IntegrityError):
        store.save_node_message(message)

    _assert_another_connection_can_write(database)


def test_a_failed_session_write_leaves_no_write_lock(sessions, database):
    with pytest.raises(sqlite3.IntegrityError):
        sessions.create(VerifiedIdentity(user_sub=None, email=None))

    _assert_another_connection_can_write(database)


def test_threads_write_and_read_the_state_store_at_once(store, database):
    registry = PipelineRegistry(store)
    shared = [registry.register("/workspace", f"shared-{n}.yaml").id for n in range(_THREADS)]

    def work(number: int, round_number: int) -> None:
        pipeline_id = shared[(number + round_number) % _THREADS]
        registry.set_retired(pipeline_id, round_number % 2 == 0)
        assert store.get_pipeline(pipeline_id).id == pipeline_id
        store.create_hitl_dialog_item(pipeline_id, "question", "run", "node-run", "node")
        assert len(store.list_pipelines_by_config_prefix("/workspace", "shared-")) == _THREADS

    assert _run_in_threads(work) == []
    assert not store._require_open().in_transaction
    turns = [item.turn_index for item in store.list_hitl_items_by_node_run("run", "node-run")]
    assert turns == list(range(_THREADS * _ROUNDS))
    _assert_another_connection_can_write(database)


def test_threads_write_and_read_the_session_store_at_once(sessions, database):
    def work(number: int, _round_number: int) -> None:
        session = sessions.create(VerifiedIdentity(user_sub=f"user-{number}", email=None))
        assert sessions.get(session.token).user_sub == f"user-{number}"
        assert sessions.revoke(session.token)

    assert _run_in_threads(work) == []
    assert not sessions._require_open().in_transaction
    assert len(sessions) == 0
    _assert_another_connection_can_write(database)


def test_a_read_of_another_thread_waits_for_the_write_unit(store):
    store.set_variable("run", "scope", "key", "old", "string")
    seen: list[str | None] = []
    reader = threading.Thread(target=lambda: seen.append(store.get_variable("run", "scope", "key")))
    with store._writing() as connection:
        connection.execute("UPDATE run_variables SET value = 'half-written'")
        reader.start()
        reader.join(timeout=0.2)
        assert seen == []
        connection.execute("UPDATE run_variables SET value = 'new'")
    reader.join(timeout=5)

    assert seen == ["new"]


def test_a_nested_write_is_undone_with_the_unit_it_belongs_to(store, database):
    with pytest.raises(RuntimeError, match="outer"):
        with store._writing():
            store.set_variable("run", "scope", "key", "value", "string")
            assert store.get_variable("run", "scope", "key") == "value"
            raise RuntimeError("outer")

    assert store.get_variable("run", "scope", "key") is None
    _assert_another_connection_can_write(database)

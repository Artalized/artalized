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

import asyncio

import pytest

from artalized_server.hitl import HitLPoller
from artalized_server.state import HitLItem, HitLStatus, PipelineRecord
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def store(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    yield s
    s.close()


@pytest.fixture
def pipeline(store):
    record = PipelineRecord.new("/ws", "pipeline.yaml")
    store.save_pipeline(record)
    return record


async def test_poller_starts_and_stops():
    store = SQLiteStateStore.__new__(SQLiteStateStore)
    poller = HitLPoller(store, interval_seconds=100)
    await poller.start()
    assert poller.running
    await poller.stop()
    assert not poller.running


async def test_poller_delivers_pending_items(store, pipeline):
    item = HitLItem.new(pipeline.id, "Approve the deployment?")
    store.save_hitl_item(item)

    received: list[HitLItem] = []

    async def capture(items: list[HitLItem]) -> None:
        received.extend(items)

    poller = HitLPoller(store, interval_seconds=0.05, on_items=capture)
    await poller.start()
    await asyncio.sleep(0.15)
    await poller.stop()

    # The poller re-delivers pending items on every cycle (no SURFACED
    # transition). Multiple cycles fit inside the sleep window; assert at
    # least one delivery occurred and every delivered item is the seeded one.
    assert len(received) >= 1
    assert all(r.id == item.id for r in received)


async def test_poller_leaves_pending_status_unchanged_after_delivery(store, pipeline):
    # Status stays PENDING after delivery so a late-connecting UI catches up
    # on the next poll cycle. The earlier SURFACED transition has been
    # removed; re-delivery is idempotent on the client side.
    item = HitLItem.new(pipeline.id, "Continue with refactor?")
    store.save_hitl_item(item)

    poller = HitLPoller(store, interval_seconds=0.05, on_items=None)
    await poller.start()
    await asyncio.sleep(0.15)
    await poller.stop()

    result = store.get_hitl_item(item.id)
    assert result.status == HitLStatus.PENDING


async def test_poller_redelivers_pending_items_each_cycle(store, pipeline):
    item = HitLItem.new(pipeline.id, "Approve?")
    store.save_hitl_item(item)

    call_count = 0

    async def count_calls(items: list[HitLItem]) -> None:
        nonlocal call_count
        call_count += 1

    poller = HitLPoller(store, interval_seconds=0.05, on_items=count_calls)
    await poller.start()
    # Allow at least three poll cycles.
    await asyncio.sleep(0.20)
    await poller.stop()

    assert call_count >= 2


async def test_poller_does_not_call_callback_when_no_pending_items(store):
    called = False

    async def should_not_be_called(items: list[HitLItem]) -> None:
        nonlocal called
        called = True

    poller = HitLPoller(store, interval_seconds=0.05, on_items=should_not_be_called)
    await poller.start()
    await asyncio.sleep(0.15)
    await poller.stop()

    assert not called


async def test_poller_delivers_multiple_pending_items(store, pipeline):
    items = [HitLItem.new(pipeline.id, f"Question {i}") for i in range(3)]
    for item in items:
        store.save_hitl_item(item)

    received_ids: set[str] = set()

    async def capture(items: list[HitLItem]) -> None:
        for item in items:
            received_ids.add(item.id)

    poller = HitLPoller(store, interval_seconds=0.05, on_items=capture)
    await poller.start()
    await asyncio.sleep(0.15)
    await poller.stop()

    # Every cycle delivers all three seeded items; the set captures the
    # unique ids regardless of how many cycles fired.
    assert received_ids == {item.id for item in items}


# ----------------------------------------------------------------------
# REQ-SERVER-009: content_blocks persistence round trip
# ----------------------------------------------------------------------


def test_hitl_item_content_blocks_round_trips_through_store(store, pipeline):
    blocks = [
        {"type": "text", "text": "Pick a destination"},
        {"type": "choice", "options": [{"label": "Mountains", "value": "mountains"}]},
    ]
    item = HitLItem.new(pipeline.id, "Pick a destination", content_blocks=blocks)
    store.save_hitl_item(item)

    reloaded = store.get_hitl_item(item.id)

    assert reloaded.content_blocks == blocks


def test_hitl_item_without_content_blocks_stays_none_after_round_trip(store, pipeline):
    # Backward compatibility: a v1 text-only item carries no content_blocks
    # at all, and must reload as None rather than an empty list or string.
    item = HitLItem.new(pipeline.id, "Approve the deployment?")
    store.save_hitl_item(item)

    reloaded = store.get_hitl_item(item.id)

    assert reloaded.content_blocks is None


def test_create_hitl_dialog_item_persists_content_blocks(store, pipeline):
    blocks = [{"type": "choice", "options": ["yes", "no"]}]
    item_id = store.create_hitl_dialog_item(
        pipeline_id=pipeline.id,
        content="Continue?",
        run_id="run-1",
        node_run_id="nr-1",
        node_label="confirm",
        content_blocks=blocks,
    )

    reloaded = store.get_hitl_item(item_id)

    assert reloaded.content_blocks == blocks


def test_create_hitl_dialog_item_defaults_content_blocks_to_none(store, pipeline):
    item_id = store.create_hitl_dialog_item(
        pipeline_id=pipeline.id,
        content="Continue?",
        run_id="run-1",
        node_run_id="nr-1",
        node_label="confirm",
    )

    reloaded = store.get_hitl_item(item_id)

    assert reloaded.content_blocks is None

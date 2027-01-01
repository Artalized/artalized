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

import threading
from typing import Any

import pytest

from artalized_pipeline.stream import OutputChunk, StreamRegistry

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _chunk(
    run_id: str = "run-1",
    node_run_id: str = "node-1",
    text: str = "line\n",
    stream: str = "stdout",
) -> OutputChunk:
    return OutputChunk(run_id=run_id, node_run_id=node_run_id, text=text, stream=stream)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# OutputChunk
# ---------------------------------------------------------------------------


class TestOutputChunk:
    def test_fields_accessible(self):
        chunk = _chunk(run_id="r1", node_run_id="n1", text="hello\n", stream="stderr")

        assert chunk.run_id == "r1"
        assert chunk.node_run_id == "n1"
        assert chunk.text == "hello\n"
        assert chunk.stream == "stderr"

    def test_is_immutable(self):
        chunk = _chunk()

        with pytest.raises(Exception):
            chunk.text = "modified"  # type: ignore[misc]


# ---------------------------------------------------------------------------
# StreamRegistry — subscribe / emit
# ---------------------------------------------------------------------------


class TestStreamRegistrySubscribeAndEmit:
    def test_subscribed_callback_receives_emitted_chunk(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r1", "n1", received.append)
        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="line\n"))

        assert len(received) == 1
        assert received[0].text == "line\n"

    def test_unmatched_run_id_does_not_trigger_callback(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r1", "n1", received.append)
        registry.emit(_chunk(run_id="r2", node_run_id="n1"))

        assert received == []

    def test_unmatched_node_run_id_does_not_trigger_callback(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r1", "n1", received.append)
        registry.emit(_chunk(run_id="r1", node_run_id="n2"))

        assert received == []

    def test_emit_with_no_subscribers_does_not_raise(self):
        registry = StreamRegistry()

        registry.emit(_chunk(run_id="r1", node_run_id="n1"))

    def test_multiple_subscribers_all_receive_chunk(self):
        registry = StreamRegistry()
        bucket_a: list[OutputChunk] = []
        bucket_b: list[OutputChunk] = []

        registry.subscribe("r1", "n1", bucket_a.append)
        registry.subscribe("r1", "n1", bucket_b.append)
        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="x\n"))

        assert len(bucket_a) == 1
        assert len(bucket_b) == 1

    def test_different_key_pairs_are_isolated(self):
        registry = StreamRegistry()
        bucket_a: list[OutputChunk] = []
        bucket_b: list[OutputChunk] = []

        registry.subscribe("r1", "n1", bucket_a.append)
        registry.subscribe("r2", "n2", bucket_b.append)

        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="for-a\n"))
        registry.emit(_chunk(run_id="r2", node_run_id="n2", text="for-b\n"))

        assert len(bucket_a) == 1 and bucket_a[0].text == "for-a\n"
        assert len(bucket_b) == 1 and bucket_b[0].text == "for-b\n"

    def test_emission_order_matches_call_order(self):
        registry = StreamRegistry()
        received: list[str] = []

        registry.subscribe("r1", "n1", lambda c: received.append(c.text))

        for i in range(5):
            registry.emit(_chunk(run_id="r1", node_run_id="n1", text=f"line{i}\n"))

        assert received == [f"line{i}\n" for i in range(5)]


# ---------------------------------------------------------------------------
# StreamRegistry — unsubscribe
# ---------------------------------------------------------------------------


class TestStreamRegistryUnsubscribe:
    def test_unsubscribe_stops_delivery(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        unsub = registry.subscribe("r1", "n1", received.append)
        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="before\n"))
        unsub()
        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="after\n"))

        assert len(received) == 1
        assert received[0].text == "before\n"

    def test_unsubscribe_is_idempotent(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        unsub = registry.subscribe("r1", "n1", received.append)
        unsub()
        unsub()  # second call must not raise

    def test_remaining_subscriber_still_receives_after_partial_unsubscribe(self):
        registry = StreamRegistry()
        bucket_a: list[OutputChunk] = []
        bucket_b: list[OutputChunk] = []

        unsub_a = registry.subscribe("r1", "n1", bucket_a.append)
        registry.subscribe("r1", "n1", bucket_b.append)

        unsub_a()
        registry.emit(_chunk(run_id="r1", node_run_id="n1", text="after-a-gone\n"))

        assert bucket_a == []
        assert len(bucket_b) == 1


# ---------------------------------------------------------------------------
# StreamRegistry — clear
# ---------------------------------------------------------------------------


class TestStreamRegistryClear:
    def test_clear_removes_all_subscribers_for_key(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r1", "n1", received.append)
        registry.clear("r1", "n1")
        registry.emit(_chunk(run_id="r1", node_run_id="n1"))

        assert received == []

    def test_clear_does_not_affect_other_keys(self):
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r2", "n2", received.append)
        registry.clear("r1", "n1")
        registry.emit(_chunk(run_id="r2", node_run_id="n2", text="safe\n"))

        assert len(received) == 1

    def test_clear_on_absent_key_does_not_raise(self):
        registry = StreamRegistry()

        registry.clear("nonexistent", "key")


# ---------------------------------------------------------------------------
# StreamRegistry — thread safety
# ---------------------------------------------------------------------------


class TestStreamRegistryThreadSafety:
    def test_concurrent_subscribes_and_emits_do_not_corrupt_state(self):
        registry = StreamRegistry()
        results: list[Any] = []
        errors: list[Exception] = []

        def _worker(run_id: str) -> None:
            try:
                received: list[OutputChunk] = []
                unsub = registry.subscribe(run_id, "n1", received.append)
                for i in range(50):
                    registry.emit(_chunk(run_id=run_id, node_run_id="n1", text=f"{i}\n"))
                unsub()
                results.append(len(received))
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_worker, args=(f"run-{i}",)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == [], f"Thread errors: {errors}"
        for count in results:
            assert count == 50, f"Expected 50 chunks, got {count}"

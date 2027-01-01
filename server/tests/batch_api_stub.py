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

"""A stubbed Message Batches API and run seeding shared by the batch poller and cancel tests."""

import sqlite3
from typing import Any

import anthropic
import httpx2 as httpx
import pytest

from artalized_server import batch_poller


class BatchApiStub:
    """Serves batch status and records cancels at the `build_client` seam's HTTP transport."""

    def __init__(self) -> None:
        self.status_by_batch: dict[str, str] = {}
        self.failing_retrievals = 0
        self.retrieved: list[str] = []
        self.cancelled: list[str] = []
        self.cancel_fails = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        batch_id = request.url.path.rstrip("/").split("/")[-1]
        if request.url.path.endswith("/cancel"):
            batch_id = request.url.path.split("/")[-2]
            self.cancelled.append(batch_id)
            if self.cancel_fails:
                return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
            return httpx.Response(200, json=self._batch(batch_id, "canceling"))
        self.retrieved.append(batch_id)
        if self.failing_retrievals > 0:
            self.failing_retrievals -= 1
            return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
        return httpx.Response(
            200, json=self._batch(batch_id, self.status_by_batch.get(batch_id, "in_progress"))
        )

    @staticmethod
    def _batch(batch_id: str, status: str) -> dict[str, Any]:
        counts = {"processing": 0, "succeeded": 0, "errored": 0, "canceled": 0, "expired": 0}
        return {
            "id": batch_id,
            "type": "message_batch",
            "processing_status": status,
            "request_counts": counts,
            "created_at": "2026-12-14T10:00:00Z",
            "expires_at": "2026-12-15T10:00:00Z",
            "ended_at": None,
            "archived_at": None,
            "cancel_initiated_at": None,
            "results_url": None,
        }


@pytest.fixture(name="batch_api")
def batch_api_fixture(monkeypatch: pytest.MonkeyPatch) -> BatchApiStub:
    stub = BatchApiStub()

    def build_client(api_key: str) -> anthropic.Anthropic:
        return anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(stub.handle)),
        )

    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "sk-ant-test-key")
    monkeypatch.setattr(batch_poller, "build_client", build_client)
    return stub


def seed_batch_job(writer, run_id: str, batch_id: str, *, status: str = "in_progress") -> str:
    """A batch job of the run and the `waiting_for_batch` node run parked on it."""
    job_id = f"job-{batch_id}"
    with sqlite3.connect(writer.db_path) as conn:
        conn.execute(
            "INSERT INTO batch_jobs (id, run_id, node_id, batch_id, request_count, "
            "submitted_at, status) VALUES (?, ?, ?, ?, 3, '2026-12-14T10:00:00Z', ?)",
            (job_id, run_id, f"node-{batch_id}", batch_id, status),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
            "batch_job_id) VALUES (?, ?, ?, ?, 'waiting_for_batch', '2026-12-14T09:59:00Z', ?)",
            (f"nr-{batch_id}", run_id, f"node-{batch_id}", f"node-{batch_id}", job_id),
        )
    return job_id

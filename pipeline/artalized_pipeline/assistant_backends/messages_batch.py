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


"""Built-in Message Batches backend for ``batch`` nodes (REQ-PIPELINE-131).

A batch node is a ``single_shot`` node whose work is submitted to the Message Batches
API at a discount and answered asynchronously. The credential is held privately like
:class:`MessagesApiBackend`, and the backend is deliberately *not* registered under an
``ai_tool`` name: it is reached only through per-node routing (``single_shot_routing``).

The backend registers a node run's request with the run's :class:`BatchJobCoordinator`
and parks the node run (:class:`BatchParked`); the engine flushes the coordinator at its
park points, which submits one job per batch node. When the run re-enters a node run
linked to an ended job, the backend reads that request's result by ``custom_id``.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from ..identity import IdentityStore
from ..node_support import NodeExecutionError
from . import messages_api, single_shot
from .base import (
    AgentInvocation,
    AgentRouterInvocation,
    InProcessBackend,
    TurnRequest,
    TurnResult,
    TurnSink,
    _RunnerTurnSink,
)

if TYPE_CHECKING:
    from anthropic.types.messages.batch_create_params import Request

# Anthropic's per-batch limits: a node over either fails before it submits (AC-007).
MAX_BATCH_REQUESTS = 100_000
MAX_BATCH_BYTES = 256 * 1024 * 1024


class BatchParked(Exception):
    """A batch node run handed its request to the coordinator and must wait.

    Control flow, never a failure: the engine catches it, parks the node run and
    resumes it from the job's answer.
    """

    def __init__(self, node_id: str, node_run_id: str) -> None:
        super().__init__(f"node '{node_id}' is parked at a batch job (node run {node_run_id})")
        self.node_id = node_id
        self.node_run_id = node_run_id


@dataclass(frozen=True)
class _PendingRequest:
    node_id: str
    node_run_id: str
    params: dict[str, Any]


@dataclass
class FlushReport:
    """What a flush did: the job rows it created and the node runs it failed instead."""

    submitted: dict[str, dict] = field(default_factory=dict)
    failed: dict[str, NodeExecutionError] = field(default_factory=dict)


def _serialized_size(params_list: list[dict[str, Any]]) -> int:
    return sum(len(json.dumps(params).encode("utf-8")) for params in params_list)


class BatchJobCoordinator:
    """Collects a run's batch requests, submits them as jobs and caches job results.

    Thread-safe: parallel fan-out branches register concurrently. Obtained through
    :func:`get_batch_coordinator`, so the backend and the engine reach the same object.
    """

    def __init__(self, run_id: str, db_path: Path) -> None:
        self.run_id = run_id
        self._db_path = Path(db_path)
        self._lock = threading.Lock()
        self._pending: dict[str, list[_PendingRequest]] = {}
        self._api_key: str | None = None
        self._results: dict[str, dict[str, Any]] = {}

    def _store(self) -> IdentityStore:
        return IdentityStore(self._db_path)

    def register(
        self, node_id: str, node_run_id: str, params: dict[str, Any], api_key: str
    ) -> None:
        """Queue one request; the node run id is its ``custom_id``."""
        with self._lock:
            self._api_key = api_key
            self._pending.setdefault(node_id, []).append(
                _PendingRequest(node_id, node_run_id, params)
            )

    def discard(self, node_run_ids: set[str] | None = None) -> list[str]:
        """Drop registered requests (all when ``node_run_ids`` is ``None``); returns their node run ids."""
        dropped: list[str] = []
        with self._lock:
            for node_id, requests in list(self._pending.items()):
                kept = [
                    request
                    for request in requests
                    if node_run_ids is not None and request.node_run_id not in node_run_ids
                ]
                dropped.extend(request.node_run_id for request in requests if request not in kept)
                if kept:
                    self._pending[node_id] = kept
                else:
                    del self._pending[node_id]
        return dropped

    def pending_node_ids(self) -> list[str]:
        with self._lock:
            return [node_id for node_id, requests in self._pending.items() if requests]

    def flush(self) -> FlushReport:
        """Submit one job per node with registered requests, checking limits first."""
        with self._lock:
            batches, self._pending = self._pending, {}
            api_key = self._api_key
        report = FlushReport()
        store = self._store()
        for node_id, requests in batches.items():
            unlinked = self._without_linked_requests(store, node_id, requests)
            if unlinked:
                self._submit_node(store, node_id, unlinked, api_key, report)
        return report

    def _without_linked_requests(
        self, store: IdentityStore, node_id: str, requests: list[_PendingRequest]
    ) -> list[_PendingRequest]:
        """Drop what a recorded job already holds: a restart never resubmits (AC-003)."""
        if any(job["node_id"] == node_id for job in store.list_batch_jobs(self.run_id)):
            return []
        unlinked: list[_PendingRequest] = []
        for request in requests:
            node_run = store.get_node_run(request.node_run_id)
            if node_run is None or not node_run.get("batch_job_id"):
                unlinked.append(request)
        return unlinked

    def _limit_violation(self, node_id: str, requests: list[_PendingRequest]) -> str | None:
        if len(requests) > MAX_BATCH_REQUESTS:
            return (
                f"node '{node_id}': {len(requests)} requests exceed the Message Batches limit "
                f"of {MAX_BATCH_REQUESTS} requests per batch"
            )
        size = _serialized_size([request.params for request in requests])
        if size > MAX_BATCH_BYTES:
            return (
                f"node '{node_id}': {size} bytes of requests exceed the Message Batches limit "
                f"of {MAX_BATCH_BYTES} bytes (256 MB) per batch"
            )
        return None

    def _submit_node(
        self,
        store: IdentityStore,
        node_id: str,
        requests: list[_PendingRequest],
        api_key: str | None,
        report: FlushReport,
    ) -> None:
        violation = self._limit_violation(node_id, requests)
        if violation is not None:
            for request in requests:
                report.failed[request.node_run_id] = NodeExecutionError(violation)
            return
        import anthropic

        try:
            assert api_key is not None
            batch = messages_api.build_client(api_key).messages.batches.create(
                requests=[
                    cast(
                        "Request",
                        {"custom_id": request.node_run_id, "params": request.params},
                    )
                    for request in requests
                ]
            )
        except anthropic.APIError as exc:
            for request in requests:
                report.failed[request.node_run_id] = NodeExecutionError(
                    f"node '{node_id}': Message Batches submission failed: {exc.message}"
                )
            return
        job = store.create_batch_job(self.run_id, node_id, batch.id, len(requests))
        for request in requests:
            store.link_node_run_to_batch_job(request.node_run_id, job["id"])
        report.submitted[node_id] = job

    def results_for(self, batch_id: str, api_key: str) -> dict[str, Any]:
        """The job's results by ``custom_id``, fetched once per job (AC-002)."""
        with self._lock:
            cached = self._results.get(batch_id)
            if cached is None:
                client = messages_api.build_client(api_key)
                cached = {
                    item.custom_id: item.result
                    for item in client.messages.batches.results(batch_id)
                }
                self._results[batch_id] = cached
        return cached

    def cancel_jobs(self, api_key: str | None = None) -> list[str]:
        """Best-effort cancel of every open job of the run; returns the batch ids cancelled."""
        key = api_key or self._api_key or messages_api.resolve_messages_api_key()
        store = self._store()
        cancelled: list[str] = []
        for job in store.list_batch_jobs(self.run_id):
            if job["status"] != "in_progress":
                continue
            if self._cancel_job(job["batch_id"], key):
                store.mark_batch_job_cancelled(job["id"])
                cancelled.append(job["batch_id"])
        return cancelled

    @staticmethod
    def _cancel_job(batch_id: str, api_key: str | None) -> bool:
        if not api_key:
            return False
        import anthropic

        try:
            messages_api.build_client(api_key).messages.batches.cancel(batch_id)
        except anthropic.APIError:
            return False
        return True


_registry_lock = threading.Lock()
_coordinators: dict[tuple[str, str], BatchJobCoordinator] = {}


def get_batch_coordinator(run_id: str, db_path: Path) -> BatchJobCoordinator:
    """The one coordinator of a (run, database); created on first use."""
    key = (run_id, str(db_path))
    with _registry_lock:
        coordinator = _coordinators.get(key)
        if coordinator is None:
            coordinator = _coordinators[key] = BatchJobCoordinator(run_id, Path(db_path))
    return coordinator


def clear_batch_coordinators() -> None:
    """Forget every coordinator (tests, and a fresh engine process)."""
    with _registry_lock:
        _coordinators.clear()


class MessagesBatchBackend(InProcessBackend):
    """Serve a batch node through the Message Batches API."""

    name = "messages-batch"

    def __init__(self, api_key: str) -> None:
        """Hold the credential the router resolved once from the server environment."""
        if not api_key:
            raise ValueError("the Messages Batches backend needs a non-empty API key")
        self.__api_key = api_key

    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        raise NodeExecutionError(
            f"node '{request.node_id}': a batch node is answered through its batch job, "
            "never a live turn"
        )

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        """Park the node run with its request, or read its answer from the ended job."""
        if inv.run_id is None or inv.node_run_id is None or inv.db_path is None:
            raise NodeExecutionError(
                f"node '{inv.node.id}': a batch node needs a run, a node run and a state database"
            )
        store = IdentityStore(inv.db_path)
        node_run = store.get_node_run(inv.node_run_id)
        job = (
            store.get_batch_job(node_run["batch_job_id"])
            if node_run and node_run.get("batch_job_id")
            else None
        )
        coordinator = get_batch_coordinator(inv.run_id, inv.db_path)
        if job is None:
            self._register_request(inv, coordinator)
            raise BatchParked(inv.node.id, inv.node_run_id)
        if job["status"] == "in_progress":
            raise BatchParked(inv.node.id, inv.node_run_id)
        result = coordinator.results_for(job["batch_id"], self.__api_key).get(inv.node_run_id)
        return self._apply_result(inv, result)

    def _register_request(self, inv: AgentInvocation, coordinator: BatchJobCoordinator) -> None:
        model_id = self._model_id(inv)
        if not model_id:
            raise NodeExecutionError(
                f"node '{inv.node.id}': no model resolved for the Message Batches request"
            )
        params = {
            "model": model_id,
            "max_tokens": messages_api.DEFAULT_MAX_TOKENS,
            "messages": [{"role": "user", "content": single_shot.build_agent_prompt(inv)}],
        }
        assert inv.node_run_id is not None
        coordinator.register(inv.node.id, inv.node_run_id, params, self.__api_key)

    @staticmethod
    def _apply_result(inv: AgentInvocation, result: Any) -> tuple[str, str | None]:
        """Route one request's result alone: persist the answer or fail this node run (D-11)."""
        node_id = inv.node.id
        if result is None:
            raise NodeExecutionError(f"node '{node_id}': the batch job returned no result for it")
        if result.type != "succeeded":
            raise NodeExecutionError(f"node '{node_id}': {_failure_reason(result)}")
        answer = messages_api._answer_text(result.message)
        sink = _RunnerTurnSink(inv)
        sink.emit_chunk("stdout", answer)
        sink.record_usage(messages_api._usage_from_response(result.message))
        single_shot.persist_outputs(inv, single_shot.parse_outputs(answer, node_id))
        return answer, None

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        raise NodeExecutionError(
            f"node '{inv.node.id}': a batch node is an agent node, never an agent_router node"
        )


def _failure_reason(result: Any) -> str:
    """The batch API's own reason a request did not succeed."""
    if result.type == "errored":
        error = result.error.error
        return f"the batch request errored ({error.type}): {error.message}"
    if result.type == "expired":
        return "the batch request expired before it was processed"
    return f"the batch request ended as {result.type}"

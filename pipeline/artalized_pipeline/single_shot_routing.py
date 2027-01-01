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


"""REQ-FEATURE-004: per-node routing of a ``single_shot`` node, resolved once per node run.

The route is decided here and nowhere else: the engine reads it for the output-retry
budget and the runner reads the very same object to pick the backend, record the
serving path and announce a fallback, so the three can never disagree. The module
depends only on the backends package and the identity store, never on the runner.
"""

from __future__ import annotations

from dataclasses import dataclass

from .assistant_backends import (
    AssistantBackend,
    MessagesApiBackend,
    MessagesBatchBackend,
    resolve_backend_for_execution,
    resolve_messages_api_key,
)
from .models import PipelineConfig, PipelineNode
from .node_support import NodeExecutionError

SERVED_BY_MESSAGES_API = "messages_api"
SERVED_BY_MESSAGES_BATCH = "messages_batch"
SERVED_BY_CLAUDE_CODE_FALLBACK = "claude_code_fallback"


@dataclass(frozen=True)
class SingleShotRoute:
    """The backend that runs one node and, for a re-routable single-shot node, who serves it."""

    backend: AssistantBackend
    served_by: str | None

    @property
    def on_messages_api(self) -> bool:
        return self.served_by == SERVED_BY_MESSAGES_API

    @property
    def on_messages_batch(self) -> bool:
        return self.served_by == SERVED_BY_MESSAGES_BATCH


def resolve_single_shot_route(
    node: PipelineNode, pipeline_config: PipelineConfig, api_key: str | None = None
) -> SingleShotRoute:
    """Resolve ``node``'s route, reading the server-environment credential once.

    Only a node that declared ``single_shot`` on a backend that advertises the
    ``single_shot_reroute`` capability is re-routed: with a credential it runs on
    :class:`MessagesApiBackend`, without one it falls back to the pipeline's own
    backend. A single-shot node on another real CLI session backend (a Claude-compatible
    CLI) keeps that backend and records the fallback path. The scripted bindings (mock,
    noop, scripted) and every other node keep the pipeline backend with no record.
    A node that declared ``batch`` (REQ-PIPELINE-131) on a backend that advertises the
    ``batch`` reroute runs on :class:`MessagesBatchBackend`; it never falls back to a live
    call, so without a credential resolving raises. Routing reads the declaration, never
    the REQ-PIPELINE-091 inferred set.

    Args:
        node: The node to route.
        pipeline_config: The pipeline whose ``ai_tool`` names the pipeline backend.
        api_key: A credential already resolved by the caller; read from the
            environment when omitted.
    """
    pipeline_backend = resolve_backend_for_execution(pipeline_config.ai_tool)
    backend: AssistantBackend = pipeline_backend
    served_by: str | None = None
    capabilities = pipeline_backend.capabilities
    if node.batch and capabilities.batch_reroute:
        key = api_key if api_key is not None else resolve_messages_api_key()
        if key is None:
            raise NodeExecutionError(
                f"node '{node.id}' is batch but no Messages API credential is configured "
                f"(set ARTALIZED_MESSAGES_API_KEY on the server); a batch node never "
                f"falls back to a live call"
            )
        served_by = SERVED_BY_MESSAGES_BATCH
        backend = MessagesBatchBackend(key)
    elif node.single_shot and capabilities.single_shot_reroute:
        key = api_key if api_key is not None else resolve_messages_api_key()
        if key is None:
            served_by = SERVED_BY_CLAUDE_CODE_FALLBACK
        else:
            served_by = SERVED_BY_MESSAGES_API
            backend = MessagesApiBackend(key)
    elif node.single_shot and capabilities.records_sessions:
        # A real CLI session backend that cannot be re-routed runs the node as declared.
        served_by = SERVED_BY_CLAUDE_CODE_FALLBACK
    return SingleShotRoute(backend=backend, served_by=served_by)

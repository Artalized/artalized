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

"""Pluggable coding-assistant backends (REQ-PIPELINE-093)."""

from .base import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
    InProcessBackend,
    TurnRequest,
    TurnResult,
    TurnSink,
)
from .builtin import MockAgentBackend, NoopBackend, ScriptedBackend
from .claude_code import (
    ClaudeCodeBackend,
    ClaudeCompatibleCliBackend,
)
from .gemma import GemmaBackend
from .messages_api import MessagesApiBackend, resolve_messages_api_key
from .messages_batch import MessagesBatchBackend
from .registry import (
    UnknownAssistantBackendError,
    get_backend,
    register_backend,
    registered_backend,
    registered_backend_names,
    resolve_backend_for_execution,
    set_execution_fallback,
    unregister_backend,
)

__all__ = [
    "AgentInvocation",
    "AgentRouterInvocation",
    "AssistantBackend",
    "BackendCapabilities",
    "ClaudeCodeBackend",
    "ClaudeCompatibleCliBackend",
    "GemmaBackend",
    "InProcessBackend",
    "MessagesApiBackend",
    "MessagesBatchBackend",
    "MockAgentBackend",
    "NoopBackend",
    "ScriptedBackend",
    "TurnRequest",
    "TurnResult",
    "TurnSink",
    "UnknownAssistantBackendError",
    "get_backend",
    "register_backend",
    "registered_backend",
    "registered_backend_names",
    "resolve_backend_for_execution",
    "resolve_messages_api_key",
    "set_execution_fallback",
    "unregister_backend",
]

register_backend(ClaudeCodeBackend(), replace=True)
register_backend(GemmaBackend(), replace=True)
for _builtin_backend in (NoopBackend(), ScriptedBackend(), MockAgentBackend()):
    register_backend(_builtin_backend, replace=True)

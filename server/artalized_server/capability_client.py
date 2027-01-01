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

"""The server's client of the engine's capability invocation entry point.

Serving a pack-declared capability means executing pack-provided code, which the
server must never do in-process: it and the pipeline engine are independent
packages that integrate only through the CLI/subprocess contract. This module is
the whole of that crossing -- it resolves the engine CLI, spawns
``artalized-engine capability-invoke``, and turns its stdout back into either an
envelope or a coded failure.

The engine prints a JSON envelope on stdout in both directions: the result on
success, and ``{"error": {"code", "message"}}`` on failure. Forwarding the
engine's own ``code`` rather than re-deriving one from the message keeps a single
classification for a failure across the process boundary, so a client can branch
on ``handler_failed`` versus ``capability_not_declared`` without pattern-matching
prose.

Every call here blocks; callers run it through ``asyncio.to_thread`` so the event
loop stays free.
"""

import json
import subprocess
from pathlib import Path

from .config_root import engine_config_root_args
from .pipeline_fn import ExecutableResolutionError, resolve_executable

# Budget for one handler invocation made on behalf of a waiting client. It is
# passed to the engine rather than only enforced here, so a handler that overruns
# is reported with the engine's own `handler_timeout` classification instead of a
# generic subprocess timeout.
DEFAULT_HANDLER_TIMEOUT_SECONDS = 60

# Budget for a watch-driven subscription update. Nobody is waiting on it, and a
# failure leaves the watch un-baselined so the next poll cycle genuinely retries
# the same change, so the budget is deliberately far shorter than the interactive
# one: it bounds how long one hung pack handler, which is untrusted code,
# occupies a worker of the executor reserved for pack-provided work.
WATCH_HANDLER_TIMEOUT_SECONDS = 20

# Slack over the handler budget for process spawn and result transport, so the
# engine's own timeout report wins the race against the subprocess budget here.
_SUBPROCESS_TIMEOUT_MARGIN_SECONDS = 15


class CapabilityInvocationFailure:
    """Sentinel returned when a capability could not be served.

    Mirrors the ``_ReviewInvocationError`` shape already used for the reviewer
    subprocess: a short stable ``code`` and a human-readable ``message``, both
    forwarded straight into the WebSocket error envelope.
    """

    __slots__ = ("code", "message")

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message


def _failure_from_stdout(stdout: str, returncode: int, stderr: str) -> CapabilityInvocationFailure:
    """Recover the engine's own failure classification from its stdout envelope."""
    try:
        payload = json.loads(stdout.strip())
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        error = payload["error"]
        code = error.get("code")
        message = error.get("message")
        if isinstance(code, str) and code and isinstance(message, str) and message:
            return CapabilityInvocationFailure(code, message)
    return CapabilityInvocationFailure(
        "capability_invocation_failed",
        f"Capability handler invocation exited with code {returncode}: {stderr.strip()}",
    )


def invoke_pack_capability(
    workspace_root: Path,
    pack: str,
    capability: str,
    params: dict | None = None,
    *,
    handler_timeout: int = DEFAULT_HANDLER_TIMEOUT_SECONDS,
) -> dict | CapabilityInvocationFailure:
    """Invoke a pack-declared capability handler through the engine CLI.

    Args:
        workspace_root: Root of the workspace the pack is installed in.
        pack: Pack declaring the capability.
        capability: Capability to invoke.
        params: Request parameters forwarded to the handler.
        handler_timeout: Wall-clock budget for the handler itself, enforced by
            the engine and backed by a slightly longer budget on the subprocess.

    Returns:
        The engine's ``{"pack", "capability", "kind", "result"}`` envelope, or a
        :class:`CapabilityInvocationFailure` carrying the engine's own code.
    """
    try:
        executable = resolve_executable()
    except ExecutableResolutionError as exc:
        return CapabilityInvocationFailure("capability_invocation_failed", str(exc))
    command = [
        executable,
        *engine_config_root_args(workspace_root),
        "capability-invoke",
        pack,
        capability,
        "--workspace",
        str(workspace_root),
        "--params",
        json.dumps(params if params is not None else {}),
        "--timeout",
        str(handler_timeout),
    ]
    subprocess_timeout = handler_timeout + _SUBPROCESS_TIMEOUT_MARGIN_SECONDS
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=False,
            timeout=subprocess_timeout,
        )
    except subprocess.TimeoutExpired:
        return CapabilityInvocationFailure(
            "capability_invocation_failed",
            f"Capability {capability!r} of pack {pack!r} exceeded its {subprocess_timeout}s budget",
        )
    except OSError as exc:
        return CapabilityInvocationFailure(
            "capability_invocation_failed",
            f"Failed to invoke the capability handler: {exc}",
        )
    if completed.returncode != 0:
        return _failure_from_stdout(completed.stdout, completed.returncode, completed.stderr)
    try:
        envelope = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        return CapabilityInvocationFailure(
            "capability_invocation_failed",
            f"Capability handler produced non-JSON output: {exc}",
        )
    if not isinstance(envelope, dict) or "result" not in envelope:
        return CapabilityInvocationFailure(
            "capability_invocation_failed",
            "Capability handler produced an envelope without a result",
        )
    return envelope

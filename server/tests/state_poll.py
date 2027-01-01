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
"""Control over the server's background state-change poll loop."""

import asyncio
import contextlib

from artalized_server.api import WebSocketAPI


async def stop_state_poll(api: WebSocketAPI) -> None:
    """Stop the server's own poll loop, so a test sees only the pushes it causes.

    The loop pushes each change once, to every subscriber. A check it runs in the middle
    of a test can use up the push the test waits for, put one in place of the reply to a
    request, repeat an announcement the test's own check is making, or push a node's
    state from before the action under test.

    On a loaded machine the loop can complete a cycle before it is stopped. That cycle
    records the incident baseline, which would make an incident the test records as
    preexisting backlog look new, so the baseline is dropped with the loop.
    """
    api._poll_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await api._poll_task
    api._known_max_incident_id = None

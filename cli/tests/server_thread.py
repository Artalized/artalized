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

"""The thread of a scripted test server, which leaves nothing behind for the next test."""

import asyncio
from collections.abc import Awaitable, Callable

import websockets


def serve_until_stopped(
    loop: asyncio.AbstractEventLoop, start_server: Callable[[], Awaitable[websockets.Server]]
) -> None:
    """Run *loop* with the server until ``loop.stop()``, then end every connection and close it.

    Connections that stay open when the loop is dropped are only cleaned up by the garbage
    collector, in the middle of whichever test runs by then.
    """
    asyncio.set_event_loop(loop)
    try:
        server = loop.run_until_complete(start_server())
        loop.run_forever()
        loop.run_until_complete(_close(server))
    finally:
        asyncio.set_event_loop(None)
        loop.close()


async def _close(server: websockets.Server) -> None:
    for connection in server.handlers:
        connection.transport.abort()
    tasks = asyncio.all_tasks() - {asyncio.current_task()}
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    server.close()
    await server.wait_closed()

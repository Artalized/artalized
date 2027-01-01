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

"""The request lookups and timeouts of `demo/scripts/trigger_and_watch.py`."""

import asyncio
import importlib.util
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "trigger_and_watch.py"
_spec = importlib.util.spec_from_file_location("trigger_and_watch", _SCRIPT)
watcher = importlib.util.module_from_spec(_spec)
sys.modules["trigger_and_watch"] = watcher
_spec.loader.exec_module(watcher)


class _ListingRecorder:
    """Records every request and answers `list_pipelines` with one pipeline."""

    def __init__(self) -> None:
        self.requests: list[dict] = []

    async def call(self, message: dict, *ok_types: str, timeout: float = 10.0) -> dict:
        self.requests.append(message)
        if message["type"] == "list_projects":
            return {"type": "projects_list", "projects": [{"id": "proj", "workspace_path": "/ws"}]}
        return {
            "type": "pipelines_list",
            "pipelines": [
                {
                    "id": "p1",
                    "workspace_path": "/ws",
                    "pipeline_config": "pipelines/deep-audit-target.yaml",
                }
            ],
        }


# REQ-PIPELINE-107 bug-013: an unscoped list of the whole registry outlived the
# response timeout under load, so every lookup by config asks for its name only.
def test_resolving_a_config_asks_only_for_pipelines_of_its_name() -> None:
    connection = _ListingRecorder()

    pipeline_id = asyncio.run(
        watcher.resolve_pipeline_id(connection, pipeline_config="deep-audit-target.yaml")
    )
    project_id = asyncio.run(
        watcher._resolve_project_id_for_pipeline(
            connection, pipeline_id, pipeline_config="deep-audit-target.yaml"
        )
    )

    assert (pipeline_id, project_id) == ("p1", "proj")
    lookups = [message for message in connection.requests if message["type"] == "list_pipelines"]
    assert lookups == [{"type": "list_pipelines", "name": "deep-audit-target"}] * 2


def test_an_unanswered_request_names_what_timed_out() -> None:
    class _SilentSocket:
        async def send(self, _raw: str) -> None:
            return None

        def __aiter__(self):
            return self

        async def __anext__(self) -> str:
            await asyncio.sleep(3600)
            raise StopAsyncIteration

    async def call_unanswered() -> None:
        async with watcher.Connection(_SilentSocket()) as connection:
            await connection.call({"type": "list_pipelines"}, "pipelines_list", timeout=0.05)

    with pytest.raises(TimeoutError, match="'list_pipelines'"):
        asyncio.run(call_unanswered())

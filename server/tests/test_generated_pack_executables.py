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

"""The generated_executables grant is per generated pack and matched exactly."""

import pytest

from artalized_server.capabilities import NO_PACK, PackSandboxCapability
from artalized_server.store import SQLiteStateStore
from tests.test_pack_grant_api import (  # noqa: F401  (the api fixture is consumed by name)
    _connect_authenticated,
    _send_recv,
    api,
)

GENERATED_PACK = "reference-generated"
CAPABILITY = PackSandboxCapability.GENERATED_EXECUTABLES


@pytest.fixture
def store(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield store
    store.close()


class TestExactLookup:
    def test_the_wire_value_is_generated_executables(self):
        assert CAPABILITY.value == "generated_executables"

    def test_an_exact_grant_holds_for_that_pack_only(self, store):
        store.grant_pack_capability(GENERATED_PACK, CAPABILITY)

        assert store.pack_holds_exact_capability(GENERATED_PACK, CAPABILITY)
        assert not store.pack_holds_exact_capability("reference", CAPABILITY)
        assert not store.pack_holds_exact_capability("another-generated", CAPABILITY)

    def test_an_unqualified_row_never_covers_a_pack_for_the_exact_lookup(self, store):
        store.grant_pack_capability(NO_PACK, CAPABILITY)

        assert not store.pack_holds_exact_capability(GENERATED_PACK, CAPABILITY)
        assert not store.pack_holds_exact_capability(NO_PACK, CAPABILITY)


class TestGrantApi:
    async def test_the_server_refuses_an_unqualified_grant(self, api, store):  # noqa: F811
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws, {"type": "pack_grant_add", "capability": "generated_executables"}
            )
            listed = await _send_recv(ws, {"type": "list_pack_grants"})

        assert response["type"] == "error"
        assert response["code"] == "pack_required"
        assert response["field"] == "pack"
        assert listed["grants"] == []

    async def test_the_server_accepts_a_grant_naming_the_pack(self, api):  # noqa: F811
        async with await _connect_authenticated(api) as ws:
            response = await _send_recv(
                ws,
                {
                    "type": "pack_grant_add",
                    "capability": "generated_executables",
                    "pack": GENERATED_PACK,
                },
            )

        assert response["type"] == "pack_grant_added"
        assert response["pack"] == GENERATED_PACK

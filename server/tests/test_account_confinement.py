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

"""Who may connect and sign in, and what a signed-in person who is not the owner may reach."""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import (
    ACCOUNT_VERBS_WITHOUT_PROJECT,
    OWNER_WRITE_VERBS,
    VERB_CAPABILITIES,
    Capability,
)
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.state import Draft
from artalized_server.store import SQLiteStateStore

_WEBSITE = "https://evil.example"
_OWN_WEB_CLIENT = "https://app.example.com"
_PEOPLE = ("owner", "friend", "stranger")
_PIPELINE = "pipeline:\n  id: p\n  nodes: {}\n"


class _Verifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token not in _PEOPLE:
            raise TokenVerificationError("invalid token")
        return VerifiedIdentity(user_sub=f"{id_token}-sub", email=f"{id_token}@example.com")


class _QuotingVerifier(_Verifier):
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token not in _PEOPLE:
            raise TokenVerificationError(f"Wrong token: {id_token}")
        return super().verify(id_token)


@pytest.fixture
async def start_api(tmp_path):
    started = []

    async def start(**options) -> WebSocketAPI:
        store = SQLiteStateStore(db_path=tmp_path / "state.db")
        store.open()
        session_store = SessionStore(tmp_path / "sessions.db")
        session_store.open()
        registry = PipelineRegistry(store)
        api = WebSocketAPI(
            registry,
            store,
            PipelineRunner(registry, pipeline_fn=lambda *args, **kwargs: None),
            ProjectRegistry(store),
            None,
            RunMonitorStore(db_path=tmp_path / "state.db"),
            artalized_root=tmp_path,
            verifier=_Verifier(),
            session_store=session_store,
            owner_subject="owner-sub",
            **options,
        )
        await api.start(host="127.0.0.1", port=0)
        started.append((api, store))
        return api

    yield start
    for api, store in started:
        await api.stop()
        store.close()


def _address(api: WebSocketAPI) -> str:
    return f"ws://127.0.0.1:{api._server.sockets[0].getsockname()[1]}"


async def _ask(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def test_a_website_cannot_open_a_connection(start_api):
    api = await start_api()
    with pytest.raises(websockets.InvalidStatus) as refusal:
        await websockets.connect(_address(api), origin=_WEBSITE)
    assert refusal.value.response.status_code == 403


async def test_a_listed_website_connects_but_has_to_sign_in(start_api):
    api = await start_api(allowed_origins=[_OWN_WEB_CLIENT])
    async with websockets.connect(_address(api), origin=_OWN_WEB_CLIENT) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "auth", "id_token": "owner"}))["type"] == "auth_ok"


async def test_the_log_says_why_a_sign_in_was_refused_without_the_token(start_api, caplog):
    api = await start_api(trust_loopback=False)
    api._verifier = _QuotingVerifier()
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", "id_token": "secret-token"}))[
            "type"
        ] == "auth_error"
        assert (await _ask(ws, {"type": "auth", "id_token": "stranger"}))["type"] == "auth_error"
    refusals = [record.getMessage() for record in caplog.records if "refused a" in record.msg]
    assert "Wrong token: <token>" in refusals[0]
    assert "stranger@example.com" in refusals[1]
    assert "secret-token" not in caplog.text


async def test_a_program_of_the_operator_is_the_owner_without_signing_in(start_api):
    api = await start_api()
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_ok"
        assert (await _ask(ws, {"type": "config_show"}))["type"] != "error"


@pytest.mark.parametrize("no_auth", [False, True])
async def test_a_process_that_is_not_the_operators_gets_nothing(start_api, monkeypatch, no_auth):
    monkeypatch.setattr("artalized_server.api.is_operator_process", lambda client, server: False)
    api = await start_api(no_auth=no_auth)
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "resume"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "list_projects"}))["type"] != "projects_list"


_PASSED_ON = [
    {"X-Forwarded-For": "203.0.113.7"},
    {"CF-Connecting-IP": "203.0.113.7"},
    {"Tailscale-User-Login": "someone@example.com"},
    {"Host": "artalized.example.com"},
]


async def _connect_as_proxied(api: WebSocketAPI, headers: dict[str, str]):
    """Connect the way a tunnel program on this computer passes a visitor on."""
    host = headers.get("Host", "localhost")
    others = {name: value for name, value in headers.items() if name != "Host"}
    port = api._server.sockets[0].getsockname()[1]
    return await websockets.connect(
        f"ws://{host}:{port}", host="127.0.0.1", port=port, additional_headers=others, proxy=None
    )


@pytest.mark.parametrize("no_auth", [False, True])
@pytest.mark.parametrize("headers", _PASSED_ON, ids=lambda headers: next(iter(headers)))
async def test_a_visitor_through_a_proxy_gets_nothing_without_signing_in(
    start_api, headers, no_auth
):
    api = await start_api(no_auth=no_auth)
    async with await _connect_as_proxied(api, headers) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "resume"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "auth", "id_token": "stranger"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "list_projects"}))["type"] != "projects_list"


@pytest.mark.parametrize("headers", [{}, *_PASSED_ON], ids=lambda headers: next(iter(headers), "-"))
async def test_remote_access_refuses_to_let_anyone_in_without_signing_in(start_api, headers):
    api = await start_api(trust_loopback=False)
    async with await _connect_as_proxied(api, headers) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "auth", "id_token": "stranger"}))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "list_projects"}))["type"] != "projects_list"


async def test_a_listed_account_through_a_proxy_registers_nothing(start_api, tmp_path):
    api = await start_api(allowed_accounts=frozenset({"friend@example.com"}))
    async with await _connect_as_proxied(api, _PASSED_ON[0]) as ws:
        assert (await _ask(ws, {"type": "auth", "id_token": "friend"}))["type"] == "auth_ok"
        add = {"type": "add_project", "name": "new", "workspace_path": str(tmp_path / "new")}
        assert (await _ask(ws, add))["code"] == "not_authorized"


@pytest.mark.parametrize(
    ("allowed_accounts", "admitted"),
    [
        (None, {"owner"}),
        (frozenset(), {"owner"}),
        (frozenset({"friend@example.com"}), {"owner", "friend"}),
    ],
)
async def test_only_the_owner_and_listed_accounts_sign_in_remotely(
    start_api, allowed_accounts, admitted
):
    api = await start_api(trust_loopback=False, allowed_accounts=allowed_accounts)
    signed_in = set()
    for person in _PEOPLE:
        async with websockets.connect(_address(api)) as ws:
            if (await _ask(ws, {"type": "auth", "id_token": person}))["type"] == "auth_ok":
                signed_in.add(person)
    assert signed_in == admitted


async def test_a_removed_account_cannot_resume_its_session(start_api):
    listed = await start_api(
        trust_loopback=False, allowed_accounts=frozenset({"friend@example.com"})
    )
    async with websockets.connect(_address(listed)) as ws:
        token = (await _ask(ws, {"type": "auth", "id_token": "friend"}))["session_token"]
    unlisted = await start_api(trust_loopback=False, allowed_accounts=frozenset())
    resume = {"type": "resume", "session_token": token}
    async with websockets.connect(_address(listed)) as ws:
        assert (await _ask(ws, resume))["type"] == "auth_ok"
    async with websockets.connect(_address(unlisted)) as ws:
        assert (await _ask(ws, resume))["type"] == "auth_error"


@pytest.fixture
async def friend(start_api, tmp_path):
    """A listed account on a server with one open and one closed project."""
    api = await start_api(trust_loopback=False, allowed_accounts=frozenset({"friend@example.com"}))
    projects = {}
    for name in ("open", "closed", "unregistered"):
        folder = tmp_path / name
        folder.mkdir()
        (folder / "pipeline.yaml").write_text(_PIPELINE)
        if name != "unregistered":
            projects[name] = api._project_registry.register(name, str(folder))
    api._store.add_allowlist_entry(projects["closed"].id, "somebody.else@example.com")
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", "id_token": "friend"}))["type"] == "auth_ok"
        yield ws, projects, tmp_path


def _read(folder: Path) -> dict:
    return {
        "type": "pipeline.read",
        "workspace": str(folder),
        "pipeline_config": "pipeline.yaml",
    }


async def test_a_person_reads_only_the_projects_they_may_see(friend):
    ws, _, root = friend
    assert (await _ask(ws, _read(root / "open")))["type"] != "error"
    for folder in (root / "closed", root / "unregistered", root, Path("/")):
        assert (await _ask(ws, _read(folder)))["code"] == "not_authorized"


@pytest.mark.parametrize("folder", ["open", "closed", "unregistered"])
async def test_only_the_owner_changes_files(friend, folder):
    ws, _, root = friend
    write = {**_read(root / folder), "type": "pipeline.write", "yaml": _PIPELINE + "# changed\n"}
    assert (await _ask(ws, write))["code"] == "not_authorized"
    assert (root / folder / "pipeline.yaml").read_text() == _PIPELINE


async def test_requests_about_a_closed_project_are_refused(friend):
    ws, projects, _ = friend
    closed = projects["closed"].id
    for verb in ("runs.list", "workspace.browse", "incidents.list", "node_history.list"):
        answer = await _ask(ws, {"type": verb, "project_id": closed})
        assert answer["code"] == "not_authorized", verb
    assert (await _ask(ws, {"type": "incidents.list"}))["code"] == "not_authorized"
    assert (await _ask(ws, {"type": "admin_restart"}))["code"] == "not_authorized"
    repair = {"type": "repair_project_config", "workspace_path": "/tmp"}
    assert (await _ask(ws, repair))["type"] == "error"


async def _owned_project(api: WebSocketAPI, folder: Path, owner_id: str | None):
    """A project that *owner_id* registered, with a step that has a saved draft."""
    folder.mkdir()
    project = api._project_registry.register(folder.name, str(folder), owner_id=owner_id)
    pipeline = api._registry.register(str(folder), "pipeline.yaml")
    node_run = f"node-run-{folder.name}"
    connection = api._store._require_open()
    connection.execute("PRAGMA foreign_keys = OFF")
    connection.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES ('run', ?, 'branch', 1, 'api', 'snapshot', 'running', '2026-12-29T00:00:00Z')",
        (pipeline.id,),
    )
    connection.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, 'run', 'gate', 'hitl_needed', '2026-12-29T00:00:00Z')",
        (node_run,),
    )
    connection.commit()
    draft = {"type": "variables", "variables": {"answer": "private"}}
    api._store.save_draft(Draft.from_wire(node_run, pipeline.id, draft))
    return project, {"type": "node_run.draft.get", "node_run_id": node_run}


async def _can_modify(ws, project) -> bool:
    listed = (await _ask(ws, {"type": "list_projects"}))["projects"]
    return next(entry["can_modify"] for entry in listed if entry["id"] == project.id)


@pytest.mark.parametrize("sign_in", [{}, {"id_token": "owner"}, {"id_token": "friend"}])
@pytest.mark.parametrize("registered_by", ["local-owner", "owner-sub", "friend-sub", None])
async def test_the_operator_owns_every_project_however_they_signed_in(
    start_api, tmp_path, sign_in, registered_by
):
    api = await start_api()
    project, read_draft = await _owned_project(api, tmp_path / "mine", registered_by)
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", **sign_in}))["type"] == "auth_ok"
        assert await _can_modify(ws, project) is True
        assert (await _ask(ws, read_draft))["type"] == "node_run.draft"


async def test_the_remote_owner_owns_a_project_registered_on_the_computer(start_api, tmp_path):
    api = await start_api(trust_loopback=False)
    project, read_draft = await _owned_project(api, tmp_path / "mine", "local-owner")
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", "id_token": "owner"}))["type"] == "auth_ok"
        assert await _can_modify(ws, project) is True
        assert (await _ask(ws, read_draft))["type"] == "node_run.draft"


@pytest.mark.parametrize("registered_by", ["local-owner", "owner-sub", None])
async def test_another_account_gets_no_ownership(start_api, tmp_path, registered_by):
    api = await start_api(trust_loopback=False, allowed_accounts=frozenset({"friend@example.com"}))
    project, read_draft = await _owned_project(api, tmp_path / "mine", registered_by)
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", "id_token": "friend"}))["type"] == "auth_ok"
        assert await _can_modify(ws, project) is False
        assert (await _ask(ws, read_draft))["code"] == "forbidden"
        rename = {"type": "rename_project", "project_id": project.id, "name": "taken"}
        assert (await _ask(ws, rename))["code"] == "not_authorized"


async def test_a_sandboxed_step_gets_no_ownership(start_api, tmp_path, monkeypatch):
    monkeypatch.setattr("artalized_server.api.is_operator_process", lambda client, server: False)
    api = await start_api(allowed_accounts=frozenset({"friend@example.com"}))
    project, read_draft = await _owned_project(api, tmp_path / "mine", "local-owner")
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth"}))["type"] == "auth_error"
        assert (await _ask(ws, read_draft))["type"] == "auth_error"
        assert (await _ask(ws, {"type": "auth", "id_token": "friend"}))["type"] == "auth_ok"
        assert await _can_modify(ws, project) is False
        assert (await _ask(ws, read_draft))["code"] == "forbidden"


async def test_an_add_on_on_this_computer_owns_no_project(start_api, tmp_path):
    api = await start_api()
    project, read_draft = await _owned_project(api, tmp_path / "mine", "local-owner")
    api._store.register_addon_identity("atlas", "Atlas")
    api._store.grant_addon_capability("atlas", Capability.READ, "*")
    token = api._store.issue_addon_credential("atlas")
    async with websockets.connect(_address(api)) as ws:
        assert (await _ask(ws, {"type": "auth", "addon_token": token}))["principal"] == "addon"
        assert await _can_modify(ws, project) is False
        assert (await _ask(ws, read_draft))["code"] == "forbidden"


def test_the_account_rules_name_existing_verbs():
    writes = {verb for verb, need in VERB_CAPABILITIES.items() if need is Capability.WRITE}
    assert writes >= OWNER_WRITE_VERBS
    assert set(VERB_CAPABILITIES) >= ACCOUNT_VERBS_WITHOUT_PROJECT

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

"""Publisher signature verification at `addon_register` (REQ-SECURITY-005).

Drives the real `addon_register` verb over a WebSocket connection: a manifest
carrying `publisher_signature` is refused, or accepted, according to the
server's own `.artalized/trusted-publishers.json` anchor -- with a refusal
storing nothing and issuing no credential.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.publisher_signing import (
    addon_statement,
    generate_keypair,
    sign_statement,
)
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ADDON = "atlas@addons.example"


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
            return VerifiedIdentity(user_sub="user-sub", email="user@example.com")
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


async def _build_api(tmp_path: Path) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    api = WebSocketAPI(
        registry,
        store,
        PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None),
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=session_store,
    )
    await api.start(host="127.0.0.1", port=0)
    return api


def _write_trust_file(artalized_root: Path, data: dict) -> None:
    trust_dir = artalized_root / ".artalized"
    trust_dir.mkdir(parents=True, exist_ok=True)
    (trust_dir / "trusted-publishers.json").write_text(json.dumps(data))


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_authenticated(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok"
    return ws


def _minimal_manifest(identity: str) -> dict:
    return {
        "manifest_version": 1,
        "addon": identity,
        "name": "Branch Atlas",
        "version": "1.0.0",
        "api_major": 1,
        "capabilities": [],
    }


def _signed_manifest(identity: str, publisher_id: str, private_key: str) -> dict:
    manifest = _minimal_manifest(identity)
    statement = addon_statement(publisher_id, identity, manifest)
    signature = sign_statement(private_key, statement)
    manifest["publisher_signature"] = {"publisher": publisher_id, "signature": signature}
    return manifest


@pytest.fixture
def keypair():
    return generate_keypair()


@pytest.fixture
async def api(tmp_path):
    api = await _build_api(tmp_path)
    yield api
    await api.stop()


class TestSignedRegistration:
    async def test_signed_manifest_from_trusted_publisher_registers_verified(
        self, api, tmp_path, keypair
    ) -> None:
        private_key, public_key = keypair
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )
        manifest = _signed_manifest(ADDON, "acme", private_key)

        ws = await _connect_authenticated(api)
        registered = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert registered["type"] == "addon_registered"
        assert registered["publisher"] == {
            "status": "verified",
            "id": "acme",
            "name": "Acme Apps",
        }

        listed = await _send_recv(ws, {"type": "list_addons"})
        entry = next(a for a in listed["addons"] if a["identity"] == ADDON)
        assert entry["publisher"] == {
            "status": "verified",
            "id": "acme",
            "name": "Acme Apps",
        }

    async def test_bad_signature_refused_nothing_stored(self, api, tmp_path, keypair) -> None:
        private_key, public_key = keypair
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )
        manifest = _signed_manifest(ADDON, "acme", private_key)
        manifest["publisher_signature"]["signature"] = _flip_signature_byte(
            manifest["publisher_signature"]["signature"]
        )

        ws = await _connect_authenticated(api)
        response = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert response["type"] == "error"
        assert response["code"] == "signature_invalid"
        assert response["field"] == "publisher_signature"

        listed = await _send_recv(ws, {"type": "list_addons"})
        assert listed["addons"] == []

    async def test_untrusted_publisher_refused_nothing_stored(self, api, tmp_path, keypair) -> None:
        private_key, _ = keypair
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": False, "publishers": {}})
        manifest = _signed_manifest(ADDON, "acme", private_key)

        ws = await _connect_authenticated(api)
        response = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert response["type"] == "error"
        assert response["code"] == "publisher_not_trusted"

        listed = await _send_recv(ws, {"type": "list_addons"})
        assert listed["addons"] == []

    async def test_tampered_manifest_capability_refused(self, api, tmp_path, keypair) -> None:
        private_key, public_key = keypair
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )
        manifest = _signed_manifest(ADDON, "acme", private_key)
        # Tamper with the signed content after signing: the capability list
        # changes, so the manifest's canonical digest no longer matches what
        # was signed.
        manifest["capabilities"] = [{"capability": "write", "scope": "*"}]

        ws = await _connect_authenticated(api)
        response = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert response["type"] == "error"
        assert response["code"] == "signature_invalid"

        listed = await _send_recv(ws, {"type": "list_addons"})
        assert listed["addons"] == []

    async def test_unsigned_registers_as_unsigned_when_signatures_not_required(
        self, api, tmp_path
    ) -> None:
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": False, "publishers": {}})
        manifest = _minimal_manifest(ADDON)

        ws = await _connect_authenticated(api)
        registered = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert registered["type"] == "addon_registered"
        assert registered["publisher"] == {"status": "unsigned"}

    async def test_unsigned_refused_when_signatures_required(self, api, tmp_path) -> None:
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": True, "publishers": {}})
        manifest = _minimal_manifest(ADDON)

        ws = await _connect_authenticated(api)
        response = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert response["type"] == "error"
        assert response["code"] == "signature_missing"

        listed = await _send_recv(ws, {"type": "list_addons"})
        assert listed["addons"] == []

    async def test_registration_with_no_manifest_refused_when_signatures_required(
        self, api, tmp_path
    ) -> None:
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": True, "publishers": {}})

        ws = await _connect_authenticated(api)
        response = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert response["type"] == "error"
        assert response["code"] == "signature_missing"


def _flip_signature_byte(signature_b64: str) -> str:
    import base64

    raw = bytearray(base64.b64decode(signature_b64, validate=True))
    raw[0] ^= 0xFF
    return base64.b64encode(bytes(raw)).decode("ascii")


class TestReRegistrationWithoutManifest:
    """Re-registering without a manifest preserves the verified publisher too.

    Regression coverage for REQ-SECURITY-005 bug-002: `register_addon_identity`
    already preserves the *stored manifest* on a manifest-less re-registration
    (its `COALESCE`), but `_handle_addon_register` used to verify only the
    submitted manifest -- so re-registering with none re-verified `None` and
    overwrote a previously verified publisher with "unsigned", refusing the
    same re-registration outright once `require_signatures` was turned on.
    """

    async def test_credential_rotation_without_manifest_keeps_verified_publisher(
        self, api, tmp_path, keypair
    ) -> None:
        private_key, public_key = keypair
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )
        manifest = _signed_manifest(ADDON, "acme", private_key)

        ws = await _connect_authenticated(api)
        registered = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert registered["type"] == "addon_registered"
        first_credential = registered["credential"]

        # Administrative credential rotation: re-register with no manifest at
        # all. This must rotate the credential without downgrading the
        # publisher status the original, still-stored manifest verified.
        rotated = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert rotated["type"] == "addon_registered"
        assert rotated["publisher"] == {
            "status": "verified",
            "id": "acme",
            "name": "Acme Apps",
        }
        assert rotated["manifest"] == manifest
        assert rotated["credential"] != first_credential

        listed = await _send_recv(ws, {"type": "list_addons"})
        entry = next(a for a in listed["addons"] if a["identity"] == ADDON)
        assert entry["publisher"] == {
            "status": "verified",
            "id": "acme",
            "name": "Acme Apps",
        }

    async def test_credential_rotation_without_manifest_still_verified_once_signatures_required(
        self, api, tmp_path, keypair
    ) -> None:
        private_key, public_key = keypair
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )
        manifest = _signed_manifest(ADDON, "acme", private_key)

        ws = await _connect_authenticated(api)
        registered = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert registered["type"] == "addon_registered"

        # The workspace now requires signatures on every registration. The
        # add-on's stored manifest still carries a valid one, so a
        # manifest-less credential rotation must not be refused.
        _write_trust_file(
            tmp_path,
            {
                "version": 1,
                "require_signatures": True,
                "publishers": {"acme": {"name": "Acme Apps", "public_key": public_key}},
            },
        )

        rotated = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert rotated["type"] == "addon_registered"
        assert rotated["publisher"] == {
            "status": "verified",
            "id": "acme",
            "name": "Acme Apps",
        }

    async def test_credential_rotation_without_manifest_or_prior_manifest_refused_when_signatures_required(
        self, api, tmp_path
    ) -> None:
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": False, "publishers": {}})
        manifest = _minimal_manifest(ADDON)

        ws = await _connect_authenticated(api)
        registered = await _send_recv(
            ws, {"type": "addon_register", "identity": ADDON, "manifest": manifest}
        )
        assert registered["type"] == "addon_registered"
        assert registered["publisher"] == {"status": "unsigned"}

        # There is no stored signature to fall back to (the add-on never
        # submitted one), so once signatures are required a manifest-less
        # re-registration is refused exactly like a fresh unsigned one.
        _write_trust_file(tmp_path, {"version": 1, "require_signatures": True, "publishers": {}})

        response = await _send_recv(ws, {"type": "addon_register", "identity": ADDON})
        assert response["type"] == "error"
        assert response["code"] == "signature_missing"

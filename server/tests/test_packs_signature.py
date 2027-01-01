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

"""Pack listing's `signature` projection (REQ-SECURITY-005 AC-004)."""

import json
from pathlib import Path

from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.packs import list_installed_packs, list_resolvable_packs


def _write_manifest(packs_dir: Path, name: str) -> None:
    pack_dir = packs_dir / name
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(json.dumps({"name": name}))


def _write_install_index(workspace_root: Path, entries: dict) -> None:
    artalized_dir = workspace_root / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "pack-installs.json").write_text(json.dumps({"version": 1, "packs": entries}))


def _signature_for(packs: list[dict], name: str) -> dict:
    return next(entry["signature"] for entry in packs if entry["name"] == name)


class TestListInstalledPacksSignature:
    def test_fetched_pack_with_recorded_publisher_is_verified(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_manifest(workspace / ".artalized" / "packs-fetched", "signed-pack")
        _write_install_index(
            workspace,
            {
                "signed-pack": {
                    "version": "1.0.0",
                    "source": "sha256:" + "a" * 64,
                    "publisher": {"id": "acme", "name": "Acme"},
                }
            },
        )

        signature = _signature_for(list_installed_packs(workspace), "signed-pack")
        assert signature == {
            "status": "verified",
            "publisher_id": "acme",
            "publisher_name": "Acme",
        }

    def test_fetched_pack_without_recorded_publisher_is_unsigned(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_manifest(workspace / ".artalized" / "packs-fetched", "plain-pack")

        signature = _signature_for(list_installed_packs(workspace), "plain-pack")
        assert signature == {"status": "unsigned"}

    def test_authored_pack_is_always_unsigned(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_manifest(workspace / ".artalized" / "packs", "authored-pack")
        _write_install_index(
            workspace,
            {
                "authored-pack": {
                    "version": "1.0.0",
                    "source": "sha256:" + "b" * 64,
                    "publisher": {"id": "acme", "name": "Acme"},
                }
            },
        )

        signature = _signature_for(list_installed_packs(workspace), "authored-pack")
        assert signature == {"status": "unsigned"}

    def test_vendored_pack_is_unsigned_even_with_a_stale_install_record(
        self, tmp_path: Path
    ) -> None:
        workspace = tmp_path / "ws"
        _write_manifest(workspace / ".artalized" / "packs", "vendored-pack")
        artalized_dir = workspace / ".artalized"
        (artalized_dir / "pack-vendored.json").write_text(
            json.dumps({"packs": {"vendored-pack": {}}})
        )
        _write_install_index(
            workspace,
            {
                "vendored-pack": {
                    "version": "1.0.0",
                    "source": "sha256:" + "c" * 64,
                    "publisher": {"id": "acme", "name": "Acme"},
                }
            },
        )

        signature = _signature_for(list_installed_packs(workspace), "vendored-pack")
        assert signature == {"status": "unsigned"}

    def test_damaged_install_index_reads_as_unsigned_not_an_error(self, tmp_path: Path) -> None:
        workspace = tmp_path / "ws"
        _write_manifest(workspace / ".artalized" / "packs-fetched", "some-pack")
        (workspace / ".artalized" / "pack-installs.json").write_text("not json")

        signature = _signature_for(list_installed_packs(workspace), "some-pack")
        assert signature == {"status": "unsigned"}


class TestListResolvablePacksSignature:
    def test_first_party_pack_is_a_distinct_display_state(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        platform_packs = tmp_path / "platform-packs"
        _write_manifest(platform_packs, "reference")
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform_packs))

        workspace = tmp_path / "ws"
        workspace.mkdir()

        signature = _signature_for(list_resolvable_packs(workspace), "reference")
        assert signature == {"status": "first_party"}

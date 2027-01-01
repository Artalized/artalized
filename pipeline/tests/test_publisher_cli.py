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

"""Publisher CLI tooling: `publisher-keygen`, `sign-pack`, `sign-addon` (REQ-SECURITY-005)."""

import base64
import json
import stat
from pathlib import Path

import pytest

from artalized_pipeline.cli import main
from artalized_pipeline.publisher_signing import (
    PublisherSignature,
    TrustedPublisher,
    TrustPolicy,
    addon_statement,
    verify,
)
from tests.test_pack_sources import make_pack_dir, make_pack_tarball


def _run(monkeypatch, capsys, argv: list[str]) -> str:
    monkeypatch.setattr("sys.argv", ["artalized"] + argv)
    main()
    return capsys.readouterr().out


class TestPublisherKeygen:
    def test_writes_private_key_with_restrictive_permissions(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        key_path = tmp_path / "publisher.key"
        out = _run(monkeypatch, capsys, ["publisher-keygen", "--out", str(key_path)])

        assert key_path.is_file()
        mode = stat.S_IMODE(key_path.stat().st_mode)
        assert mode == 0o600
        assert "Public key: ed25519:" in out
        assert "trusted-publishers.json" in out

    def test_refuses_to_overwrite_existing_key(self, tmp_path: Path, monkeypatch, capsys) -> None:
        key_path = tmp_path / "publisher.key"
        key_path.write_text("existing")

        monkeypatch.setattr("sys.argv", ["artalized", "publisher-keygen", "--out", str(key_path)])
        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert key_path.read_text() == "existing"
        assert "already exists" in capsys.readouterr().err


class TestSignPack:
    def test_sign_pack_output_installs_through_install_packs(
        self, tmp_path: Path, monkeypatch, capsys, local_artifact_origins
    ) -> None:
        key_path = tmp_path / "publisher.key"
        keygen_out = _run(monkeypatch, capsys, ["publisher-keygen", "--out", str(key_path)])
        public_key_line = next(
            line for line in keygen_out.splitlines() if line.startswith("Public key: ")
        )
        public_key = public_key_line.removeprefix("Public key: ")

        pack_name = "signed-pack"
        pack_dir = make_pack_dir(tmp_path / "authored", pack_name, ">=0.1.0", "1.0.0")
        archive = tmp_path / "published" / f"{pack_name}.tar.gz"
        archive.parent.mkdir(parents=True, exist_ok=True)
        digest = make_pack_tarball(pack_dir, archive)
        url = archive.as_uri()

        sign_out = _run(
            monkeypatch,
            capsys,
            [
                "sign-pack",
                "--key",
                str(key_path),
                "--publisher",
                "acme",
                "--name",
                pack_name,
                "--origin",
                url,
                "--sha256",
                digest,
            ],
        )
        entry = json.loads(sign_out)
        assert entry["publisher"] == "acme"
        assert entry["origin"] == url
        assert entry["sha256"] == digest
        assert "signature" in entry

        workspace = tmp_path / "ws"
        workspace.mkdir()
        (workspace / ".artalized").mkdir()
        (workspace / ".artalized" / "dependencies.json").write_text(json.dumps({"packs": [entry]}))
        (workspace / ".artalized" / "trusted-publishers.json").write_text(
            json.dumps(
                {
                    "version": 1,
                    "require_signatures": False,
                    "publishers": {"acme": {"name": "Acme", "public_key": public_key}},
                }
            )
        )

        artalized_root = tmp_path / "repo"
        (artalized_root / "packs").mkdir(parents=True)

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
            ],
        )
        main()
        install_out = capsys.readouterr().out
        assert "verified" in install_out
        assert (workspace / ".artalized" / "packs-fetched" / pack_name).is_dir()

    def test_sign_pack_rejects_malformed_origin(self, tmp_path: Path, monkeypatch, capsys) -> None:
        key_path = tmp_path / "publisher.key"
        _run(monkeypatch, capsys, ["publisher-keygen", "--out", str(key_path)])

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "sign-pack",
                "--key",
                str(key_path),
                "--publisher",
                "acme",
                "--name",
                "broken",
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()

        assert exc_info.value.code == 1
        assert "names no origin" in capsys.readouterr().err


class TestSignPackRefusesAGeneratedPack:
    def test_sign_pack_refuses_a_pack_an_extension_generates(
        self, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        platform_packs = Path(__file__).resolve().parents[2] / "packs"
        monkeypatch.setenv("ARTALIZED_PACK_SOURCE", str(platform_packs))
        workspace = tmp_path / "workspace"
        (workspace / ".artalized").mkdir(parents=True)
        (workspace / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": ["reference"]})
        )
        key_path = tmp_path / "publisher.key"
        _run(monkeypatch, capsys, ["publisher-keygen", "--out", str(key_path)])

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "sign-pack",
                "--key",
                str(key_path),
                "--publisher",
                "acme",
                "--name",
                "reference-generated",
                "--workspace",
                str(workspace),
                "--origin",
                "https://example.test/pack.tar.gz",
                "--sha256",
                "0" * 64,
            ],
        )
        with pytest.raises(SystemExit) as exc_info:
            main()

        error = capsys.readouterr().err
        assert exc_info.value.code == 1
        assert "generated by extension 'reference'" in error
        assert "generator inputs" in error


class TestSignAddon:
    def test_sign_addon_output_verifies(self, tmp_path: Path, monkeypatch, capsys) -> None:
        key_path = tmp_path / "publisher.key"
        keygen_out = _run(monkeypatch, capsys, ["publisher-keygen", "--out", str(key_path)])
        public_key_line = next(
            line for line in keygen_out.splitlines() if line.startswith("Public key: ")
        )
        public_key = public_key_line.removeprefix("Public key: ")

        manifest_path = tmp_path / "manifest.json"
        manifest = {"addon": "sample-addon", "version": "1.0.0"}
        manifest_path.write_text(json.dumps(manifest))

        out_path = tmp_path / "signed-manifest.json"
        _run(
            monkeypatch,
            capsys,
            [
                "sign-addon",
                "--key",
                str(key_path),
                "--publisher",
                "acme",
                "--manifest",
                str(manifest_path),
                "--out",
                str(out_path),
            ],
        )

        signed_manifest = json.loads(out_path.read_text())
        signature_block = signed_manifest.pop("publisher_signature")
        assert signature_block["publisher"] == "acme"

        policy = TrustPolicy(
            require_signatures=False,
            publishers={
                "acme": TrustedPublisher(
                    publisher_id="acme",
                    name="Acme",
                    public_key=base64.b64decode(public_key.removeprefix("ed25519:")),
                )
            },
        )

        outcome = verify(
            "addon",
            "sample-addon",
            PublisherSignature(publisher="acme", signature=signature_block["signature"]),
            lambda: addon_statement("acme", "sample-addon", signed_manifest),
            policy,
        )
        assert outcome.status == "verified"
        assert outcome.publisher_id == "acme"

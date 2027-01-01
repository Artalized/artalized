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

"""Publisher signature enforcement at `install-packs`, before any fetch (REQ-SECURITY-005).

Drives the real `install-packs` CLI entry point end to end: a declaration
carrying a `publisher`/`signature` pair is refused, or accepted, according to
the consuming workspace's `.artalized/trusted-publishers.json` -- and a
refusal happens before `fetch_pack` is ever called.
"""

import base64
import json
import shutil
from pathlib import Path

import pytest

from artalized_pipeline import pack_sources
from artalized_pipeline.cli import main
from artalized_pipeline.publisher_signing import (
    generate_keypair,
    pack_statement,
    sign_statement,
)
from tests.test_pack_sources import make_git_pack_repo, make_pack_dir, make_pack_tarball


def _make_workspace(workspace: Path) -> None:
    (workspace / ".artalized").mkdir(parents=True)


def _make_platform_pack(artalized_root: Path, name: str) -> None:
    pack_dir = artalized_root / "packs" / name
    pack_dir.mkdir(parents=True)
    manifest = {"name": name, "supported_artalized_version": "0.1.0"}
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def _publish_artifact(tmp_path: Path, pack_name: str) -> tuple[str, str]:
    pack_dir = make_pack_dir(tmp_path / "authored", pack_name)
    archive = tmp_path / "published" / f"{pack_name}.tar.gz"
    archive.parent.mkdir(parents=True, exist_ok=True)
    digest = make_pack_tarball(pack_dir, archive)
    return archive.as_uri(), digest


def _write_trust_file(artalized_dir: Path, data: dict) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "trusted-publishers.json").write_text(json.dumps(data))


def _write_deps(artalized_dir: Path, packs: list) -> None:
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "dependencies.json").write_text(json.dumps({"packs": packs}))


def _signed_entry(
    pack_name: str, url: str, digest: str, publisher_id: str, private_key: str
) -> dict:
    statement = pack_statement(publisher_id, pack_name, url, f"sha256:{digest}")
    signature = sign_statement(private_key, statement)
    return {
        "name": pack_name,
        "origin": url,
        "sha256": digest,
        "publisher": publisher_id,
        "signature": signature,
    }


def _flip_signature_byte(signature_b64: str) -> str:
    """Corrupt a signature's content while keeping it well-formed base64/length.

    Flips one bit inside the decoded 64-byte signature and re-encodes, so the
    result still parses as a signature (same length, valid base64) but fails
    Ed25519 verification -- as opposed to breaking the base64 padding, which
    would be refused earlier at declaration-parse time as a format error.
    """
    raw = bytearray(base64.b64decode(signature_b64, validate=True))
    raw[0] ^= 0xFF
    return base64.b64encode(bytes(raw)).decode("ascii")


@pytest.fixture
def keypair():
    private_key, public_key = generate_keypair()
    return private_key, public_key


class TestSignedInstallAccepted:
    def test_signed_artifact_from_trusted_publisher_installs(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert (workspace / ".artalized" / "packs-fetched" / "branch-ops").is_dir()
        out = capsys.readouterr().out
        assert "publisher: Acme Packs (acme), signature verified" in out
        installs = json.loads((workspace / ".artalized" / "pack-installs.json").read_text())
        assert installs["packs"]["branch-ops"]["publisher"] == {
            "id": "acme",
            "name": "Acme Packs",
        }


class TestSignedGitInstallAccepted:
    def test_signed_git_origin_from_trusted_publisher_installs(
        self, local_git_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        if shutil.which("git") is None:
            pytest.skip("requires the git CLI")
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        repo, commit = make_git_pack_repo(tmp_path, "branch-ops")
        statement = pack_statement("acme", "branch-ops", str(repo), f"git:{commit}")
        signature = sign_statement(private_key, statement)
        entry = {
            "name": "branch-ops",
            "git": str(repo),
            "ref": commit,
            "publisher": "acme",
            "signature": signature,
        }
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert (workspace / ".artalized" / "packs-fetched" / "branch-ops").is_dir()
        out = capsys.readouterr().out
        assert "publisher: Acme Packs (acme), signature verified" in out


class TestSignedInstallRefused:
    def _setup(self, tmp_path, keypair, tamper=None):
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        if tamper is not None:
            tamper(entry)
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        return workspace, artalized_root

    def _run_and_expect_refusal(
        self, workspace, artalized_root, monkeypatch, capsys, monkeypatch_fetch
    ):
        fetch_calls = []
        original_fetch_pack = pack_sources.fetch_pack

        def _spy_fetch_pack(*args, **kwargs):
            fetch_calls.append(args)
            return original_fetch_pack(*args, **kwargs)

        monkeypatch_fetch.setattr(pack_sources, "fetch_pack", _spy_fetch_pack)

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert fetch_calls == []
        assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()
        return capsys.readouterr().err

    def test_bad_signature_refused_before_fetch(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        def _corrupt(entry):
            entry["signature"] = _flip_signature_byte(entry["signature"])

        workspace, artalized_root = self._setup(tmp_path, keypair, tamper=_corrupt)
        err = self._run_and_expect_refusal(
            workspace, artalized_root, monkeypatch, capsys, monkeypatch
        )
        assert "branch-ops" in err
        assert "acme" in err
        assert "signature_invalid" in err or "does not verify" in err

    def test_untrusted_publisher_refused_before_fetch(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        def _rename(entry):
            entry["publisher"] = "someone-else"

        workspace, artalized_root = self._setup(tmp_path, keypair, tamper=_rename)
        err = self._run_and_expect_refusal(
            workspace, artalized_root, monkeypatch, capsys, monkeypatch
        )
        assert "someone-else" in err
        assert "not trusted" in err

    def test_signature_for_a_different_pack_refused_before_fetch(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        # Sign a statement for a *different* pack name than the one declared.
        statement = pack_statement("acme", "some-other-pack", url, f"sha256:{digest}")
        signature = sign_statement(private_key, statement)
        entry = {
            "name": "branch-ops",
            "origin": url,
            "sha256": digest,
            "publisher": "acme",
            "signature": signature,
        }
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        err = self._run_and_expect_refusal(
            workspace, artalized_root, monkeypatch, capsys, monkeypatch
        )
        assert "branch-ops" in err


class TestWorkspacePolicy:
    def test_unsigned_declaration_installs_when_signatures_not_required(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        _write_deps(
            workspace / ".artalized", [{"name": "branch-ops", "origin": url, "sha256": digest}]
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert (workspace / ".artalized" / "packs-fetched" / "branch-ops").is_dir()
        out = capsys.readouterr().out
        assert "publisher: unsigned (no signature)" in out

    def test_unsigned_declaration_refused_when_signatures_required(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        _write_deps(
            workspace / ".artalized", [{"name": "branch-ops", "origin": url, "sha256": digest}]
        )
        _write_trust_file(
            workspace / ".artalized", {"version": 1, "require_signatures": True, "publishers": {}}
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()
        assert "requires publisher signatures" in capsys.readouterr().err

    def test_invalid_signature_refused_even_when_signatures_not_required(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        entry["signature"] = _flip_signature_byte(entry["signature"])
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert not (workspace / ".artalized" / "packs-fetched" / "branch-ops").exists()


class TestSatisfiedPackReVerification:
    """An already-installed (SATISFIED) pack is re-checked on every run too.

    Regression coverage for REQ-SECURITY-005 bug-001: `classify_declared_packs`
    drops a pack from the fetch selection once its installed bytes already
    match the declaration, and that used to also drop it from publisher
    verification and from the install record's `publisher` refresh -- so the
    displayed/recorded status kept reflecting whatever it was at the *original*
    install, not the current declaration and trust policy.
    """

    def _install(self, workspace, artalized_root, monkeypatch):
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

    def _installs_record(self, workspace: Path) -> dict:
        return json.loads((workspace / ".artalized" / "pack-installs.json").read_text())

    def test_satisfied_pack_with_tampered_signature_is_refused(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        self._install(workspace, artalized_root, monkeypatch)
        capsys.readouterr()
        assert self._installs_record(workspace)["packs"]["branch-ops"]["publisher"] == {
            "id": "acme",
            "name": "Acme Packs",
        }

        # Same origin and bytes -- this pack now classifies as SATISFIED -- but
        # the signature is tampered after the fact (e.g. a compromised or
        # mis-authored dependencies.json update).
        entry["signature"] = _flip_signature_byte(entry["signature"])
        _write_deps(workspace / ".artalized", [entry])

        fetch_calls = []
        monkeypatch.setattr(pack_sources, "fetch_pack", lambda *a, **k: fetch_calls.append(a))
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert fetch_calls == []
        err = capsys.readouterr().err
        assert "branch-ops" in err
        assert "acme" in err

    def test_satisfied_pack_with_publisher_removed_from_trust_file_is_refused(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        self._install(workspace, artalized_root, monkeypatch)
        capsys.readouterr()

        # The publisher's key is revoked / dropped from the trust file. The
        # declaration and installed bytes are unchanged -- still SATISFIED.
        _write_trust_file(
            workspace / ".artalized", {"version": 1, "require_signatures": False, "publishers": {}}
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        err = capsys.readouterr().err
        assert "acme" in err
        assert "not trusted" in err
        # The stale "verified" record must not be reported as current -- it is
        # never rewritten either, since the whole run refused before the
        # record-write step.
        assert self._installs_record(workspace)["packs"]["branch-ops"]["publisher"] == {
            "id": "acme",
            "name": "Acme Packs",
        }

    def test_satisfied_previously_unsigned_pack_gains_valid_signature(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = {"name": "branch-ops", "origin": url, "sha256": digest}
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        self._install(workspace, artalized_root, monkeypatch)
        capsys.readouterr()
        assert self._installs_record(workspace)["packs"]["branch-ops"].get("publisher") is None

        # Same origin/bytes (still SATISFIED) -- the declaration now carries a
        # valid signature it did not have at install time.
        signed_entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        _write_deps(workspace / ".artalized", [signed_entry])

        fetch_calls = []
        monkeypatch.setattr(pack_sources, "fetch_pack", lambda *a, **k: fetch_calls.append(a))
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert fetch_calls == []
        out = capsys.readouterr().out
        assert "publisher: Acme Packs (acme), signature verified" in out
        assert self._installs_record(workspace)["packs"]["branch-ops"]["publisher"] == {
            "id": "acme",
            "name": "Acme Packs",
        }

    def test_satisfied_unsigned_pack_refused_once_require_signatures_turned_on(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")
        url, digest = _publish_artifact(tmp_path, "branch-ops")
        _write_deps(
            workspace / ".artalized", [{"name": "branch-ops", "origin": url, "sha256": digest}]
        )
        self._install(workspace, artalized_root, monkeypatch)
        capsys.readouterr()

        # Same declaration and installed bytes (still SATISFIED) -- the
        # workspace now requires signatures on every declared pack.
        _write_trust_file(
            workspace / ".artalized", {"version": 1, "require_signatures": True, "publishers": {}}
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        with pytest.raises(SystemExit) as excinfo:
            main()

        assert excinfo.value.code == 1
        assert "requires publisher signatures" in capsys.readouterr().err


class TestVerificationScopeIsRunLocal:
    """Publisher verification only covers the declarations this run acts on.

    Regression coverage for REQ-SECURITY-005 bug-003: verification used to run
    over every origin-bearing declaration before selection, so an unrelated
    vendored declaration, a report-only moved declaration, or an unrequested
    `--packs` entry could refuse a run that never touches it.
    """

    def _vendor(self, workspace: Path, pack_name: str, monkeypatch) -> None:
        monkeypatch.setattr("sys.argv", ["artalized", "vendor-pack", str(workspace), pack_name])
        main()

    def test_vendored_unsigned_declaration_does_not_block_installing_another_pack(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        if shutil.which("git") is None:
            pytest.skip("requires the git CLI for vendor-pack's merge-file")
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")

        # Install and vendor an unsigned pack while signatures are not yet
        # required -- it stays declared (vendoring never drops the
        # declaration), but is now workspace-authored and never re-fetched.
        b_url, b_digest = _publish_artifact(tmp_path, "b")
        _write_deps(workspace / ".artalized", [{"name": "b", "origin": b_url, "sha256": b_digest}])
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()
        capsys.readouterr()
        self._vendor(workspace, "b", monkeypatch)
        capsys.readouterr()

        # Now the workspace requires signatures, and declares a second,
        # properly signed pack alongside the still-unsigned vendored one.
        a_url, a_digest = _publish_artifact(tmp_path, "a")
        entry_a = _signed_entry("a", a_url, a_digest, "acme", private_key)
        _write_deps(
            workspace / ".artalized",
            [entry_a, {"name": "b", "origin": b_url, "sha256": b_digest}],
        )
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": True,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert (workspace / ".artalized" / "packs-fetched" / "a").is_dir()
        out = capsys.readouterr().out
        assert "Installed packs" in out
        assert "a" in out

    def test_packs_flag_succeeds_when_unrelated_pack_has_tampered_signature(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")

        a_url, a_digest = _publish_artifact(tmp_path, "a")
        entry_a = _signed_entry("a", a_url, a_digest, "acme", private_key)
        b_url, b_digest = _publish_artifact(tmp_path, "b")
        entry_b = _signed_entry("b", b_url, b_digest, "acme", private_key)
        entry_b["signature"] = _flip_signature_byte(entry_b["signature"])
        _write_deps(workspace / ".artalized", [entry_a, entry_b])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
                "--packs",
                "a",
            ],
        )
        main()

        assert (workspace / ".artalized" / "packs-fetched" / "a").is_dir()
        assert not (workspace / ".artalized" / "packs-fetched" / "b").exists()

    def test_moved_declaration_with_bad_signature_is_reported_not_fatal(
        self, local_artifact_origins, tmp_path: Path, monkeypatch, capsys, keypair
    ) -> None:
        private_key, public_key = keypair
        artalized_root = tmp_path / "repo"
        workspace = tmp_path / "ws"
        _make_workspace(workspace)
        _make_platform_pack(artalized_root, "alpha")

        url, digest = _publish_artifact(tmp_path, "branch-ops")
        entry = _signed_entry("branch-ops", url, digest, "acme", private_key)
        _write_deps(workspace / ".artalized", [entry])
        _write_trust_file(
            workspace / ".artalized",
            {
                "version": 1,
                "require_signatures": False,
                "publishers": {"acme": {"name": "Acme Packs", "public_key": public_key}},
            },
        )
        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()
        capsys.readouterr()

        # The declaration moves on to a new revision, but its new signature
        # is bad -- this is report-only (MOVED), not something this run
        # installs, so it must not abort the run.
        new_url, new_digest = _publish_artifact(tmp_path, "branch-ops-v2")
        moved_entry = _signed_entry("branch-ops", new_url, new_digest, "acme", private_key)
        moved_entry["signature"] = _flip_signature_byte(moved_entry["signature"])
        moved_entry["name"] = "branch-ops"
        _write_deps(workspace / ".artalized", [moved_entry])

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        out = capsys.readouterr().out
        assert "Declared revisions differ from what is installed" in out
        assert "branch-ops" in out

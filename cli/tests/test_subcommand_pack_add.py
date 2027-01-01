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

"""Coverage for ``artalized pack add`` (REQ-CLI-036).

The catalog lookup is injected (its transport is covered in ``test_catalog_client.py``) and the
server is the recording ``FakeServerClient``, so each test asserts the exit code, what crossed the
client-request boundary, and that the CLI itself never writes ``.artalized/dependencies.json``.
"""

import argparse
import io
import json
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.catalog_client import CatalogUnreachableError
from artalized_cli.commands import pack as pack_command
from artalized_cli.commands.pack import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
    AddContext,
)
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_PLATFORM = "0.5.0"
_DIGEST_OLD = "1" * 64
_DIGEST_NEW = "2" * 64
_DIGEST_INCOMPATIBLE = "3" * 64
_PROJECT_ID = "project-1"


def _record(version, digest, supported=">=0.1.0, <1.0.0", status="active", **origin_extra):
    return {
        "kind": "pack",
        "name": "branch-ops",
        "version": version,
        "status": status,
        "supported_artalized_version": supported,
        "origin": {
            "origin": f"https://packs.example.com/branch-ops-{version}.tar.gz",
            "sha256": digest,
            **origin_extra,
        },
        "trust_signals": {"last_updated": "2026-01-01T00:00:00Z"},
    }


_CATALOG = [
    _record("1.0.0", _DIGEST_OLD),
    _record("1.1.0", _DIGEST_NEW),
    _record("2.0.0", _DIGEST_INCOMPATIBLE, supported=">=0.9.0, <1.0.0"),
]


class _Env:
    """One workspace, one fake server and one injected catalog per test."""

    def __init__(self, tmp_path: Path, records: list[dict] | Exception) -> None:
        self.workspace = tmp_path
        (tmp_path / ".artalized").mkdir()
        self.fetch_calls: list[tuple[str, str]] = []
        self._records = records
        self.install_response = {
            "type": "packs_installed",
            "project_id": _PROJECT_ID,
            "packs_installed": ["branch-ops"],
            "pipelines_registered": 2,
            "pipeline_errors": [],
        }
        self.projects = [{"id": _PROJECT_ID, "workspace_path": str(tmp_path)}]

    @property
    def dependencies_path(self) -> Path:
        return self.workspace / ".artalized" / "dependencies.json"

    def fetcher(self, url: str, name: str) -> list[dict]:
        self.fetch_calls.append((url, name))
        if isinstance(self._records, Exception):
            raise self._records
        return list(self._records)

    def run(self, argv: list[str], config: Config | None = None, workspace: bool = True):
        client = FakeServerClient(
            {
                "list_projects": lambda _req: {"type": "projects_list", "projects": self.projects},
                "install_third_party_pack": lambda _req: self.install_response,
            }
        )
        args: argparse.Namespace = build_arg_parser().parse_args(argv)
        stdout, stderr = io.StringIO(), io.StringIO()
        rc = pack_command.run(
            args,
            config or Config(server_url="ws://127.0.0.1:65535"),
            client_factory=lambda _config: client,
            add_context=AddContext(
                workspace_root=self.workspace if workspace else None,
                platform_version=_PLATFORM,
                catalog_fetcher=self.fetcher,
            ),
            stdout=stdout,
            stderr=stderr,
        )
        return rc, stdout.getvalue(), stderr.getvalue(), client

    @staticmethod
    def changes(client: FakeServerClient) -> list[dict]:
        """Every request but the registration lookup that precedes any plan."""
        return [r for r in client.sent_requests if r["type"] != "list_projects"]

    @staticmethod
    def installs(client: FakeServerClient) -> list[dict]:
        return [r for r in client.sent_requests if r["type"] == "install_third_party_pack"]


@pytest.fixture()
def env(tmp_path: Path) -> _Env:
    return _Env(tmp_path, _CATALOG)


class TestAddByName:
    def test_bare_name_installs_the_newest_compatible_version(self, env: _Env) -> None:
        rc, out, _, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        assert env.installs(client) == [
            {
                "type": "install_third_party_pack",
                "project_id": _PROJECT_ID,
                "name": "branch-ops",
                "origin": "https://packs.example.com/branch-ops-1.1.0.tar.gz",
                "sha256": _DIGEST_NEW,
            }
        ]
        assert "added branch-ops@1.1.0" in out
        assert f"sha256:{_DIGEST_NEW}" in out

    def test_the_permissions_the_pack_needs_are_named_without_a_terminal(self, env: _Env) -> None:
        env.install_response["pack_permissions"] = [
            {
                "pack": "branch-ops",
                "permissions": [
                    {"capability": "github_session", "granted": True},
                    {"capability": "oauth_session", "granted": False},
                ],
                "usable": False,
            }
        ]
        rc, _, err, _ = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        assert "artalized pack grant --capability oauth_session --pack branch-ops" in err
        assert "github_session" not in err

    def test_the_cli_never_writes_the_declaration_itself(self, env: _Env) -> None:
        env.run(["pack", "add", "branch-ops"])
        assert not env.dependencies_path.exists()

    def test_name_at_version_pins_that_version(self, env: _Env) -> None:
        rc, _, _, client = env.run(["pack", "add", "branch-ops@1.0.0"])
        assert rc == EXIT_OK
        (install,) = env.installs(client)
        assert install["sha256"] == _DIGEST_OLD
        assert install["origin"].endswith("branch-ops-1.0.0.tar.gz")

    def test_a_declared_signature_rides_along_verbatim(self, tmp_path: Path) -> None:
        signed = _Env(tmp_path, [_record("1.0.0", _DIGEST_OLD, publisher="acme", signature="c2ln")])
        rc, _, _, client = signed.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        (install,) = signed.installs(client)
        assert install["publisher"] == "acme"
        assert install["signature"] == "c2ln"

    def test_a_git_origin_is_sent_as_git_and_ref(self, tmp_path: Path) -> None:
        git_record = _record("1.0.0", _DIGEST_OLD)
        git_record["origin"] = {"git": "https://example.com/branch-ops.git", "ref": "b" * 40}
        git_env = _Env(tmp_path, [git_record])
        rc, out, _, client = git_env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        (install,) = git_env.installs(client)
        assert (install["git"], install["ref"]) == ("https://example.com/branch-ops.git", "b" * 40)
        assert "origin" not in install
        assert f"git:{'b' * 40}" in out


class TestCatalogSelection:
    def test_catalog_url_defaults_then_user_config_overrides(self, env: _Env) -> None:
        env.run(["pack", "add", "branch-ops"])
        env.run(["pack", "add", "branch-ops"], config=Config(catalog_url="https://user.example"))
        assert env.fetch_calls[0][0] == "https://catalog.artalized.com"
        assert env.fetch_calls[1] == ("https://user.example", "branch-ops")

    def test_project_config_overrides_the_user_config(self, env: _Env) -> None:
        (env.workspace / ".artalized" / "config.json").write_text(
            json.dumps({"catalog": {"url": "https://project.example"}})
        )
        env.run(["pack", "add", "branch-ops"], config=Config(catalog_url="https://user.example"))
        assert env.fetch_calls == [("https://project.example", "branch-ops")]

    def test_suspended_entry_is_refused_naming_the_suspension(self, tmp_path: Path) -> None:
        suspended = _Env(tmp_path, [_record("1.0.0", _DIGEST_OLD, status="suspended")])
        rc, _, err, client = suspended.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[pack_suspended]" in err
        assert suspended.changes(client) == []


class TestRefusalsWriteNothing:
    def test_unlisted_name_fails_naming_the_cause(self, tmp_path: Path) -> None:
        empty = _Env(tmp_path, [])
        rc, _, err, client = empty.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[pack_not_listed]" in err
        assert empty.changes(client) == []
        assert not empty.dependencies_path.exists()

    def test_unreachable_catalog_fails_naming_the_cause(self, tmp_path: Path) -> None:
        down = _Env(tmp_path, CatalogUnreachableError("catalog at https://x could not be reached"))
        rc, _, err, client = down.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_RUNTIME
        assert "error[catalog_unreachable]" in err
        assert down.changes(client) == []
        assert not down.dependencies_path.exists()

    def test_unlisted_version_fails_naming_the_cause(self, env: _Env) -> None:
        rc, _, err, client = env.run(["pack", "add", "branch-ops@9.9.9"])
        assert rc == EXIT_INPUT
        assert "error[pack_version_not_listed]" in err
        assert env.changes(client) == []

    def test_server_refusal_is_reported_and_leaves_the_declaration_unchanged(
        self, env: _Env
    ) -> None:
        original = '{\n  "packs": [\n    "git-ops"\n  ]\n}\n'
        env.dependencies_path.write_text(original)
        env.install_response = {
            "type": "error",
            "code": "pack_install_refused",
            "message": "Pack 'branch-ops' requires platform >=0.9.0",
        }
        rc, _, err, client = env.run(["pack", "add", "branch-ops@1.1.0"])
        assert rc == EXIT_OTHER_SERVER
        assert "error[pack_install_refused]: Pack 'branch-ops' requires platform >=0.9.0" in err
        assert env.dependencies_path.read_text() == original
        assert len(env.installs(client)) == 1

    def test_workspace_not_registered_as_a_project_fails_before_installing(self, env: _Env) -> None:
        env.projects = []
        rc, _, err, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[project_not_registered]" in err
        assert env.installs(client) == []

    def test_outside_a_workspace_fails(self, env: _Env) -> None:
        rc, _, err, client = env.run(["pack", "add", "branch-ops"], workspace=False)
        assert rc == EXIT_INPUT
        assert "error[no_project]" in err
        assert env.fetch_calls == []
        assert env.changes(client) == []

    def test_malformed_spec_fails_before_any_lookup(self, env: _Env) -> None:
        rc, _, err, _ = env.run(["pack", "add", "branch-ops@"])
        assert rc == EXIT_INPUT
        assert "error[invalid_pack_spec]" in err
        assert env.fetch_calls == []


class TestIdempotency:
    def test_pack_already_pinned_at_the_chosen_version_changes_nothing_and_says_so(
        self, env: _Env
    ) -> None:
        original = json.dumps(
            {
                "packs": [
                    {
                        "name": "branch-ops",
                        "origin": "https://packs.example.com/branch-ops-1.1.0.tar.gz",
                        "sha256": _DIGEST_NEW,
                    }
                ]
            }
        )
        env.dependencies_path.write_text(original)
        rc, out, _, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        assert "already pinned" in out
        assert "nothing changed" in out
        assert env.changes(client) == []
        assert env.dependencies_path.read_text() == original

    def test_pack_declared_at_a_different_pin_is_refused_naming_the_declaration(
        self, env: _Env
    ) -> None:
        env.dependencies_path.write_text(
            json.dumps(
                {
                    "packs": [
                        {
                            "name": "branch-ops",
                            "origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz",
                            "sha256": _DIGEST_OLD,
                        }
                    ]
                }
            )
        )
        rc, _, err, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[pack_already_declared]" in err
        assert _DIGEST_OLD in err
        assert env.changes(client) == []

    def test_a_bundled_bare_name_declaration_is_refused(self, env: _Env) -> None:
        env.dependencies_path.write_text(json.dumps({"packs": ["branch-ops"]}))
        rc, _, err, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[pack_already_declared]" in err
        assert env.changes(client) == []

    def test_other_declared_packs_do_not_block_the_add(self, env: _Env) -> None:
        env.dependencies_path.write_text(json.dumps({"packs": ["git-ops"]}))
        rc, _, _, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_OK
        assert len(env.installs(client)) == 1

    def test_unreadable_declaration_file_is_refused(self, env: _Env) -> None:
        env.dependencies_path.write_text("{not json")
        rc, _, err, client = env.run(["pack", "add", "branch-ops"])
        assert rc == EXIT_INPUT
        assert "error[dependencies_unreadable]" in err
        assert env.changes(client) == []


def test_pipeline_registration_errors_are_a_partial_success(env: _Env) -> None:
    env.install_response = {
        **env.install_response,
        "pipeline_errors": [{"pack": "branch-ops", "pipeline": "ship", "reason": "bad yaml"}],
    }
    rc, out, err, _ = env.run(["pack", "add", "branch-ops"])
    assert rc == EXIT_OTHER_SERVER
    assert "added branch-ops@1.1.0" in out
    assert "error[pipeline_registration_failed]: branch-ops:ship: bad yaml" in err


class TestAddByReleaseDeclaration:
    """The ``.declaration.json`` of a release, instead of a catalog name."""

    _ENTRY = {
        "name": "git-ops",
        "origin": "https://packs.example.com/git-ops-0.2.2.tar.gz",
        "sha256": _DIGEST_NEW,
        "publisher": "artalized",
        "signature": "c2lnbmF0dXJl",
    }

    def _write(self, tmp_path: Path, content: str) -> str:
        path = tmp_path / "git-ops-0.2.2.declaration.json"
        path.write_text(content, encoding="utf-8")
        return str(path)

    def test_a_local_declaration_is_installed_with_its_signature(
        self, env: _Env, tmp_path: Path
    ) -> None:
        location = self._write(tmp_path, json.dumps(self._ENTRY))

        rc, out, _, client = env.run(["pack", "add", location])

        assert rc == EXIT_OK
        assert env.installs(client) == [
            {"type": "install_third_party_pack", "project_id": _PROJECT_ID, **self._ENTRY}
        ]
        assert out.startswith(
            f"added git-ops (sha256:{_DIGEST_NEW}, signature of artalized verified)"
        )
        assert env.fetch_calls == []
        assert not env.dependencies_path.exists()

    def test_a_declaration_without_a_signature_is_called_unsigned(
        self, env: _Env, tmp_path: Path
    ) -> None:
        unsigned = {key: self._ENTRY[key] for key in ("name", "origin", "sha256")}

        _, out, _, _ = env.run(["pack", "add", self._write(tmp_path, json.dumps(unsigned))])

        assert out.startswith(f"added git-ops (sha256:{_DIGEST_NEW}, unsigned)")

    def test_the_same_declaration_again_changes_nothing(self, env: _Env, tmp_path: Path) -> None:
        location = self._write(tmp_path, json.dumps(self._ENTRY))
        env.dependencies_path.write_text(json.dumps({"packs": [self._ENTRY]}), encoding="utf-8")

        rc, out, _, client = env.run(["pack", "add", location])

        assert rc == EXIT_OK
        assert "nothing changed" in out
        assert env.installs(client) == []

    @pytest.mark.parametrize(
        "content",
        [
            "not json",
            "[]",
            '{"name": "git-ops"}',
            '{"origin": "https://x.example/a", "sha256": "1"}',
        ],
    )
    def test_another_file_is_refused(self, env: _Env, tmp_path: Path, content: str) -> None:
        rc, _, err, client = env.run(["pack", "add", self._write(tmp_path, content)])

        assert rc == EXIT_INPUT
        assert "error[invalid_declaration]" in err
        assert env.installs(client) == []

    def test_a_missing_file_is_reported(self, env: _Env, tmp_path: Path) -> None:
        rc, _, err, _ = env.run(["pack", "add", str(tmp_path / "missing.json")])

        assert rc == EXIT_RUNTIME
        assert "error[declaration_unreachable]" in err

    def test_an_address_without_https_is_refused_before_any_request(self, env: _Env) -> None:
        rc, _, err, client = env.run(["pack", "add", "http://packs.example.com/a.declaration.json"])

        assert rc == EXIT_INPUT
        assert "not served over HTTPS" in err
        assert env.installs(client) == []

    @pytest.mark.parametrize(
        ("final_address", "expected"),
        [
            ("https://objects.example.com/file", EXIT_OK),
            ("http://objects.example.com/file", EXIT_INPUT),
        ],
    )
    def test_an_address_is_fetched_over_https_all_the_way(
        self, env: _Env, monkeypatch, final_address: str, expected: int
    ) -> None:
        class _Response(io.BytesIO):
            def geturl(self) -> str:
                return final_address

        monkeypatch.setattr(
            "artalized_cli.pack_release.urllib.request.urlopen",
            lambda _address, timeout: _Response(json.dumps(self._ENTRY).encode()),
        )

        rc, _, _, client = env.run(
            ["pack", "add", "https://packs.example.com/git-ops-0.2.2.declaration.json"]
        )

        assert rc == expected
        assert len(env.installs(client)) == (1 if expected == EXIT_OK else 0)

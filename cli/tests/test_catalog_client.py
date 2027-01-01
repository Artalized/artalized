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

"""Catalog lookup for ``artalized pack add`` (REQ-CLI-036): URL layers, fetch, selection."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from artalized_cli.catalog_client import (
    DEFAULT_CATALOG_URL,
    CatalogUnreachableError,
    InvalidPackSpecError,
    NoCompatibleVersionError,
    PackNotListedError,
    PackSuspendedError,
    PackVersionNotListedError,
    fetch_pack_records,
    parse_pack_spec,
    read_project_catalog_url,
    resolve_catalog_url,
    select_pack_record,
)
from artalized_cli.config import InvalidCatalogUrlError, load_config, validate_catalog_url

_PLATFORM = "0.5.0"


def _record(version, supported=">=0.1.0, <1.0.0", status="active", updated="2026-01-01T00:00:00Z"):
    return {
        "kind": "pack",
        "name": "branch-ops",
        "version": version,
        "status": status,
        "supported_artalized_version": supported,
        "origin": {"origin": f"https://packs.example.com/{version}.tar.gz", "sha256": "a" * 64},
        "trust_signals": {"last_updated": updated},
    }


class TestPackSpec:
    def test_bare_name(self) -> None:
        assert parse_pack_spec("branch-ops") == ("branch-ops", None)

    def test_name_with_version(self) -> None:
        assert parse_pack_spec("acme/branch-ops@1.2.0") == ("acme/branch-ops", "1.2.0")

    @pytest.mark.parametrize("spec", ["", "@1.0.0", "branch-ops@", "a@1@2"])
    def test_malformed_spec_is_refused(self, spec: str) -> None:
        with pytest.raises(InvalidPackSpecError):
            parse_pack_spec(spec)


class TestCatalogUrlLayers:
    def test_default_when_nothing_is_configured(self) -> None:
        assert resolve_catalog_url(project_url=None, user_url=None) == DEFAULT_CATALOG_URL

    def test_user_layer_overrides_the_default(self) -> None:
        assert resolve_catalog_url(project_url=None, user_url="https://u.example") == (
            "https://u.example"
        )

    def test_project_layer_overrides_the_user_layer(self) -> None:
        assert resolve_catalog_url(
            project_url="https://p.example", user_url="https://u.example"
        ) == ("https://p.example")

    def test_user_config_reads_catalog_url(self, tmp_path: Path) -> None:
        config_file = tmp_path / "config.toml"
        config_file.write_text(
            '[server]\nurl = "ws://localhost:9999"\n[catalog]\nurl = "https://c.example/"\n'
        )
        assert load_config(config_file, start=tmp_path).catalog_url == "https://c.example"

    def test_project_config_reads_catalog_url(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        (tmp_path / ".artalized" / "config.json").write_text(
            json.dumps({"catalog": {"url": "https://p.example"}})
        )
        assert read_project_catalog_url(tmp_path) == "https://p.example"

    def test_project_config_without_a_catalog_section_reads_none(self, tmp_path: Path) -> None:
        (tmp_path / ".artalized").mkdir()
        (tmp_path / ".artalized" / "config.json").write_text("{}")
        assert read_project_catalog_url(tmp_path) is None

    @pytest.mark.parametrize(
        "url", ["http://catalog.example.com", "ftp://x.example", "catalog.example.com", "", 3]
    )
    def test_non_https_remote_url_is_refused(self, url: object) -> None:
        with pytest.raises(InvalidCatalogUrlError):
            validate_catalog_url(url, "config.toml")

    @pytest.mark.parametrize(
        "url", ["http://127.0.0.1:8790", "http://localhost:1", "https://x.example"]
    )
    def test_https_or_localhost_http_is_accepted(self, url: str) -> None:
        assert validate_catalog_url(url, "config.toml") == url


class TestSelection:
    def test_no_records_means_not_listed(self) -> None:
        with pytest.raises(PackNotListedError):
            select_pack_record([], "branch-ops", None, _PLATFORM)

    def test_pinned_version_is_chosen_even_when_a_newer_one_exists(self) -> None:
        records = [_record("1.0.0"), _record("2.0.0")]
        assert select_pack_record(records, "branch-ops", "1.0.0", _PLATFORM)["version"] == "1.0.0"

    def test_pinned_version_matches_by_ordinal(self) -> None:
        records = [_record("1.0.0")]
        assert select_pack_record(records, "branch-ops", "1.0", _PLATFORM)["version"] == "1.0.0"

    def test_pinned_version_not_catalogued_is_refused_naming_what_is_listed(self) -> None:
        with pytest.raises(PackVersionNotListedError, match="1.0.0"):
            select_pack_record([_record("1.0.0")], "branch-ops", "9.9.9", _PLATFORM)

    def test_bare_name_picks_the_newest_compatible_version(self) -> None:
        records = [_record("1.0.0"), _record("1.2.0"), _record("1.10.0")]
        assert select_pack_record(records, "branch-ops", None, _PLATFORM)["version"] == "1.10.0"

    def test_bare_name_skips_a_newer_incompatible_version(self) -> None:
        records = [_record("1.0.0"), _record("2.0.0", supported=">=0.9.0, <1.0.0")]
        assert select_pack_record(records, "branch-ops", None, _PLATFORM)["version"] == "1.0.0"

    def test_no_compatible_version_is_refused_naming_the_platform(self) -> None:
        with pytest.raises(NoCompatibleVersionError, match="0.5.0"):
            select_pack_record(
                [_record("1.0.0", supported=">=0.9.0, <1.0.0")], "branch-ops", None, _PLATFORM
            )

    def test_suspended_record_is_refused_naming_the_suspension(self) -> None:
        with pytest.raises(PackSuspendedError, match="suspended"):
            select_pack_record(
                [_record("1.0.0", status="suspended")], "branch-ops", None, _PLATFORM
            )


class _CatalogHandler(BaseHTTPRequestHandler):
    listing: object = {"entries": []}
    status: int = 200
    raw: bytes | None = None
    seen_paths: list[str] = []

    def do_GET(self) -> None:
        type(self).seen_paths.append(self.path)
        body = (
            type(self).raw
            if type(self).raw is not None
            else json.dumps(type(self).listing).encode()
        )
        self.send_response(type(self).status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture()
def catalog_url():
    _CatalogHandler.listing = {"entries": []}
    _CatalogHandler.status = 200
    _CatalogHandler.raw = None
    _CatalogHandler.seen_paths = []
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _CatalogHandler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}"
    finally:
        httpd.shutdown()
        thread.join(timeout=5)
        httpd.server_close()


class TestFetch:
    def test_filters_the_substring_search_to_exact_pack_names(self, catalog_url: str) -> None:
        exact = _record("1.0.0")
        _CatalogHandler.listing = {
            "entries": [
                exact,
                {**_record("1.0.0"), "name": "branch-ops-extra"},
                {**_record("1.0.0"), "kind": "addon"},
                {**_record("1.0.0"), "status": "removed"},
            ]
        }
        assert fetch_pack_records(catalog_url, "branch-ops") == [exact]
        assert "q=branch-ops" in _CatalogHandler.seen_paths[0]
        assert "kind=pack" in _CatalogHandler.seen_paths[0]

    def test_unreachable_catalog_names_the_cause(self) -> None:
        with pytest.raises(CatalogUnreachableError, match="could not be reached"):
            fetch_pack_records("http://127.0.0.1:9", "branch-ops")

    def test_http_error_names_the_status(self, catalog_url: str) -> None:
        _CatalogHandler.status = 503
        with pytest.raises(CatalogUnreachableError, match="503"):
            fetch_pack_records(catalog_url, "branch-ops")

    def test_unreadable_response_is_refused(self, catalog_url: str) -> None:
        _CatalogHandler.raw = b"<html>not json</html>"
        with pytest.raises(CatalogUnreachableError, match="not valid JSON"):
            fetch_pack_records(catalog_url, "branch-ops")

    def test_response_that_is_not_a_listing_is_refused(self, catalog_url: str) -> None:
        _CatalogHandler.listing = {"unexpected": True}
        with pytest.raises(CatalogUnreachableError, match="not a catalog listing"):
            fetch_pack_records(catalog_url, "branch-ops")

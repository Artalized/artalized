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

"""The shared update check: which index it asks, which version it offers and what it never shows."""

import json
import logging
import os
import socket
import threading
import time
from pathlib import Path

import pytest

from artalized_pipeline.update_advice import UpgradeBlocker
from artalized_pipeline.update_check import check_for_updates
from artalized_pipeline.update_http import redact_index_url
from artalized_pipeline.update_index import IndexConfigurationError, resolve_package_indexes
from artalized_pipeline.update_install import InstallMethod
from tests._update_site import UpdateSite, key_pair, manifest_body, update_site, wheel

PRIVATE_KEY, PUBLIC_KEY = key_pair()
PYPI = "https://pypi.org/simple/"


@pytest.fixture
def site():
    with update_site() as running_site:
        running_site.serve_manifest(PRIVATE_KEY)
        yield running_site


def _environ(home: Path, **variables: str) -> dict[str, str]:
    """An environment whose configuration files all live below `home`."""
    directories = {"XDG_CONFIG_HOME": str(home / "config"), "XDG_CONFIG_DIRS": str(home / "system")}
    return {"HOME": str(home), **directories, **variables}


def _write_receipt(prefix: Path, options: str = "") -> None:
    receipt = f'[tool]\nrequirements = [{{ name = "artalized" }}]\n\n[tool.options]\n{options}\n'
    (prefix / "uv-receipt.toml").write_text(receipt)


def _write_pipx_metadata(prefix: Path, *pip_args: str) -> None:
    metadata = {"main_package": {"package": "artalized", "pip_args": list(pip_args)}}
    (prefix / "pipx_metadata.json").write_text(json.dumps(metadata))


def _write_config(home: Path, tool: str, name: str, text: str) -> None:
    directory = home / "config" / tool
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(text)


def _urls(prefix: Path, environ: dict[str, str]) -> list[str]:
    return [index.url for index in resolve_package_indexes(prefix, environ).indexes]


def _check(
    site: UpdateSite,
    prefix: Path,
    running: str = "0.1.0",
    settings_files: tuple[Path, ...] = (),
    **variables: str,
):
    return check_for_updates(
        running,
        settings_files=settings_files,
        prefix=prefix,
        environ=_environ(prefix, **variables),
        manifest_url=site.manifest_url,
        public_key=PUBLIC_KEY,
    )


# --- which index is asked -------------------------------------------------------------------


def test_the_index_a_uv_receipt_records_wins_over_the_uv_configuration(tmp_path):
    _write_receipt(tmp_path, 'index = [{ name = "artalized", url = "https://recorded/simple" }]')
    _write_config(tmp_path, "uv", "uv.toml", 'index-url = "https://configured/simple"')
    environ = _environ(tmp_path, UV_INDEX="https://variable/simple")
    assert _urls(tmp_path, environ) == ["https://recorded/simple", "https://configured/simple"]


def test_a_recorded_default_index_leaves_no_fallback_to_pypi(tmp_path):
    _write_receipt(tmp_path, 'index-url = "https://recorded/simple"')
    assert _urls(tmp_path, _environ(tmp_path)) == ["https://recorded/simple"]


def test_uv_variables_and_files_are_used_when_the_receipt_records_no_index(tmp_path):
    _write_receipt(tmp_path)
    _write_config(
        tmp_path, "uv", "uv.toml", '[[index]]\nurl = "https://file/simple"\ndefault = true\n'
    )
    assert _urls(tmp_path, _environ(tmp_path)) == ["https://file/simple"]
    environ = _environ(tmp_path, UV_INDEX="own=https://named/simple", UV_DEFAULT_INDEX="https://d/")
    assert _urls(tmp_path, environ) == ["https://named/simple", "https://d/"]


def test_pipx_uses_its_recorded_arguments_then_the_pip_configuration(tmp_path):
    _write_config(tmp_path, "pip", "pip.conf", "[global]\nindex-url = https://file/simple\n")
    _write_pipx_metadata(tmp_path)
    assert _urls(tmp_path, _environ(tmp_path)) == ["https://file/simple"]
    environ = _environ(tmp_path, PIP_INDEX_URL="https://variable/simple")
    assert _urls(tmp_path, environ) == ["https://variable/simple"]
    _write_pipx_metadata(
        tmp_path, "--index-url", "https://recorded/simple", "--extra-index-url=https://extra/simple"
    )
    plan = resolve_package_indexes(tmp_path, environ)
    assert [index.url for index in plan.indexes] == [
        "https://recorded/simple",
        "https://extra/simple",
    ]
    assert plan.merge, "pip takes the best version of all its indexes"


def test_pypi_is_asked_when_nothing_is_configured(tmp_path):
    assert _urls(tmp_path, _environ(tmp_path)) == [PYPI]
    _write_receipt(tmp_path)
    assert _urls(tmp_path, _environ(tmp_path, UV_NO_CONFIG="1")) == [PYPI]
    (tmp_path / "uv-receipt.toml").unlink()
    _write_pipx_metadata(tmp_path)
    assert _urls(tmp_path, _environ(tmp_path, PIP_CONFIG_FILE=os.devnull)) == [PYPI]


def test_an_unreadable_configuration_never_falls_back_to_pypi(tmp_path, site):
    _write_receipt(tmp_path)
    _write_config(tmp_path, "uv", "uv.toml", "index-url = https://user:hunter2@broken")
    with pytest.raises(IndexConfigurationError):
        resolve_package_indexes(tmp_path, _environ(tmp_path))
    result = _check(site, tmp_path)
    assert result.newest_version is None
    assert "uv.toml" in result.unavailable_reason
    assert "hunter2" not in repr(result)


# --- which version is offered ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("running", "newest", "update_available"),
    [("0.1.0", "0.10.0", True), ("0.10.0", "0.10.0", False), ("1.0.0rc1", "1.0.0rc2", True)],
)
def test_only_versions_this_server_can_install_are_offered(
    tmp_path, site, running, newest, update_available
):
    files = [
        wheel("0.9.0"),
        wheel("0.10.0", **{"requires-python": ">=3.8"}),
        wheel("0.11.0", yanked="broken"),
        wheel("0.12.0", **{"requires-python": ">=99"}),
        {"filename": "artalized-0.13.0-cp27-none-win32.whl", "url": "/x"},
        {"filename": "other-9.0.0.tar.gz", "url": "/x"},
        wheel("1.0.0rc2"),
    ]
    _write_receipt(tmp_path, f'index-url = "{site.serve_json_index("/simple", files)}"')
    result = _check(site, tmp_path, running)
    assert (result.newest_version, result.update_available) == (newest, update_available)


def test_an_html_index_is_read_with_the_same_rules(tmp_path, site):
    page = """<!DOCTYPE html><html><body>
    <a href="../../artalized-0.2.0-py3-none-any.whl#sha256=00">artalized-0.2.0-py3-none-any.whl</a>
    <a href="../../artalized-0.3.0.tar.gz" data-yanked="">artalized-0.3.0.tar.gz</a>
    <a href="../../artalized-0.4.0.tar.gz" data-requires-python="&gt;=99">artalized-0.4.0.tar.gz</a>
    </body></html>"""
    site.serve("/simple/artalized/", page.encode())
    _write_receipt(tmp_path, f'index-url = "{site.base_url}/simple"')
    result = _check(site, tmp_path)
    assert result.newest_version == "0.2.0"
    assert result.newest_public_api_major == 2
    assert result.newest_public_api_major_reason is None


def test_uv_takes_the_first_index_that_knows_the_package(tmp_path, site):
    first = site.serve_json_index("/first", [wheel("0.2.0")])
    default = site.serve_json_index("/default", [wheel("0.9.0")])
    options = f'index = [{{ url = "%s" }}, {{ url = "{default}", default = true }}]'
    _write_receipt(tmp_path, options % first)
    assert _check(site, tmp_path).newest_version == "0.2.0"
    _write_receipt(tmp_path, options % f"{site.base_url}/missing/")
    assert _check(site, tmp_path).newest_version == "0.9.0"


def test_a_failing_private_index_is_never_skipped(tmp_path, site):
    site.serve_status("/private/artalized/", 500)
    default = site.serve_json_index("/default", [wheel("0.9.0")])
    _write_receipt(
        tmp_path,
        f'index = [{{ url = "{site.base_url}/private" }}, {{ url = "{default}", default = true }}]',
    )
    result = _check(site, tmp_path)
    assert result.newest_version is None
    assert "HTTP 500" in result.unavailable_reason


def test_pip_combines_all_its_indexes(tmp_path, site):
    first = site.serve_json_index("/first", [wheel("0.2.0")])
    extra = site.serve_json_index("/extra", [wheel("0.9.0")])
    _write_pipx_metadata(tmp_path, "-i", first, "--extra-index-url", extra)
    assert _check(site, tmp_path).newest_version == "0.9.0"


def test_a_version_the_manifest_does_not_list_has_an_unknown_api_major(tmp_path, site):
    _write_receipt(tmp_path, f'index-url = "{site.serve_json_index("/simple", [wheel("0.5.0")])}"')
    result = _check(site, tmp_path)
    assert result.newest_version == "0.5.0"
    assert result.newest_public_api_major is None
    assert "0.5.0" in result.newest_public_api_major_reason


@pytest.mark.parametrize("body", [b"[]", b'{"files": 3}', b"\xff\xfe", b"[" * 200_000])
def test_a_malformed_index_answer_is_reported_not_raised(tmp_path, site, body):
    site.serve("/simple/artalized/", body, "application/vnd.pypi.simple.v1+json")
    _write_receipt(tmp_path, f'index-url = "{site.base_url}/simple"')
    result = _check(site, tmp_path)
    assert result.newest_version is None
    assert result.unavailable_reason


# --- credentials ----------------------------------------------------------------------------

SECRETS = ("alice", "hunter2", "query-token")


def test_redaction_removes_user_info_and_query():
    secret_url = "https://alice:hunter2@index.example:8443/simple/?token=query-token#hunter2"
    assert redact_index_url(secret_url) == "https://index.example:8443/simple/"
    assert "hunter2" not in redact_index_url("https://alice:hun/hunter2@index.example/simple")


def _record_in_uv_receipt(home: Path, url: str) -> dict[str, str]:
    _write_receipt(home, f'index-url = "{url}"')
    return {}


def _record_in_uv_file(home: Path, url: str) -> dict[str, str]:
    _write_receipt(home)
    _write_config(home, "uv", "uv.toml", f'index-url = "{url}"')
    return {}


def _record_in_uv_variable(home: Path, url: str) -> dict[str, str]:
    _write_receipt(home)
    return {"UV_DEFAULT_INDEX": url}


def _record_in_pipx_metadata(home: Path, url: str) -> dict[str, str]:
    _write_pipx_metadata(home, "--index-url", url)
    return {}


def _record_in_pip_file(home: Path, url: str) -> dict[str, str]:
    _write_pipx_metadata(home)
    _write_config(home, "pip", "pip.conf", f"[global]\nindex-url = {url}\n")
    return {}


def _record_in_pip_variable(home: Path, url: str) -> dict[str, str]:
    _write_pipx_metadata(home)
    return {"PIP_INDEX_URL": url}


@pytest.mark.parametrize("answer", ["answers", "refuses", "unreachable"])
@pytest.mark.parametrize(
    "record",
    [
        _record_in_uv_receipt,
        _record_in_uv_file,
        _record_in_uv_variable,
        _record_in_pipx_metadata,
        _record_in_pip_file,
        _record_in_pip_variable,
    ],
)
def test_index_credentials_are_sent_but_never_shown(tmp_path, site, caplog, record, answer):
    caplog.set_level(logging.DEBUG)
    host = site.base_url.removeprefix("http://")
    site.serve_json_index("/simple", [wheel("0.2.0")])
    if answer == "refuses":
        site.serve_status("/simple/artalized/", 401)
    if answer == "unreachable":
        host = "127.0.0.1:1"
    url = f"http://alice:hunter2@{host}/simple/?token=query-token"
    result = _check(site, tmp_path, **record(tmp_path, url))
    if answer == "unreachable":
        assert result.unavailable_reason
    else:
        assert ("/simple/artalized/?token=query-token", "Basic YWxpY2U6aHVudGVyMg==") in (
            site.requests
        )
        assert (result.newest_version == "0.2.0") == (answer == "answers")
    shown = repr(result) + caplog.text + repr(resolve_package_indexes(tmp_path, _environ(tmp_path)))
    assert [secret for secret in SECRETS if secret in shown] == []


@pytest.mark.parametrize("source", ["variables", "configuration", "netrc"])
def test_credentials_uv_left_out_of_its_receipt_are_found_again(tmp_path, site, source):
    index_url = site.serve_json_index("/simple", [wheel("0.2.0")])
    _write_receipt(
        tmp_path, f'index = [{{ name = "my-index", url = "{index_url}", default = true }}]'
    )
    variables = {}
    if source == "variables":
        variables = {"UV_INDEX_MY_INDEX_USERNAME": "alice", "UV_INDEX_MY_INDEX_PASSWORD": "hunter2"}
    elif source == "configuration":
        secret_url = index_url.replace("http://", "http://alice:hunter2@")
        _write_config(tmp_path, "uv", "uv.toml", f'index-url = "{secret_url}"')
    else:
        netrc_file = tmp_path / ".netrc"
        netrc_file.write_text("machine 127.0.0.1 login alice password hunter2\n")
        netrc_file.chmod(0o600)
    assert _check(site, tmp_path, **variables).newest_version == "0.2.0"
    assert ("/simple/artalized/", "Basic YWxpY2U6aHVudGVyMg==") in site.requests


def test_a_redirect_to_another_host_does_not_receive_the_credentials(tmp_path, site):
    with update_site() as other_site:
        other_site.serve_json_index("/simple", [wheel("0.2.0")])
        site.serve_status(
            "/simple/artalized/", 302, Location=f"{other_site.base_url}/simple/artalized/"
        )
        secret_url = site.base_url.replace("http://", "http://alice:hunter2@")
        _write_receipt(tmp_path, f'index-url = "{secret_url}/simple"')
        assert _check(site, tmp_path).newest_version == "0.2.0"
        assert other_site.requests == [("/simple/artalized/", None)]


def test_the_manifest_covers_a_pre_release(tmp_path, site):
    site.serve_manifest(PRIVATE_KEY, manifest_body({"1.0.0rc2": 3}))
    _write_receipt(
        tmp_path, f'index-url = "{site.serve_json_index("/simple", [wheel("1.0.0rc2")])}"'
    )
    assert _check(site, tmp_path, "1.0.0rc1").newest_public_api_major == 3


def test_a_name_lookup_that_hangs_does_not_hold_up_the_check(tmp_path, site, monkeypatch):
    # No socket timeout covers the lookup, and a caller waits for the whole check.
    released = threading.Event()

    def hang(*_arguments, **_options):
        released.wait(10)
        raise OSError("released")

    monkeypatch.setattr(socket, "getaddrinfo", hang)
    started = time.monotonic()
    try:
        result = check_for_updates(
            "0.1.0",
            settings_files=(),
            prefix=tmp_path,
            environ=_environ(tmp_path),
            manifest_url=site.manifest_url,
            public_key=PUBLIC_KEY,
            timeout_seconds=0.2,
        )
        elapsed = time.monotonic() - started
    finally:
        released.set()
    assert elapsed < 3
    assert result.unavailable_reason == "the package index did not answer in time"


# --- the setting that switches the check off ------------------------------------------------


@pytest.fixture
def outbound(monkeypatch):
    """Refuses and records every name lookup and connection. The check turns an error into an
    answer, so only the record shows an attempt."""
    attempts = []

    def refuse(*arguments, **_options):
        attempts.append(arguments)
        raise OSError("no request is allowed in this test")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    return attempts


def _settings_files(home: Path) -> tuple[Path, Path]:
    return home / "server.json", home / "registered-service.json"


@pytest.mark.parametrize(
    "content",
    [
        b'{"update_check": false}',
        b'{"update_check": "false"}',
        b'{"update_check": null}',
        b'{"update_check": true',
        b"[]",
        b"\xff\xfe",
        None,
    ],
)
@pytest.mark.parametrize("switched_off_in", [0, 1])
def test_no_request_leaves_when_either_file_is_off_or_unreadable(
    tmp_path, site, outbound, switched_off_in, content
):
    _write_receipt(tmp_path, f'index-url = "{site.base_url}/simple"')
    files = _settings_files(tmp_path)
    files[1 - switched_off_in].write_text('{"update_check": true}')
    if content is None:
        files[switched_off_in].mkdir()  # reading a directory fails for every user, also for root
    else:
        files[switched_off_in].write_bytes(content)
    result = _check(site, tmp_path, settings_files=files)
    assert outbound == []
    assert result.switched_off
    assert (result.newest_version, result.unavailable_reason) == (None, None)
    assert result.cannot_upgrade_reason is UpgradeBlocker.UPDATE_CHECK_OFF
    assert (result.running_version, result.install_method) == ("0.1.0", InstallMethod.UV_TOOL)
    assert "uv tool install --upgrade artalized" in result.manual_steps[0]


@pytest.mark.parametrize("content", [None, "{}", '{"update_check": true}'])
def test_the_check_is_on_unless_a_file_switches_it_off(tmp_path, site, outbound, content):
    _write_receipt(tmp_path, f'index-url = "{site.base_url}/simple"')
    files = _settings_files(tmp_path)
    if content is not None:
        for file in files:
            file.write_text(content)
    assert not _check(site, tmp_path, settings_files=files).switched_off
    assert outbound, "the guard must see the requests of a check that is on"

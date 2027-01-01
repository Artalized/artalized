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

"""Unit tests for .artalized/server.json loading and discovery (REQ-PIPELINE-044 AC-009/AC-010)."""

import json

import pytest

from artalized_server.auth_mode import AuthMode
from artalized_server.server_config import (
    ServerConfig,
    ServerConfigError,
    find_server_config_path,
    load_server_config,
)


def test_none_path_returns_defaults():
    assert load_server_config(None) == ServerConfig(
        host=None,
        hitl_interval=None,
        allowed_accounts=None,
        owner_email=None,
        no_auth=False,
        auth_mode=None,
    )


def test_empty_object_returns_defaults(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{}")
    cfg = load_server_config(p)
    assert cfg.no_auth is False
    assert cfg.host is None
    assert cfg.hitl_interval is None
    assert cfg.allowed_accounts is None
    assert cfg.owner_email is None
    assert cfg.auth_mode is None


def test_full_config_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(
        json.dumps(
            {
                "host": "127.0.0.1",
                "hitl_interval": 5,
                "allowed_accounts": ["a@b.com", " c@d.com "],
                "owner_email": "owner@x.com",
                "owner_subject": "owner-sub-123",
                "no_auth": True,
                "auth_mode": "api-key",
            }
        )
    )
    cfg = load_server_config(p)
    assert cfg.host == "127.0.0.1"
    assert cfg.hitl_interval == 5
    assert cfg.allowed_accounts == frozenset({"a@b.com", "c@d.com"})
    assert cfg.owner_email == "owner@x.com"
    assert cfg.owner_subject == "owner-sub-123"
    assert cfg.no_auth is True
    assert cfg.auth_mode is AuthMode.API_KEY


def test_owner_subject_must_be_string(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"owner_subject": 123}))
    with pytest.raises(ServerConfigError, match="'owner_subject' must be a string"):
        load_server_config(p)


def test_no_auth_true_alone(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"no_auth": True}))
    assert load_server_config(p).no_auth is True


def test_invalid_json_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{not json")
    with pytest.raises(ServerConfigError, match="not valid JSON"):
        load_server_config(p)


def test_non_object_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps([1, 2, 3]))
    with pytest.raises(ServerConfigError, match="must contain a JSON object"):
        load_server_config(p)


def test_unknown_key_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"bogus": 1}))
    with pytest.raises(ServerConfigError, match="unknown key"):
        load_server_config(p)


def test_no_auth_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"no_auth": "yes"}))
    with pytest.raises(ServerConfigError, match="'no_auth' must be a boolean"):
        load_server_config(p)


def test_hitl_interval_bool_rejected(tmp_path):
    # bool is a subclass of int; `true` must not silently read as 1.
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"hitl_interval": True}))
    with pytest.raises(ServerConfigError, match="'hitl_interval' must be an integer"):
        load_server_config(p)


def test_allowed_accounts_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"allowed_accounts": "a@b.com"}))
    with pytest.raises(ServerConfigError, match="'allowed_accounts' must be a list"):
        load_server_config(p)


def test_host_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"host": 8080}))
    with pytest.raises(ServerConfigError, match="'host' must be a string"):
        load_server_config(p)


def test_empty_allowed_accounts_list_admits_nobody_else(tmp_path):
    # The owner always gets in, so an empty list means "nobody but the owner".
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"allowed_accounts": []}))
    assert load_server_config(p).allowed_accounts == frozenset()


def test_blank_only_allowed_accounts_admits_nobody_else(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"allowed_accounts": ["", "   "]}))
    assert load_server_config(p).allowed_accounts == frozenset()


def test_empty_owner_email_preserved_as_empty_string(tmp_path):
    # "" is a valid JSON string; the loader passes it through (it never matches
    # a real verified email, so it cannot grant owner rights).
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"owner_email": ""}))
    assert load_server_config(p).owner_email == ""


def test_auth_mode_oauth_personal_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"auth_mode": "oauth-personal"}))
    assert load_server_config(p).auth_mode is AuthMode.OAUTH_PERSONAL


def test_auth_mode_api_key_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"auth_mode": "api-key"}))
    assert load_server_config(p).auth_mode is AuthMode.API_KEY


def test_auth_mode_invalid_value_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"auth_mode": "personal"}))
    with pytest.raises(ServerConfigError, match="Invalid auth mode"):
        load_server_config(p)


def test_auth_mode_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"auth_mode": 1}))
    with pytest.raises(ServerConfigError, match="'auth_mode' must be a string"):
        load_server_config(p)


def test_discovery_finds_server_json_via_artalized_anchor(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").touch()
    (tmp_path / ".artalized").mkdir()
    cfg_path = tmp_path / ".artalized" / "server.json"
    cfg_path.write_text(json.dumps({"no_auth": True}))
    sub = tmp_path / "a" / "b"
    sub.mkdir(parents=True)
    found = find_server_config_path(sub, None)
    assert found == cfg_path
    assert load_server_config(found).no_auth is True


def test_discovery_returns_none_when_absent(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").touch()
    (tmp_path / ".artalized").mkdir()
    assert find_server_config_path(tmp_path, None) is None


def test_discovery_with_explicit_config_dir(tmp_path):
    (tmp_path / ".artalized").mkdir()
    cfg_path = tmp_path / ".artalized" / "server.json"
    cfg_path.write_text(json.dumps({"host": "127.0.0.1"}))
    found = find_server_config_path(tmp_path, tmp_path)
    assert found == cfg_path


# REQ-SERVER-027: registration policy + registration allowlist server-config keys.


def test_registration_policy_absent_defaults_to_none(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{}")
    cfg = load_server_config(p)
    assert cfg.registration_policy is None
    assert cfg.registration_allowlist is None


def test_registration_policy_valid_modes_parsed(tmp_path):
    from artalized_server.registration_policy import RegistrationPolicy

    for value, expected in [
        ("owner-only", RegistrationPolicy.OWNER_ONLY),
        ("allowlisted", RegistrationPolicy.ALLOWLISTED),
        ("open", RegistrationPolicy.OPEN),
    ]:
        p = tmp_path / "server.json"
        p.write_text(json.dumps({"registration_policy": value}))
        assert load_server_config(p).registration_policy is expected


def test_registration_policy_invalid_raises_naming_offending_value(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"registration_policy": "everyone"}))
    with pytest.raises(ServerConfigError) as exc:
        load_server_config(p)
    assert "everyone" in str(exc.value)


def test_registration_policy_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"registration_policy": 3}))
    with pytest.raises(ServerConfigError):
        load_server_config(p)


def test_registration_allowlist_parsed_and_trimmed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"registration_allowlist": ["a@b.com", " c@d.com ", ""]}))
    cfg = load_server_config(p)
    assert cfg.registration_allowlist == frozenset({"a@b.com", "c@d.com"})


def test_registration_allowlist_empty_coerces_to_none(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"registration_allowlist": ["", "  "]}))
    assert load_server_config(p).registration_allowlist is None


def test_registration_allowlist_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"registration_allowlist": "a@b.com"}))
    with pytest.raises(ServerConfigError):
        load_server_config(p)


# REQ-PLATFORM-045: remote_access server-config key.


def test_remote_access_absent_defaults_to_false(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{}")
    assert load_server_config(p).remote_access is False


def test_remote_access_true_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"remote_access": True}))
    assert load_server_config(p).remote_access is True


def test_remote_access_wrong_type_raises(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"remote_access": "yes"}))
    with pytest.raises(ServerConfigError, match="'remote_access' must be a boolean"):
        load_server_config(p)


# REQ-PLATFORM-050: managed-tunnel server-config keys.


def test_tunnel_keys_default_absent(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{}")
    config = load_server_config(p)
    assert (config.tunnel, config.tunnel_name, config.tunnel_hostname) == (None, None, None)
    assert config.tunnel_quick is False
    assert config.tunnel_credentials_file is None


def test_tunnel_keys_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(
        json.dumps(
            {
                "tunnel": "cloudflare",
                "tunnel_name": "n",
                "tunnel_hostname": "h.example.com",
                "tunnel_quick": True,
                "tunnel_credentials_file": "/c.json",
            }
        )
    )
    config = load_server_config(p)
    assert config.tunnel == "cloudflare"
    assert config.tunnel_name == "n"
    assert config.tunnel_hostname == "h.example.com"
    assert config.tunnel_quick is True
    assert config.tunnel_credentials_file == "/c.json"


@pytest.mark.parametrize(
    ("key", "value", "fragment"),
    [
        ("tunnel", 5, "'tunnel' must be a string"),
        ("tunnel", "tailscale", "cloudflare"),
        ("tunnel_name", 1, "'tunnel_name' must be a string"),
        ("tunnel_hostname", 1, "'tunnel_hostname' must be a string"),
        ("tunnel_credentials_file", 1, "'tunnel_credentials_file' must be a string"),
        ("tunnel_quick", "yes", "'tunnel_quick' must be a boolean"),
    ],
)
def test_tunnel_keys_wrong_type_raises(tmp_path, key, value, fragment):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({key: value}))
    with pytest.raises(ServerConfigError, match=fragment):
        load_server_config(p)


# REQ-PIPELINE-123: the operator opt-in for the watchdog integration pipeline.


def test_watchdog_integration_defaults_to_off(tmp_path):
    p = tmp_path / "server.json"
    p.write_text("{}")
    assert load_server_config(p).watchdog_integration is False
    assert load_server_config(None).watchdog_integration is False


def test_watchdog_integration_parsed(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"watchdog_integration": True}))
    assert load_server_config(p).watchdog_integration is True


@pytest.mark.parametrize("value", ["yes", 1, None, []])
def test_watchdog_integration_wrong_type_raises(tmp_path, value):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"watchdog_integration": value}))
    with pytest.raises(ServerConfigError, match="'watchdog_integration' must be a boolean"):
        load_server_config(p)


# REQ-PLATFORM-081: the setting that switches the update check off.


@pytest.mark.parametrize(("content", "expected"), [({}, True), ({"update_check": False}, False)])
def test_update_check_is_on_unless_switched_off(tmp_path, content, expected):
    p = tmp_path / "server.json"
    p.write_text(json.dumps(content))
    assert load_server_config(p).update_check is expected


@pytest.mark.parametrize("value", ["false", 0, None])
def test_update_check_wrong_type_raises(tmp_path, value):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"update_check": value}))
    with pytest.raises(ServerConfigError, match="'update_check' must be a boolean"):
        load_server_config(p)


def test_additional_google_client_ids_are_read(tmp_path):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"additional_google_client_ids": [" add-on.example "]}))
    assert load_server_config(p).additional_google_client_ids == ("add-on.example",)


@pytest.mark.parametrize("value", ["add-on", [1], [""], [" "]])
def test_unusable_additional_google_client_ids_raise(tmp_path, value):
    p = tmp_path / "server.json"
    p.write_text(json.dumps({"additional_google_client_ids": value}))
    with pytest.raises(ServerConfigError, match="additional_google_client_ids"):
        load_server_config(p)

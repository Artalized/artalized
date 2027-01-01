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

"""REQ-SERVER-039 AC-006/AC-007, REQ-UI-112 AC-003: node-history settings from config.toml [server]."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.history_blobs import blob_digest_of, blobs_total_bytes
from artalized_pipeline.history_config import (
    HistoryConfigError,
    HistorySettings,
    load_history_settings,
)
from artalized_pipeline.state import SQLiteStateStore


def test_absent_file_yields_defaults(tmp_path: Path) -> None:
    settings = load_history_settings(tmp_path / "missing.toml")
    assert settings == HistorySettings(1073741824, 65536, 5)


def test_overrides_are_read_from_server_table(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text(
        "[server]\nhistory_size_cap_bytes = 5000\nhistory_blob_threshold_bytes = 10\n"
    )
    assert load_history_settings(config) == HistorySettings(5000, 10, 5)


def test_analytics_min_sample_override_is_read(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nanalytics_min_sample = 12\n")
    assert load_history_settings(config).analytics_min_sample == 12


@pytest.mark.parametrize("bad_value", ["0", "-3", "true", '"5"', "2.5"])
def test_invalid_analytics_min_sample_is_rejected(tmp_path: Path, bad_value: str) -> None:
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\nanalytics_min_sample = {bad_value}\n")
    with pytest.raises(HistoryConfigError, match="analytics_min_sample"):
        load_history_settings(config)


@pytest.mark.parametrize("value", ["7", '"five"'])
def test_the_key_of_the_removed_per_run_audit_is_ignored(tmp_path: Path, value: str) -> None:
    """An existing configuration that still holds the key keeps loading."""
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\naudit_agent_sample = {value}\n")
    assert load_history_settings(config) == HistorySettings()


@pytest.mark.parametrize("key", ["history_size_cap_bytes", "history_blob_threshold_bytes"])
@pytest.mark.parametrize("bad_value", ["true", "-1", '"5"', "1.5"])
def test_invalid_values_are_rejected(tmp_path: Path, key: str, bad_value: str) -> None:
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\n{key} = {bad_value}\n")
    with pytest.raises(HistoryConfigError, match=key):
        load_history_settings(config)


def test_unparseable_file_is_rejected(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server\n")
    with pytest.raises(HistoryConfigError):
        load_history_settings(config)


def test_large_node_input_is_stored_by_reference_and_read_back(tmp_path: Path, monkeypatch) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nhistory_blob_threshold_bytes = 100\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    store = SQLiteStateStore(tmp_path / "state.db")
    store.set_variables(
        "run1", "nodes.a.input", [("big", "q" * 400, "string"), ("s", "x", "string")]
    )
    store.set_variable("run1", "other.scope", "big", "q" * 400, "string")

    conn = sqlite3.connect(tmp_path / "state.db")
    rows = dict(conn.execute("SELECT scope || '/' || key, value FROM run_variables").fetchall())
    conn.close()
    assert blob_digest_of(rows["nodes.a.input/big"]) is not None
    assert rows["nodes.a.input/s"] == "x"
    assert rows["other.scope/big"] == "q" * 400
    assert store.get_variable("run1", "nodes.a.input", "big") == "q" * 400
    assert store.list_variables("run1", "nodes.a.input")["big"] == "q" * 400
    assert store.list_run_variables("run1", ["nodes.a.input"])[0]["value"] in {"q" * 400, "x"}
    assert blobs_total_bytes(tmp_path / "blobs") == 400


def test_or_defaults_degrades_on_invalid_config(tmp_path: Path) -> None:
    from artalized_pipeline.history_config import load_history_settings_or_defaults

    config = tmp_path / "config.toml"
    config.write_text("[server]\nhistory_blob_threshold_bytes = -5\n")
    assert load_history_settings_or_defaults(config) == HistorySettings()


def test_store_constructors_survive_a_config_typo(tmp_path: Path, monkeypatch) -> None:
    from artalized_pipeline.identity import IdentityStore
    from artalized_pipeline.state import SQLiteStateStore

    config = tmp_path / "config.toml"
    config.write_text("[server\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    SQLiteStateStore(tmp_path / "a" / "state.db")
    IdentityStore(tmp_path / "b" / "state.db")


def test_injected_threshold_wins_over_config(tmp_path: Path, monkeypatch) -> None:
    from artalized_pipeline.state import SQLiteStateStore

    config = tmp_path / "config.toml"
    config.write_text("[server]\nhistory_blob_threshold_bytes = 5\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    store = SQLiteStateStore(tmp_path / "state.db", blob_threshold_bytes=10_000)
    store.set_variable("r", "nodes.a.input", "k", "v" * 100, "string")
    assert not (tmp_path / "blobs").exists()


def test_replay_sample_settings_default_to_three_and_twenty(tmp_path: Path) -> None:
    settings = load_history_settings(tmp_path / "missing.toml")
    assert (settings.replay_default_samples, settings.replay_max_samples) == (3, 20)


def test_replay_sample_settings_overrides_are_read(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nreplay_default_samples = 5\nreplay_max_samples = 8\n")
    settings = load_history_settings(config)
    assert (settings.replay_default_samples, settings.replay_max_samples) == (5, 8)


@pytest.mark.parametrize("key", ["replay_default_samples", "replay_max_samples"])
@pytest.mark.parametrize("bad_value", ["0", "-3", "true", '"5"', "2.5"])
def test_invalid_replay_sample_setting_is_rejected(
    tmp_path: Path, key: str, bad_value: str
) -> None:
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\n{key} = {bad_value}\n")
    with pytest.raises(HistoryConfigError, match=key):
        load_history_settings(config)


def test_replay_default_above_maximum_is_rejected(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nreplay_default_samples = 9\nreplay_max_samples = 4\n")
    with pytest.raises(HistoryConfigError, match="replay_default_samples"):
        load_history_settings(config)

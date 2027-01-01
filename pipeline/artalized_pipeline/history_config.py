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

"""Node-history settings from `~/.artalized/config.toml` `[server]` (REQ-SERVER-039, REQ-UI-112).

The size cap and the blob threshold live in the per-user config file, beside
the other `[server]` keys, and are read by both the engine (which writes blobs)
and the server (which prunes and reports). `analytics_min_sample` is the
smallest execution count per side a definition comparison needs before it
reports a delta. `replay_default_samples` and `replay_max_samples`
(REQ-PIPELINE-108) are how many samples per side a node replay takes when the
request names none, and the most it may ask for. `generated_pack_unused_days`
(REQ-PLATFORM-077) is how long a generated pack key that no run holds may go unresolved before
retention collects it. Missing file or keys fall back to the defaults.
"""

from __future__ import annotations

import logging
import tomllib
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

_LOGGER = logging.getLogger(__name__)

DEFAULT_HISTORY_SIZE_CAP_BYTES = 1073741824
DEFAULT_HISTORY_BLOB_THRESHOLD_BYTES = 65536
DEFAULT_ANALYTICS_MIN_SAMPLE = 5
DEFAULT_REPLAY_DEFAULT_SAMPLES = 3
DEFAULT_REPLAY_MAX_SAMPLES = 20
DEFAULT_GENERATED_PACK_UNUSED_DAYS = 30
_SIZE_CAP_KEY = "history_size_cap_bytes"
_BLOB_THRESHOLD_KEY = "history_blob_threshold_bytes"
_MIN_SAMPLE_KEY = "analytics_min_sample"
_REPLAY_DEFAULT_SAMPLES_KEY = "replay_default_samples"
_REPLAY_MAX_SAMPLES_KEY = "replay_max_samples"
_GENERATED_PACK_UNUSED_DAYS_KEY = "generated_pack_unused_days"


class HistoryConfigError(ValueError):
    """Raised when config.toml cannot be parsed or a history key is invalid."""


@dataclass(frozen=True)
class HistorySettings:
    size_cap_bytes: int = DEFAULT_HISTORY_SIZE_CAP_BYTES
    blob_threshold_bytes: int = DEFAULT_HISTORY_BLOB_THRESHOLD_BYTES
    analytics_min_sample: int = DEFAULT_ANALYTICS_MIN_SAMPLE
    replay_default_samples: int = DEFAULT_REPLAY_DEFAULT_SAMPLES
    replay_max_samples: int = DEFAULT_REPLAY_MAX_SAMPLES
    generated_pack_unused_days: int = DEFAULT_GENERATED_PACK_UNUSED_DAYS


def default_user_config_path() -> Path:
    return Path.home() / ".artalized" / "config.toml"


def _integer_setting(path: Path, section: dict, key: str, default: int, minimum: int) -> int:
    """Read one `[server]` integer, rejecting a non-integer or a value below `minimum`."""
    raw = section.get(key, default)
    # bool is a subclass of int -- reject it so `true` is not read as 1.
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < minimum:
        qualifier = "positive" if minimum > 0 else "non-negative"
        raise HistoryConfigError(f"{path}: [server] '{key}' must be a {qualifier} integer")
    return raw


@lru_cache(maxsize=32)
def _load_cached(path_text: str, modified_ns: int) -> HistorySettings:
    path = Path(path_text)
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise HistoryConfigError(f"{path}: cannot read config ({error})") from error
    server_section = data.get("server", {})
    if not isinstance(server_section, dict):
        raise HistoryConfigError(f"{path}: [server] must be a table")
    defaults = HistorySettings()
    replay_default_samples = _integer_setting(
        path, server_section, _REPLAY_DEFAULT_SAMPLES_KEY, defaults.replay_default_samples, 1
    )
    replay_max_samples = _integer_setting(
        path, server_section, _REPLAY_MAX_SAMPLES_KEY, defaults.replay_max_samples, 1
    )
    if replay_default_samples > replay_max_samples:
        raise HistoryConfigError(
            f"{path}: [server] '{_REPLAY_DEFAULT_SAMPLES_KEY}' ({replay_default_samples}) "
            f"must not exceed '{_REPLAY_MAX_SAMPLES_KEY}' ({replay_max_samples})"
        )
    return HistorySettings(
        size_cap_bytes=_integer_setting(
            path, server_section, _SIZE_CAP_KEY, defaults.size_cap_bytes, 0
        ),
        blob_threshold_bytes=_integer_setting(
            path, server_section, _BLOB_THRESHOLD_KEY, defaults.blob_threshold_bytes, 0
        ),
        analytics_min_sample=_integer_setting(
            path, server_section, _MIN_SAMPLE_KEY, defaults.analytics_min_sample, 1
        ),
        replay_default_samples=replay_default_samples,
        replay_max_samples=replay_max_samples,
        generated_pack_unused_days=_integer_setting(
            path,
            server_section,
            _GENERATED_PACK_UNUSED_DAYS_KEY,
            defaults.generated_pack_unused_days,
            1,
        ),
    )


def load_history_settings(config_path: Path | None = None) -> HistorySettings:
    """Return the retention settings, defaults when the file or keys are absent.

    Raises:
        HistoryConfigError: the file is unparseable, a retention key is not a
            non-negative integer, `analytics_min_sample`,
            `replay_default_samples`, `replay_max_samples` or `generated_pack_unused_days` is not a positive
            integer, or the replay default exceeds the replay maximum.
    """
    path = config_path if config_path is not None else default_user_config_path()
    try:
        modified_ns = path.stat().st_mtime_ns
    except OSError:
        return HistorySettings()
    return _load_cached(str(path), modified_ns)


def load_history_settings_or_defaults(config_path: Path | None = None) -> HistorySettings:
    """Return the retention settings, falling back to defaults on an invalid config.

    Strict validation belongs to server startup (`load_history_settings`). Code
    that runs mid-run (store constructors, retention) must not crash on a config
    typo that was edited after startup, so it degrades to the defaults and logs.
    """
    try:
        settings = load_history_settings(config_path)
    except HistoryConfigError as error:
        _LOGGER.warning("Ignoring invalid node-history config, using defaults: %s", error)
        settings = HistorySettings()
    return settings

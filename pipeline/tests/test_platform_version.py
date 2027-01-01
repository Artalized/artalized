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


"""Tests for the installed platform version lookup (REQ-PLATFORM-071 AC-002)."""

import pytest

from artalized_pipeline import platform_version


def _installed(versions: dict[str, str]):
    """A stand-in for importlib.metadata.version knowing only `versions`."""
    queried: list[str] = []

    def lookup(name: str) -> str:
        queried.append(name)
        if name not in versions:
            raise platform_version.PackageNotFoundError(name)
        return versions[name]

    return lookup, queried


def test_the_artalized_distribution_wins_over_the_component(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookup, queried = _installed({"artalized": "2.0.0", "artalized-server": "1.0.0"})
    monkeypatch.setattr(platform_version, "_installed_version", lookup)

    assert platform_version.installed_platform_version("artalized-server") == "2.0.0"
    assert queried == ["artalized"]


def test_a_development_checkout_falls_back_to_the_component(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookup, queried = _installed({"artalized-cli": "1.0.0"})
    monkeypatch.setattr(platform_version, "_installed_version", lookup)

    assert platform_version.installed_platform_version("artalized-cli") == "1.0.0"
    assert queried == ["artalized", "artalized-cli"]


def test_no_metadata_at_all_reports_the_unknown_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    lookup, _queried = _installed({})
    monkeypatch.setattr(platform_version, "_installed_version", lookup)

    assert platform_version.installed_platform_version("artalized-pipeline") == "0.0.0+unknown"

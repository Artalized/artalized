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


"""The running platform version, read from installed distribution metadata.

A release installs one distribution, `artalized`, holding the server, the engine and the CLI
(REQ-PLATFORM-071), so that is the name every entry point asks for first. A development checkout
installs the component distributions instead (`artalized-server`, `artalized-pipeline`,
`artalized-cli`, editable), so each caller names its own component as the fallback. With neither
present -- source run directly, no metadata at all -- the version is the explicit
`0.0.0+unknown` marker, never an empty string.

The server and the CLI both depend on this package already, which is why the lookup lives here
rather than being repeated in each component.
"""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _installed_version

__all__ = ["PLATFORM_DISTRIBUTION", "UNKNOWN_VERSION", "installed_platform_version"]

#: The single distribution a release builds and an end user installs.
PLATFORM_DISTRIBUTION = "artalized"

#: Reported when no distribution metadata is installed at all.
UNKNOWN_VERSION = "0.0.0+unknown"


def installed_platform_version(component_distribution: str) -> str:
    """Return the installed platform version.

    Args:
        component_distribution: The caller's own development distribution name, consulted
            only when the `artalized` distribution is not installed.

    Returns:
        The version of the first installed distribution among `artalized` and
        `component_distribution`, else `UNKNOWN_VERSION`.
    """
    resolved = UNKNOWN_VERSION
    for distribution in (PLATFORM_DISTRIBUTION, component_distribution):
        try:
            resolved = _installed_version(distribution)
        except PackageNotFoundError:
            continue
        break
    return resolved

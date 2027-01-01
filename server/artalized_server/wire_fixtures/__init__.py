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

"""Server-captured wire fixtures, shipped as package data of the `artalized` distribution.

Each JSON file here is a reply the real server handlers produced, captured by a platform test
(set REGENERATE_UI_FIXTURES=1 to rewrite them from the live handlers; the default test run fails
when a file has drifted from the wire). Clients that mock the server in their own tests read
these files from the installed package of the platform version they pin, so a client fixture is
never invented by hand and never read from a platform checkout:

    python -c "from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR; print(WIRE_FIXTURE_DIR)"
"""

from pathlib import Path

WIRE_FIXTURE_DIR = Path(__file__).resolve().parent
"""Directory holding the `*_wire.json` fixtures of this installed platform version."""

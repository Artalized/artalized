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

"""The publisher signing module is mirrored between the two packages."""

from pathlib import Path


def test_the_publisher_signing_module_matches_the_engine_copy_byte_for_byte() -> None:
    """The server and engine copies must not drift.

    The two packages cannot import each other, so the signing module is
    duplicated. Asserting byte equality turns any drift into a build failure
    rather than a behavioural divergence discovered at runtime, when the
    engine would accept a signature the server refuses (or the reverse).
    """
    repo_root = Path(__file__).resolve().parents[2]
    server_copy = repo_root / "server" / "artalized_server" / "publisher_signing.py"
    engine_copy = repo_root / "pipeline" / "artalized_pipeline" / "publisher_signing.py"

    assert server_copy.read_text() == engine_copy.read_text()

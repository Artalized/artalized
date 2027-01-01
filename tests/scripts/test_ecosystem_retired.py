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

"""AC-007 regression gate: doc/ecosystem.md is retired, not left stale next to the catalog.

Automates TC-007 (documentation-content verification) so the check runs as a
regression gate rather than a one-time manual read.
"""

from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ECOSYSTEM_DOC = _REPO_ROOT / "doc" / "ecosystem.md"


def test_ecosystem_doc_no_longer_carries_a_listing_table():
    text = _ECOSYSTEM_DOC.read_text()
    assert "| Pack | Publisher" not in text, (
        "doc/ecosystem.md still carries a pack/add-on listing table; "
        "AC-007 requires it be retired, not left stale alongside the catalog"
    )
    assert "Open a pull request adding a row" not in text, (
        "doc/ecosystem.md still instructs readers to open a PR to get listed"
    )


def test_ecosystem_doc_points_readers_to_the_catalog():
    text = _ECOSYSTEM_DOC.read_text()
    assert "catalog.md" in text, "doc/ecosystem.md must point readers to doc/catalog.md"
    assert (_REPO_ROOT / "doc" / "catalog.md").is_file()

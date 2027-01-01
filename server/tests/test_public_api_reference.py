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

"""The published API reference derives from the in-server classification.

These tests regenerate the marked sections of ``doc/public-addon-api.md`` from
the one machine-readable version constant and the one verb-classification map,
and fail when the published document has drifted. Fix a failure by running:

    uv run --project server python tools/generate_public_api_reference.py
"""

import re
from pathlib import Path

from artalized_server.capabilities import render_verb_classification
from artalized_server.public_api import PUBLIC_API_VERSION, render_version_block

REFERENCE_PATH = Path(__file__).resolve().parent.parent.parent / "doc" / "public-addon-api.md"


def _generated_section(document: str, name: str) -> str:
    pattern = re.compile(
        rf"<!-- generated:{re.escape(name)}:begin[^>]*-->\n(.*?)\n<!-- generated:{re.escape(name)}:end -->",
        re.DOTALL,
    )
    matches = pattern.findall(document)
    assert len(matches) == 1, f"expected exactly one generated:{name} region in {REFERENCE_PATH}"
    return matches[0]


class TestPublishedReferenceDerivation:
    def test_the_reference_exists(self):
        assert REFERENCE_PATH.is_file()

    def test_the_version_statement_matches_the_one_machine_readable_place(self):
        document = REFERENCE_PATH.read_text(encoding="utf-8")
        assert _generated_section(document, "public-api-version") == render_version_block()

    def test_the_verb_table_matches_the_classification(self):
        document = REFERENCE_PATH.read_text(encoding="utf-8")
        assert _generated_section(document, "verb-classification") == render_verb_classification()

    def test_no_stray_version_literal_contradicts_the_constant(self):
        # Example envelopes and profile documents may show the version value,
        # but they must show the current one: a stale literal in any published
        # document is a hand-maintained restatement that has already drifted.
        for path in sorted(REFERENCE_PATH.parent.glob("*.md")):
            document = path.read_text(encoding="utf-8")
            for literal in re.findall(r'"public_api_version":\s*"([^"]+)"', document):
                assert literal == PUBLIC_API_VERSION, path

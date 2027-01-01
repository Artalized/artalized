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

"""doc/design.md describes the referenced-pack declaration (REQ-PLATFORM-070 AC-006)."""

from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DESIGN = " ".join((_REPO_ROOT / "doc" / "design.md").read_text().split())

_DECLARATION_KEYS = ("`git`", "`ref`", "`checkout`")
_LAYER_NAMES = ("authored", "referenced", "fetched", "platform")


def test_design_describes_the_declaration_and_its_precedence() -> None:
    assert "REQ-PLATFORM-070" in _DESIGN
    assert ".artalized/dependencies.json" in _DESIGN
    for key in _DECLARATION_KEYS:
        assert key in _DESIGN
    stated_order = _DESIGN.split("layered **per file**", 1)[1][:200]
    positions = [stated_order.index(layer) for layer in _LAYER_NAMES]
    assert positions == sorted(positions)
    assert "ARTALIZED_AUTHORED_PACK_SOURCE" in _DESIGN

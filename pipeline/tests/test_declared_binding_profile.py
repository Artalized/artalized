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
"""A first-party pipeline somebody runs declares no binding profile, so its agents are real by default."""

from pathlib import Path

import yaml

PACKS = Path(__file__).resolve().parents[2] / "packs"

#: The try-it-without-a-model surface; every other first-party pipeline is run for its work.
DEMONSTRATION_PACKS = frozenset({"reference"})


def test_only_demonstration_packs_declare_a_binding_profile() -> None:
    shipped = [
        path
        for path in PACKS.glob("*/pipelines/*.yaml")
        if path.parts[-3] not in DEMONSTRATION_PACKS
    ]

    declaring = [
        path.name
        for path in shipped
        if "binding_profile" in yaml.safe_load(path.read_text())["pipeline"]
    ]

    assert shipped and declaring == []

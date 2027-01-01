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

"""The name and version grammar of the release distribution.

``scripts/release.py`` builds the artifact names from them and
the private overlap check finds the version in those names, so both load this module and
neither depends on the other for it.
"""

RELEASE_DISTRIBUTION = "artalized"

# PEP 440-ish subset this project actually uses: plain release segments, optional
# pre-release/dev suffix.
VERSION_PATTERN = r"\d+(?:\.\d+)*(?:(?:a|b|rc)\d+)?(?:\.post\d+)?(?:\.dev\d+)?"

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

"""The self-submitted disclosure every catalog entry carries.

A single constant, not a per-entry field: no publisher can opt out of it and no
submission can override it, because the catalog performs no review of what is
registered and must never let a listing imply otherwise.
"""

SELF_SUBMITTED_DISCLOSURE = (
    "This listing is self-submitted by its publisher. The catalog performs no "
    "review, no security audit, and gives no endorsement of the code it points to."
)

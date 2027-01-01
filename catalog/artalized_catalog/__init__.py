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

"""The marketplace catalog: a discovery layer for packs and add-ons, and nothing more.

A workspace declaration already carries everything an install needs -- an origin
and a digest -- so this package never touches installation. It exists solely so a
publisher can register a pack or an add-on through a self-service account and
submission flow, with no change to and no pull request against the Artalized core
repository, and so a consumer can search what has been registered and read the
trust signals each entry carries (digest, publisher identity, source link,
last-updated, download count).

See ``artalized_catalog.entries`` for the entry shape and ``artalized_catalog.api``
for the HTTP surface.
"""

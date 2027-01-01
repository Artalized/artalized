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

"""Scopes naming why the server resolves registrations to pipeline files.

Resolving a registration of a generated pack reaches the pack's content key. The key
costs a read of every file it covers, so the engine resolves it once inside a scope and
may serve a remembered key where the key only names a directory to list from. A run must
never start on a remembered key.

The server opens those scopes here, by intent, so no server module imports the engine's
key internals or has to know what the memo trusts:

* :func:`listing_resolution_scope` for a listing, a catalog read or a start-up loop over
  many registrations, where one resolved key serves them all;
* :func:`run_start_resolution_scope` for the resolution of the file a run starts from,
  which reads file contents.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from artalized_pipeline.generated_packs import generation_key_scope


@contextmanager
def listing_resolution_scope() -> Iterator[None]:
    """Resolve each generated pack's key at most once inside the body, remembered where valid."""
    with generation_key_scope():
        yield


@contextmanager
def run_start_resolution_scope() -> Iterator[None]:
    """Resolve the key of a run's pipeline file from file contents, never from the memo."""
    with generation_key_scope(trust_memo=False):
        yield

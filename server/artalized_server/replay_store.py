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

"""Server-side access to the replay comparison store (REQ-PIPELINE-108).

The implementation lives in `artalized_pipeline.replay_store` so the replay
worker, which only depends on the pipeline package, shares one store with the
server. This module keeps the server's import path stable.
"""

from artalized_pipeline.replay_store import (
    complete_comparison,
    create_comparison,
    ensure_replay_tables,
    find_comparison_id,
    get_comparison,
    list_comparisons,
    mark_running,
    record_sample,
)

__all__ = [
    "complete_comparison",
    "create_comparison",
    "ensure_replay_tables",
    "find_comparison_id",
    "get_comparison",
    "list_comparisons",
    "mark_running",
    "record_sample",
]

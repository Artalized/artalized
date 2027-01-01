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

"""The `kind` values of a DAG snapshot edge.

`data` is an ordering edge with no gate, `conditional` an ordering edge whose `input:` entry
carries a `when:` gate, and `retry` the back-edge of a node's `retry:` loop to its re-entry node.
A snapshot taken before edges carried a kind has edges without one; read those as `data`.
"""

EDGE_KIND_DATA = "data"
EDGE_KIND_CONDITIONAL = "conditional"
EDGE_KIND_RETRY = "retry"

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

"""A declared output the producer left unwritten resolves empty, never to the producer's whole output.

An optional typed output a node does not write has no value. Resolving
``${nodes.<id>.<key>}`` for it to the node's raw output channel instead hands
a consumer text that was never that output -- in a generated breakdown
pipeline, a dispatch agent's prose summary arrived as the ``MODE`` and the
park ``QUESTION`` of every run that left them unset.
"""

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline


def test_an_unwritten_optional_output_resolves_empty(tmp_path):
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "produce": {
                    "type": "script",
                    "command": "echo 'a summary the producer printed'; printf 'WRITTEN=yes\\n'",
                    "outputs": {
                        "WRITTEN": {"type": "string", "required": True},
                        "UNSET": {"type": "string", "required": False},
                    },
                },
                "consume": {
                    "type": "script",
                    "command": 'printf \'%s|%s\' "$WRITTEN" "$UNSET" > seen.txt; true',
                    "input": {
                        "written": "${nodes.produce.WRITTEN}",
                        "unset": "${nodes.produce.UNSET}",
                    },
                },
            }
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, "unwritten")

    run_pipeline("unwritten", pipeline_path, tmp_path, store)

    assert (tmp_path / "seen.txt").read_text() == "yes|"

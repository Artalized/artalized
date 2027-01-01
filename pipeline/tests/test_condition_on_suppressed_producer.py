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

"""An edge condition on a producer that never ran is evaluated, not ignored.

A consumer gated on ``nodes.<producer>.<key> == '<value>'`` must not run when
that producer was itself suppressed: the producer's value is empty, so the
condition is false. Before, the condition was only evaluated when the producer
completed, and a consumer that also read from another live producer ran on
that producer's activation alone -- in the generated breakdown pipeline, a
non-interactive halt suppressed the subphase selector and every subphase arm
ran before the halt.
"""

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline


def _pipeline(tmp_path):
    return h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "decide": {
                    "type": "script",
                    "command": "printf 'CHOICE=stop\\n'",
                    "outputs": {"CHOICE": {"type": "string", "required": True}},
                },
                "context": {
                    "type": "script",
                    "command": "printf 'VALUE=ctx\\n'",
                    "outputs": {"VALUE": {"type": "string", "required": True}},
                },
                "select": {
                    "type": "script",
                    "command": "printf 'SUBPHASE=arm\\n'",
                    "outputs": {"SUBPHASE": {"type": "string", "required": True}},
                    "input": {
                        "choice": {
                            "from": "${nodes.decide.CHOICE}",
                            "when": "nodes.decide.CHOICE != 'stop'",
                        },
                    },
                },
                "arm": {
                    "type": "script",
                    "command": "touch arm-ran; true",
                    "input": {
                        "value": "${nodes.context.VALUE}",
                        "when_arm": {
                            "from": "${nodes.select.SUBPHASE}",
                            "when": "nodes.select.SUBPHASE == 'arm'",
                        },
                    },
                },
            }
        ),
    )


def test_a_consumer_gated_on_a_suppressed_producer_does_not_run(tmp_path):
    h.write_model_mapping(tmp_path)
    pipeline_path = _pipeline(tmp_path)
    store = h.make_store(tmp_path)
    h.register(store, "suppressed-producer")

    run_pipeline("suppressed-producer", pipeline_path, tmp_path, store)

    assert not (tmp_path / "arm-ran").exists()


def test_an_ordered_condition_on_a_typed_suppressed_producer_suppresses_without_failing(tmp_path):
    # The suppressed producer's value is empty: an ordered comparison against it, and the JSON
    # decoding a number-typed output gets, must decide the condition false rather than fail the run.
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "decide": {
                    "type": "script",
                    "command": "printf 'CHOICE=stop\\n'",
                    "outputs": {"CHOICE": {"type": "string", "required": True}},
                },
                "context": {
                    "type": "script",
                    "command": "printf 'VALUE=ctx\\n'",
                    "outputs": {"VALUE": {"type": "string", "required": True}},
                },
                "count": {
                    "type": "script",
                    "command": "printf 'COUNT=3\\n'",
                    "outputs": {"COUNT": {"type": "number", "required": True}},
                    "input": {
                        "choice": {
                            "from": "${nodes.decide.CHOICE}",
                            "when": "nodes.decide.CHOICE != 'stop'",
                        },
                    },
                },
                "arm": {
                    "type": "script",
                    "command": "touch arm-ran; true",
                    "input": {
                        "value": "${nodes.context.VALUE}",
                        "when_many": {
                            "from": "${nodes.count.COUNT}",
                            "when": "nodes.count.COUNT > 0",
                        },
                    },
                },
            }
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, "suppressed-typed-producer")

    run_pipeline("suppressed-typed-producer", pipeline_path, tmp_path, store)

    assert not (tmp_path / "arm-ran").exists()

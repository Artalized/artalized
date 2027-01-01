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

"""A typed output above the environment-variable ceiling reaches a downstream script node (REQ-BUG-032).

The seam the bug crossed: an upstream node's typed output is the resolved input of a downstream
script node, and the engine's own dispatch (``run_pipeline``) resolves it and runs the node. A
direct call of the script executor would not cross the resolution step, so this test drives the
whole run. Before the fix the downstream node failed before it started with
"exceeding the 16384-byte environment-variable ceiling".
"""

import json

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import NodeRunStatus, RunStatus
from artalized_pipeline.runner import _ENV_VAR_MAX_BYTES

_PIPELINE_ID = "oversize-input-dispatch"
_PRODUCED_BYTES = 3 * _ENV_VAR_MAX_BYTES


def _pipeline(tmp_path):
    produce_script = (
        'python3 -c "import json, os; '
        f"json.dump({{'big': 'ab' * {_PRODUCED_BYTES // 2}}}, open(os.environ['ARTALIZED_OUTPUT_FILE'], 'w'))\""
    )
    consume_script = (
        'python3 -c "import json, os; '
        "received = json.load(open(os.environ['ARTALIZED_INPUT_FILE']))['payload']; "
        "json.dump({'received_bytes': str(len(received)), "
        "'env_variable_set': str('ARTALIZED_INPUT_payload' in os.environ).lower(), "
        "'omitted': os.environ.get('ARTALIZED_INPUT_OMITTED', 'unset')}, "
        "open(os.environ['ARTALIZED_OUTPUT_FILE'], 'w'))\""
    )
    return h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "produce": {
                    "type": "script",
                    "script": produce_script,
                    "outputs": {"big": {"type": "string", "required": True}},
                },
                "consume": {
                    "type": "script",
                    "script": consume_script,
                    "input": {"payload": "${nodes.produce.big}"},
                    "outputs": {
                        "received_bytes": {"type": "string", "required": True},
                        "env_variable_set": {"type": "string", "required": True},
                        "omitted": {"type": "string", "required": True},
                    },
                },
            },
            id=_PIPELINE_ID,
        ),
    )


def test_an_upstream_output_above_the_ceiling_reaches_the_downstream_script_whole(tmp_path):
    h.write_model_mapping(tmp_path)
    pipeline_path = _pipeline(tmp_path)
    store = h.make_store(tmp_path)
    h.register(store, _PIPELINE_ID)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(_PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=_PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=f"snap-{_PIPELINE_ID}",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)

    run_pipeline(
        _PIPELINE_ID,
        pipeline_path,
        tmp_path,
        store,
        run_id=run["id"],
        identity_store=identity_store,
        hitl_db_path=tmp_path / "identity.db",
    )

    node_runs = {nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}
    assert node_runs["consume"]["status"] == NodeRunStatus.COMPLETED.value
    recorded = json.loads(store.get_node_output(_PIPELINE_ID, "consume", run_id=run["id"]))
    assert recorded == {
        "received_bytes": str(_PRODUCED_BYTES),
        "env_variable_set": "false",
        "omitted": "payload",
    }

    notices = [
        chunk["content"]
        for chunk in identity_store.list_output_chunks(node_runs["consume"]["id"])
        if chunk["stream"] == "stderr"
    ]
    assert any("'payload' (%d bytes)" % _PRODUCED_BYTES in notice for notice in notices)

    producer_chunks = identity_store.list_output_chunks(node_runs["produce"]["id"])
    assert not any("ARTALIZED_INPUT_OMITTED" in chunk["content"] for chunk in producer_chunks)

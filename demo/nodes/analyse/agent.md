# analyse

Stub bundle for the `node-usage` demo pipeline's `analyse` contract
(REQ-PIPELINE-076). No real workflow implementation ships here -- like every
other demo `default.binding.yaml`'s `acme:<name>` resolution, this
contract's genuine agent behaviour is expected to come from a target
deployment with the acme pack installed. This empty bundle exists
solely so `_validate_node_agent_dir`'s workflow-directory check passes when
`node-usage.yaml`'s `binding_profile: default` is active (an empty node
directory satisfies that check -- see
`pipeline/tests/test_served_model_run_record.py`'s own docstring for the
same pattern), so the pipeline can validate and actually invoke the real
`claude` ai_tool to demonstrate genuine per-node token usage.

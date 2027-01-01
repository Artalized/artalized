#!/usr/bin/env python3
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

"""Project an agent node's ``context.md`` bundle from an authored workflow document.

Build tooling, not engine code. Unlike the fragment manifest a fragment-sourced
bundle comes from, a workflow document declares no
machine-readable manifest of its own -- so this CLI reads the document
directly, plus the two declarations that do exist in machine-readable form:
the pipeline YAML node's ``input:`` map (the declared input keys) and the
node bundle's own ``contract.json`` ``output`` map (the declared outputs, if
any). ``tools/node_bundle_projection.py`` does the actual rendering; this
file is the argv-facing wrapper around its ``project_from_workflow`` adapter.
"""

import argparse
import json
import sys
from pathlib import Path

import yaml

# node_bundle_projection is a sibling script module, not an installed package --
# make it importable regardless of how this file itself was loaded.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from node_bundle_projection import project_from_workflow  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workflow", required=True, help="Path to the authored workflow document")
    parser.add_argument("--pipeline", required=True, help="Path to the pipeline YAML declaring the node")
    parser.add_argument("--node", required=True, help="Id of the pipeline node whose input map to project")
    parser.add_argument("--out", required=True, help="Destination context.md path to write")
    args = parser.parse_args()

    workflow_path = Path(args.workflow)
    pipeline_path = Path(args.pipeline)
    out_path = Path(args.out)

    workflow_text = workflow_path.read_text()
    pipeline = yaml.safe_load(pipeline_path.read_text())
    # A mistyped --node, or a node declaring no input map, is a CLI usage
    # error like every other bad argument here -- not a bare KeyError
    # traceback out of the pipeline document's own nesting.
    nodes = (pipeline or {}).get("pipeline", {}).get("nodes")
    if not isinstance(nodes, dict):
        parser.error(f"{pipeline_path} declares no 'pipeline.nodes' mapping")
    if args.node not in nodes:
        parser.error(
            f"{pipeline_path} declares no node {args.node!r}; "
            f"it declares {', '.join(sorted(nodes)) or '(none)'}"
        )
    node_inputs = nodes[args.node].get("input")
    if not isinstance(node_inputs, dict):
        parser.error(f"node {args.node!r} in {pipeline_path} declares no 'input' map to project")

    # The declared outputs travel with the bundle itself, not with the
    # workflow document -- a workflow declares no output contract of its own.
    contract_path = out_path.parent / "contract.json"
    outputs = {}
    if contract_path.is_file():
        outputs = json.loads(contract_path.read_text()).get("output", {})

    # The exact invocation the reader ran, so the generated header names a
    # command that reproduces this file rather than a description of one.
    regenerate_with = (
        f"tools/project_node_bundle.py --workflow {args.workflow} "
        f"--pipeline {args.pipeline} --node {args.node} --out {args.out}"
    )

    bundle = project_from_workflow(workflow_text, regenerate_with, node_inputs, outputs)
    out_path.write_text(bundle)
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

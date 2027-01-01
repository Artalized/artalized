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

"""Finds the pipelines that call a given pipeline and the inputs each call passes.

The inputs are compared with the ones the callee declares, so a caller that still passes an input
the callee retired is reported. The documents are handed in already read, so the same comparison
runs over a working tree, over a revision pinned in a git object store, and over a fixture.
"""

from collections.abc import Iterable, Mapping

import yaml


def parsed_documents(sources: Mapping[str, str]) -> list[tuple[str, object]]:
    """Parse each YAML source, skipping the ones that are not valid YAML."""
    documents: list[tuple[str, object]] = []
    for path, text in sources.items():
        try:
            documents.append((path, yaml.safe_load(text)))
        except yaml.YAMLError:
            continue
    return documents


def pipeline_calls(
    documents: Iterable[tuple[str, object]], pipeline_id: str
) -> list[tuple[str, dict]]:
    """Every node that calls `pipeline_id`, as the document path and the inputs it passes."""
    calls: list[tuple[str, dict]] = []
    for path, document in documents:
        section = document.get("pipeline") if isinstance(document, dict) else None
        nodes = section.get("nodes") if isinstance(section, dict) else None
        if not isinstance(nodes, dict):
            continue
        for node in nodes.values():
            if (
                isinstance(node, dict)
                and str(node.get("pipeline", "")).rsplit(":", 1)[-1] == pipeline_id
            ):
                calls.append((str(path), node.get("inputs") or {}))
    return calls


def undeclared_inputs(
    calls: Iterable[tuple[str, dict]], declared: Iterable[str]
) -> list[tuple[str, list[str]]]:
    """The calls that pass an input the callee does not declare, with the inputs it does not."""
    declared_names = set(declared)
    return [
        (path, sorted(set(passed) - declared_names))
        for path, passed in calls
        if set(passed) - declared_names
    ]

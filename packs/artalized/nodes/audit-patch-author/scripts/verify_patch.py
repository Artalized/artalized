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

"""Check one authored patch and run its regression test (REQ-PIPELINE-109).

Reads the finding (`item`), the author's `edits` and `expected_results` and the author's reason from
`$ARTALIZED_INPUT_FILE`. A file name outside the item's `allowed_files` refuses the whole patch before
any file is written. A patch of a script, a helper or a contract gets a regression test with one case
per execution of the finding, which is run once on scratch copies of the installed files and once on
the patched ones. The scratch copies are removed afterwards: the server writes the patched copy.

A refused patch is an outcome, not a failure of this node, so the script exits 0 and says why.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT_KIND = "script"
HELPER_KIND = "helper"
CONTRACT_KIND = "contract"
EXTERNAL_SIDE_EFFECTS = "external"

TEMPLATE_FILE = "regression_test_template.py"
SPECIFICATION_PLACEHOLDER = 'SPECIFICATION: dict = json.loads("{}")\n'
SECONDS_PER_CASE = 60
TEST_OVERHEAD_SECONDS = 30
OUTPUT_TAIL_CHARACTERS = 4000

_FENCED_OUTPUTS = re.compile(
    r"^[ \t]*```json[ \t]*\r?\n(?P<body>.*?)\r?\n[ \t]*```[ \t]*$", re.DOTALL | re.MULTILINE
)


class UnusablePatch(Exception):
    """The authored patch cannot be used; the message is the reason."""


class NoRegressionTest(Exception):
    """The patch is usable but no deterministic test exists for it; the message is the reason."""


def decoded(value: object) -> object:
    """A node input as data: a structured output reaches a script as JSON text."""
    return json.loads(value) if isinstance(value, str) else value


def checked_edits(item: dict, edits: dict, author_reason: str) -> dict[str, str]:
    """The edits that change a file.

    Raises:
        UnusablePatch: there is no such edit, one names a file that may not be replaced, or a
            contract is no JSON object.
    """
    if not edits:
        raise UnusablePatch(f"the author returned no edit: {author_reason}")
    installed = {entry["name"]: entry for entry in item["files"]}
    replaceable = set(item["allowed_files"]) & set(installed)
    refused = sorted(set(edits) - replaceable)
    if refused:
        raise UnusablePatch(f"the patch names files it may not replace: {', '.join(refused)}")
    for name, content in edits.items():
        if not isinstance(content, str):
            raise UnusablePatch(f"the new content of {name} is no text")
        if installed[name]["kind"] == CONTRACT_KIND and not is_json_object(content):
            raise UnusablePatch(f"the new content of {name} is no JSON object")
    changed = {
        name: content for name, content in edits.items() if content != installed[name]["content"]
    }
    if not changed:
        raise UnusablePatch("the patch changes nothing: every file equals the installed one")
    return changed


def is_json_object(text: str) -> bool:
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    return isinstance(parsed, dict)


def tested_kinds(item: dict, edits: dict[str, str]) -> list[str]:
    """Which cases the test needs: script cases, contract cases or both.

    Raises:
        NoRegressionTest: the patch has no deterministic test.
    """
    changed = {entry["kind"] for entry in item["files"] if entry["name"] in edits}
    changes_script = bool(changed & {SCRIPT_KIND, HELPER_KIND})
    if changes_script and item["side_effects"] == EXTERNAL_SIDE_EFFECTS:
        raise NoRegressionTest(
            "the script declares side_effects: external, so it is not run outside a replay"
        )
    kinds = [SCRIPT_KIND] if changes_script else []
    if CONTRACT_KIND in changed:
        kinds.append(CONTRACT_KIND)
    if not kinds:
        raise NoRegressionTest(
            "the patch changes only a brief, which has no deterministic result to test"
        )
    return kinds


def test_cases(item: dict, kinds: list[str], expected_results: list) -> list[dict]:
    """One case per execution and tested kind.

    Raises:
        UnusablePatch: an execution has no usable expected result.
        NoRegressionTest: a contract has no recorded output to check.
    """
    expected_by_execution = {
        str(entry.get("execution")): entry for entry in expected_results if isinstance(entry, dict)
    }
    cases = []
    for position, execution in enumerate(item["executions"], start=1):
        expected = expected_by_execution.get(str(position), {})
        for kind in kinds:
            build = script_case if kind == SCRIPT_KIND else contract_case
            cases.append(
                {"kind": kind, "execution": position, **build(position, execution, expected)}
            )
    return cases


def script_case(position: int, execution: dict, expected: dict) -> dict:
    """The recorded inputs and the expected result; success alone is not a result to test."""
    result = {
        key: expected[key]
        for key, kind in (("exit_code", int), ("stdout", str), ("outputs", dict))
        if isinstance(expected.get(key), kind) and not isinstance(expected.get(key), bool)
    }
    if not ("stdout" in result or result.get("outputs") or result.get("exit_code")):
        raise UnusablePatch(f"the author gave no expected result for execution {position}")
    return {
        "resolved_inputs": execution["resolved_inputs"] or {},
        "stdin": execution.get("stdin") or "",
        "arguments": execution.get("arguments") or [],
        "stdout_output_keys": execution.get("stdout_output_keys") or [],
        "expected": result,
    }


def contract_case(position: int, execution: dict, expected: dict) -> dict:
    if not isinstance(expected.get("accepts"), bool):
        raise UnusablePatch(
            f"the author did not say whether the contract accepts the output of execution {position}"
        )
    outputs = recorded_outputs(execution.get("output") or "")
    if outputs is None:
        raise NoRegressionTest(
            f"execution {position} recorded no typed outputs the contract could be checked on"
        )
    return {"recorded_outputs": outputs, "accepts": expected["accepts"]}


def recorded_outputs(output: str) -> dict | None:
    """The typed outputs in a recorded output: a JSON object, or the last fenced one in a message."""
    fenced = [match.group("body") for match in _FENCED_OUTPUTS.finditer(output)]
    text = output if is_json_object(output) else (fenced or [""])[-1]
    outputs = None
    if is_json_object(text):
        outputs = {key: value for key, value in json.loads(text).items() if value is not None}
    return outputs


def render_test(item: dict, cases: list[dict]) -> str:
    """The regression test: the template with this finding's cases in it."""
    script = next((entry for entry in item["files"] if entry["kind"] == SCRIPT_KIND), None)
    specification = {
        "node_id": item["definition"].get("id") or item["node_identity"],
        "interpreter": item["definition"].get("interpreter"),
        "script_pack_path": (script["pack_path"] or script["name"]) if script else None,
        "cases": cases,
    }
    template = Path(__file__).with_name(TEMPLATE_FILE).read_text(encoding="utf-8")
    if template.count(SPECIFICATION_PLACEHOLDER) != 1:
        raise RuntimeError(f"{TEMPLATE_FILE} does not carry its placeholder exactly once")
    filled = f"SPECIFICATION: dict = json.loads(\n    {json.dumps(specification)!r}\n)\n"
    return template.replace(SPECIFICATION_PLACEHOLDER, filled)


def run_test(item: dict, test: str, case_count: int, edits: dict[str, str]) -> dict:
    """Run the test on scratch copies of the node's files with `edits` applied."""
    with tempfile.TemporaryDirectory() as directory:
        scratch = Path(directory)
        environment = {
            "PATH": os.environ.get("PATH", os.defpath),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
            "TMPDIR": directory,
        }
        helpers = {}
        for entry in item["files"]:
            file = scratch / entry["name"]
            file.write_text(edits.get(entry["name"], entry["content"]), encoding="utf-8")
            if entry["kind"] == SCRIPT_KIND:
                environment["NODE_REPAIR_SCRIPT"] = str(file)
            elif entry["kind"] == CONTRACT_KIND:
                environment["NODE_REPAIR_CONTRACT"] = str(file)
            elif entry["kind"] == HELPER_KIND:
                helpers[entry["pack_path"]] = str(file)
        if helpers:
            environment["NODE_REPAIR_HELPERS"] = json.dumps(helpers)
        test_file = scratch / "audit_patch_regression_test.py"
        test_file.write_text(test, encoding="utf-8")
        try:
            completed = subprocess.run(
                [sys.executable, "-I", str(test_file)],
                cwd=scratch,
                env=environment,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=SECONDS_PER_CASE * case_count + TEST_OVERHEAD_SECONDS,
                check=False,
            )
            exit_code, output = completed.returncode, completed.stdout + completed.stderr
        except subprocess.TimeoutExpired as error:
            exit_code, output = None, f"the test did not end within {error.timeout} seconds"
    return {
        "exit_code": exit_code,
        "passed": exit_code == 0,
        "output_tail": output[-OUTPUT_TAIL_CHARACTERS:],
    }


def verify(inputs: dict) -> dict:
    """The node's outputs for one authored patch."""
    item = decoded(inputs["item"])
    author_reason = inputs.get("author_reason") or ""
    outputs: dict = {"patch_id": item["patch_id"], "usable": False, "edits": {}}
    try:
        edits = checked_edits(item, decoded(inputs["edits"]), author_reason)
        kinds = tested_kinds(item, edits)
        cases = test_cases(item, kinds, decoded(inputs["expected_results"]))
        test = render_test(item, cases)
        outputs["results"] = {
            "installed": run_test(item, test, len(cases), {}),
            "patched": run_test(item, test, len(cases), edits),
        }
        outputs["regression_test"] = test
    except UnusablePatch as refusal:
        return {**outputs, "reason": str(refusal)}
    except NoRegressionTest as absence:
        outputs["absent_reason"] = str(absence)
    return {**outputs, "usable": True, "reason": author_reason, "edits": edits}


def main() -> int:
    inputs = json.loads(Path(os.environ["ARTALIZED_INPUT_FILE"]).read_text(encoding="utf-8"))
    outputs = verify(inputs)
    Path(os.environ["ARTALIZED_OUTPUT_FILE"]).write_text(json.dumps(outputs), encoding="utf-8")
    print(f"patch {outputs['patch_id']}: {'usable' if outputs['usable'] else 'not usable'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

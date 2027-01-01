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

"""Regression test of one audit patch, standard library only (REQ-PIPELINE-109).

Rendered by the `artalized:audit-patch-author` pipeline with one case per recorded execution of the
finding. A script case runs the script with the inputs that execution received and compares the
result with the expected one; a contract case checks whether the contract accepts the outputs that
execution recorded. The test passes only when every case passes, so it fails on the installed files
when at least one execution shows the defect.

The files under test come from the environment:

- NODE_REPAIR_SCRIPT: the script, for script cases.
- NODE_REPAIR_HELPERS: JSON object of pack-relative path to file, for the files the script runs or
  imports. A bare file name stands for `scripts/<file>`.
- NODE_REPAIR_CONTRACT: the contract, for contract cases.
- NODE_REPAIR_CWD: the directory to run the script in; a new empty one per case when unset.

Usage: NODE_REPAIR_SCRIPT=<file> python3 -I <this file>
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

SPECIFICATION: dict = json.loads("{}")

CASE_TIMEOUT_SECONDS = 60
INPUT_VARIABLE_LIMIT_BYTES = 16_384
SHOWN_CHARACTERS = 600


def shown(value: object) -> str:
    """A value as failure text, cut to a readable length."""
    text = repr(value)
    return text if len(text) <= SHOWN_CHARACTERS else text[:SHOWN_CHARACTERS] + "..."


def build_pack_root(root: Path) -> Path:
    """Lay the script and its helpers out as the pack does and return the script's place there."""
    helpers = json.loads(os.environ.get("NODE_REPAIR_HELPERS") or "{}")
    for pack_path, source in helpers.items():
        relative = pack_path if "/" in pack_path else f"scripts/{pack_path}"
        place_file(root, relative, source)
    source = os.environ["NODE_REPAIR_SCRIPT"]
    return place_file(root, SPECIFICATION["script_pack_path"], source)


def place_file(root: Path, relative: str, source: str) -> Path:
    target = root / relative
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"{relative} lies outside the pack root")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    target.chmod(0o755)
    return target


def script_environment(case: dict, scratch: Path, pack_root: Path, directory: Path) -> dict:
    """The channels the engine gives a script node, with none of the caller's own variables."""
    inputs = case["resolved_inputs"]
    input_file = scratch / "input.json"
    input_file.write_text(json.dumps(inputs), encoding="utf-8")
    environment = {
        "PATH": os.environ.get("PATH", os.defpath),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "HOME": str(scratch),
        "TMPDIR": str(scratch),
        "ARTALIZED_PACK_ROOT": str(pack_root),
        "ARTALIZED_WORKSPACE_ROOT": str(directory),
        "ARTALIZED_CONFIG_ROOT": str(directory / ".artalized"),
        "ARTALIZED_RUN_ID": "regression-test",
        "ARTALIZED_NODE_ID": SPECIFICATION["node_id"],
        "ARTALIZED_INPUT_FILE": str(input_file),
        "ARTALIZED_OUTPUT_FILE": str(scratch / "output.json"),
    }
    omitted = []
    for name, value in inputs.items():
        if len(value.encode("utf-8")) > INPUT_VARIABLE_LIMIT_BYTES:
            omitted.append(name)
        else:
            environment[f"ARTALIZED_INPUT_{name}"] = value
    if omitted:
        environment["ARTALIZED_INPUT_OMITTED"] = ",".join(omitted)
    return environment


def run_script(case: dict, scratch: Path) -> tuple[int, str, str, dict]:
    """Run the script as the engine would; return exit code, stdout, stderr and written outputs."""
    pack_root = scratch / "pack"
    script = build_pack_root(pack_root)
    directory = Path(os.environ.get("NODE_REPAIR_CWD") or scratch / "work")
    directory.mkdir(parents=True, exist_ok=True)
    environment = script_environment(case, scratch, pack_root, directory)
    command = [str(script), *case["arguments"]]
    if SPECIFICATION["interpreter"] == "platform":
        command.insert(0, sys.executable)
    process = subprocess.Popen(
        ["/bin/sh", "-c", shlex.join(command)],
        cwd=directory,
        env=environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
        start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(case["stdin"], timeout=CASE_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.communicate()
        raise
    return process.returncode, stdout, stderr, written_outputs(case, scratch, stdout)


def written_outputs(case: dict, scratch: Path, stdout: str) -> dict:
    """The typed outputs of the run: the output file, plus the keys read from the last line."""
    output_file = scratch / "output.json"
    text = output_file.read_text(encoding="utf-8") if output_file.is_file() else ""
    outputs = json.loads(text) if text.strip() else {}
    if not isinstance(outputs, dict):
        raise ValueError("the output file holds no JSON object")
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    for key in case["stdout_output_keys"]:
        outputs[key] = lines[-1] if lines else ""
    return outputs


def script_failures(case: dict) -> list[str]:
    """How the script's result differs from the expected one; empty when it does not."""
    with tempfile.TemporaryDirectory() as directory:
        exit_code, stdout, stderr, outputs = run_script(case, Path(directory))
    expected = case["expected"]
    failures = []
    if exit_code != expected.get("exit_code", 0):
        failures.append(
            f"exit code {exit_code}, expected {expected.get('exit_code', 0)}: {shown(stderr[-SHOWN_CHARACTERS:])}"
        )
    if "stdout" in expected and stdout.strip() != expected["stdout"].strip():
        failures.append(f"stdout {shown(stdout)}, expected {shown(expected['stdout'])}")
    for key, value in expected.get("outputs", {}).items():
        if key not in outputs:
            failures.append(f"output {key} was not written")
        elif outputs[key] != value:
            failures.append(f"output {key} is {shown(outputs[key])}, expected {shown(value)}")
    return failures


_TYPE_CHECKS = {
    "string": lambda value: isinstance(value, str),
    "boolean": lambda value: isinstance(value, bool),
    "number": lambda value: isinstance(value, (int, float)) and not isinstance(value, bool),
    "object": lambda value: isinstance(value, dict),
    "list": lambda value: isinstance(value, list),
    "enum": lambda value: isinstance(value, (str, int, float, bool)),
}


def field_problem(field: dict, value: object) -> str | None:
    """Why one value does not satisfy a field of the output block; None when it does."""
    declared_type = field["type"]
    problem = None
    if not _TYPE_CHECKS[declared_type](value):
        problem = f"{shown(value)} is no {declared_type}"
    elif declared_type == "enum" and value not in field["values"]:
        problem = f"{shown(value)} is none of {field['values']}"
    elif "pattern" in field and not re.fullmatch(field["pattern"], value):
        problem = f"{shown(value)} does not match {field['pattern']}"
    elif declared_type == "list" and field.get("items"):
        problems = [field_problem(field["items"], element) for element in value]
        problem = next((found for found in problems if found), None)
    return problem


def decoded_value(field: dict, value: object) -> object:
    """A value given as JSON text counts as the declared type it encodes, as in the engine."""
    result = value
    if isinstance(value, str) and field["type"] in ("list", "object", "number", "boolean"):
        try:
            decoded = json.loads(value)
        except ValueError:
            decoded = value
        if _TYPE_CHECKS[field["type"]](decoded):
            result = decoded
    return result


def contract_problems(output_block: dict, outputs: dict) -> list[str]:
    """Why a contract's `output` block refuses a set of outputs; empty when it accepts them."""
    problems = [f"output {key} is not declared" for key in outputs if key not in output_block]
    for key, field in output_block.items():
        if key in outputs:
            problem = field_problem(field, decoded_value(field, outputs[key]))
            if problem:
                problems.append(f"output {key}: {problem}")
        elif field.get("required", True):
            problems.append(f"required output {key} is missing")
    return problems


def contract_failures(case: dict) -> list[str]:
    """How the contract's answer to the recorded outputs differs from the expected one."""
    contract = json.loads(Path(os.environ["NODE_REPAIR_CONTRACT"]).read_text(encoding="utf-8"))
    problems = contract_problems(contract.get("output") or {}, case["recorded_outputs"])
    failures = []
    if case["accepts"] and problems:
        failures.append("the contract refuses the recorded output: " + "; ".join(problems))
    elif not case["accepts"] and not problems:
        failures.append("the contract accepts the recorded output, which it must refuse")
    return failures


def main() -> int:
    checks = {"script": script_failures, "contract": contract_failures}
    cases = SPECIFICATION["cases"]
    failed = 0
    for case in cases:
        try:
            failures = checks[case["kind"]](case)
        except Exception as error:  # a case that cannot run is a failed case, not a broken test
            failures = [f"{type(error).__name__}: {error}"]
        label = f"execution {case['execution']} ({case['kind']})"
        print(f"{label}: {'FAILED' if failures else 'passed'}")
        for failure in failures:
            print(f"  {failure}")
        failed += bool(failures)
    print(f"{len(cases) - failed} of {len(cases)} cases passed")
    return 1 if failed or not cases else 0


if __name__ == "__main__":
    sys.exit(main())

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

"""Behavioural contract of the demo pack's `validate.py` node script.

The demo is the living reference and the primary manual-testing surface, so
the resolved-input contract the engine hands a script node (REQ-PIPELINE-034
AC-001: the full resolved `input:` map, always available as JSON at
`$ARTALIZED_INPUT_FILE`) is pinned here rather than left to a manual demo run.

`development.yaml`'s `validate` node declares a single-entry `input:` map
(`upstream_output`), so the resolved input map carries just that one key;
`sub-validate.yaml`'s `check` node declares a multi-entry map (`analysis`,
`environment`, `strictness`, `analyser`). Both callers are read through the
identical `$ARTALIZED_INPUT_FILE` channel -- the discriminator is simply
whether the declared `analysis` parameter is present.
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_VALIDATE = _REPO_ROOT / "demo" / "scripts" / "validate.py"

# The exact blob demo/mock-workflows/analyse.yaml emits on its default branch:
# the captured stdout of a typed-output agent node, i.e. a JSON OBJECT --
# arrives as the single-entry caller's `upstream_output` value.
_ANALYSE_BLOB = json.dumps(
    {"analysis_report": "Scope looks well-defined; no regressions identified."}
)


def _run_validate(resolved_inputs: dict[str, str]) -> subprocess.CompletedProcess:
    """Invoke the demo validate script exactly as the engine does.

    Writes ``resolved_inputs`` as JSON to a temp file and exposes it via
    ``ARTALIZED_INPUT_FILE`` (REQ-PIPELINE-034 AC-001), mirroring the
    unconditional invocation channel the real runner sets up.
    """
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as handle:
        json.dump(resolved_inputs, handle)
        input_file = handle.name
    try:
        return subprocess.run(
            [sys.executable, str(_VALIDATE)],
            env={**os.environ, "ARTALIZED_INPUT_FILE": input_file},
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        os.unlink(input_file)


class TestValidateSingleUpstreamInput:
    """The single-upstream caller resolves just `upstream_output`."""

    def test_typed_output_blob_takes_the_raw_text_path(self):
        result = _run_validate({"upstream_output": _ANALYSE_BLOB})

        assert result.returncode == 0
        # The raw path reports the upstream size and echoes the blob; it must not
        # be mistaken for a resolved input map and rendered as an "unknown
        # analyser at 'unknown' strictness" verdict.
        assert "[validate] OK (" in result.stdout
        assert _ANALYSE_BLOB in result.stdout
        assert "unknown-analyser" not in result.stdout

    def test_sentinel_in_the_raw_blob_fails_the_node(self):
        blob = json.dumps({"analysis_report": "FAIL_VALIDATE requested by input"})

        result = _run_validate({"upstream_output": blob})

        assert result.returncode == 1
        assert "[validate] FAIL" in result.stdout

    def test_plain_text_blob_takes_the_raw_text_path(self):
        result = _run_validate({"upstream_output": "quarterly release notes"})

        assert result.returncode == 0
        assert "[validate] OK (" in result.stdout
        assert "quarterly release notes" in result.stdout


class TestValidateStructuredInputMap:
    """The multi-entry caller resolves the full declared parameter surface."""

    def test_declared_parameters_render_the_verdict(self):
        params = {
            "analysis": "12345",
            "environment": "production",
            "strictness": "normal",
            "analyser": "static-analysis",
        }

        result = _run_validate(params)

        assert result.returncode == 0
        assert result.stdout.strip() == (
            "[validate] PASS - static-analysis at 'normal' strictness for "
            "'production' (5 chars analysed)"
        )

    def test_sentinel_in_the_analysis_parameter_fails_the_node(self):
        params = {
            "analysis": "FAIL_VALIDATE",
            "environment": "production",
            "strictness": "normal",
            "analyser": "static-analysis",
        }

        result = _run_validate(params)

        assert result.returncode == 1
        assert "[validate] FAIL" in result.stdout

    def test_sentinel_in_an_unrelated_parameter_does_not_fail_the_node(self):
        params = {
            "analysis": "clean",
            "environment": "FAIL_VALIDATE",
            "strictness": "normal",
            "analyser": "static-analysis",
        }

        result = _run_validate(params)

        assert result.returncode == 0
        assert "[validate] PASS" in result.stdout

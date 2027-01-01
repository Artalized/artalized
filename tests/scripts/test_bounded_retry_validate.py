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

"""Unit tests for demo/scripts/bounded_retry_validate.py.

The demo script's counter-file retry logic is otherwise untested: a stub run
never executes a script node's body, and the engine's own bounded-retry tests
exercise the `retry:` construct against their own fixtures rather than this
script. Each test invokes the real file as a subprocess -- the way the engine
invokes it -- so the stdout contract (a diagnostic line followed by a bare
verdict word (`retry` or `ok`), read as the engine's `"stdout"` output
shorthand reads it -- the last non-empty line) is covered too.
"""

import re
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "bounded_retry_validate.py"

_RETRY_BUDGET_RUN_ID_ENV_VAR = "ARTALIZED_RETRY_BUDGET_RUN_ID"
_WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"

_VERDICTS = frozenset({"retry", "ok"})
_DIAGNOSTIC_LINE_PATTERN = re.compile(r"^\[bounded-retry\] validate -- attempt \d+ \(upstream: .*\)$")


def _invoke(workspace_root: Path, *, run_id: str | None = None, upstream: str = "") -> str:
    """Run the script once as the engine would and return its bare verdict word.

    Mirrors `pipeline/artalized_pipeline/engine.py::_parse_script_output_schema`, the
    `outputs.verdict: "stdout"` shorthand used by `demo/pipelines/bounded-retry.yaml`
    node `validate`: the verdict is the last non-empty stripped stdout line.
    """
    env = {"PATH": "/usr/bin:/bin", _WORKSPACE_ROOT_ENV_VAR: str(workspace_root)}
    if run_id is not None:
        env[_RETRY_BUDGET_RUN_ID_ENV_VAR] = run_id

    completed = subprocess.run(
        [sys.executable, str(_SCRIPT)],
        input=upstream,
        capture_output=True,
        text=True,
        cwd=workspace_root,
        env=env,
        timeout=60,
        check=True,
    )
    lines = [line for line in completed.stdout.splitlines() if line.strip()]
    assert len(lines) == 2, f"expected exactly 2 non-empty stdout lines, got: {completed.stdout!r}"
    diagnostic_line, verdict_line = lines
    assert _DIAGNOSTIC_LINE_PATTERN.match(diagnostic_line), (
        f"diagnostic line did not match expected shape: {diagnostic_line!r}"
    )
    assert verdict_line in _VERDICTS, f"verdict line was not a bare verdict word: {verdict_line!r}"
    return verdict_line


def _counter_files(workspace_root: Path) -> list[Path]:
    return sorted((workspace_root / ".artalized" / "tmp").glob("bounded-retry-attempts.*.count"))


class TestVerdictSequence:
    def test_three_invocations_retry_retry_then_ok(self, tmp_path):
        verdicts = [_invoke(tmp_path, run_id="run-a") for _ in range(3)]

        assert verdicts == ["retry", "retry", "ok"]

    def test_counter_is_removed_once_the_node_settles(self, tmp_path):
        for _ in range(2):
            _invoke(tmp_path, run_id="run-a")
        assert _counter_files(tmp_path), "counter should exist while attempts are still pending"

        _invoke(tmp_path, run_id="run-a")

        assert _counter_files(tmp_path) == []

    def test_a_later_run_starts_counting_from_zero_again(self, tmp_path):
        for _ in range(3):
            _invoke(tmp_path, run_id="run-a")

        assert _invoke(tmp_path, run_id="run-b") == "retry"


class TestCounterIsolation:
    def test_concurrent_runs_do_not_share_an_attempt_counter(self, tmp_path):
        # Interleaved, as a fan-out or two concurrent triggers would be.
        assert _invoke(tmp_path, run_id="run-a") == "retry"
        assert _invoke(tmp_path, run_id="run-b") == "retry"
        assert _invoke(tmp_path, run_id="run-a") == "retry"
        assert _invoke(tmp_path, run_id="run-b") == "retry"

        # Each run reaches its own third attempt independently.
        assert _invoke(tmp_path, run_id="run-a") == "ok"
        assert _invoke(tmp_path, run_id="run-b") == "ok"

    def test_counter_lives_under_the_workspace_root_not_the_process_cwd(self, tmp_path):
        workspace_root = tmp_path / "workspace"
        elsewhere = tmp_path / "elsewhere"
        workspace_root.mkdir()
        elsewhere.mkdir()

        subprocess.run(
            [sys.executable, str(_SCRIPT)],
            input="",
            capture_output=True,
            text=True,
            cwd=elsewhere,
            env={
                "PATH": "/usr/bin:/bin",
                _WORKSPACE_ROOT_ENV_VAR: str(workspace_root),
                _RETRY_BUDGET_RUN_ID_ENV_VAR: "run-a",
            },
            timeout=60,
            check=True,
        )

        assert _counter_files(workspace_root)
        assert not (elsewhere / ".artalized").exists()

    def test_upstream_input_is_echoed_on_the_diagnostic_line(self, tmp_path):
        completed = subprocess.run(
            [sys.executable, str(_SCRIPT)],
            input="upstream-payload",
            capture_output=True,
            text=True,
            cwd=tmp_path,
            env={
                "PATH": "/usr/bin:/bin",
                _WORKSPACE_ROOT_ENV_VAR: str(tmp_path),
                _RETRY_BUDGET_RUN_ID_ENV_VAR: "run-a",
            },
            timeout=60,
            check=True,
        )

        assert "upstream-payload" in completed.stdout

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

"""The engine runs a state probe in the sandbox, read-only, with verified evidence (REQ-PIPELINE-136 AC-005).

Probes are inline scripts in a temporary git repository; no model is called and no
identity or usage row is written.
"""

import json
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import state_probe
from artalized_pipeline.entry_plan import EntryPlanRefusal
from artalized_pipeline.models import StateProbeConfig
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.sandbox import SandboxLimitExceeded
from artalized_pipeline.state_probe import StateProbeError, run_state_probe
from artalized_pipeline.state_probe_result import NODE_DONE, NODE_NOT_DONE, NODE_UNDECIDED

SCOPE = ["spec", "plan", "build"]


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@t", *arguments],
        check=True,
        capture_output=True,
    )


@pytest.fixture
def repository(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    (root / "spec.md").write_text("spec")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "initial")
    return root


def _probe(repository: Path, body: str, **options):
    options.setdefault("timeout_seconds", 20)
    return run_state_probe(
        StateProbeConfig(script=body),
        workspace_root=repository,
        exec_root=repository,
        inputs={"requirement": "REQ-1"},
        invocation_context={"cwd": str(repository)},
        scope_node_ids=SCOPE,
        **options,
    )


def _print(document: dict) -> str:
    return f"cat <<'JSON'\n{json.dumps(document)}\nJSON\n"


def _done(evidence: list[dict], **outputs: str) -> dict:
    return {"state": "done", "outputs": outputs, "evidence": evidence}


class TestAResultOfEachKind:
    def test_done_not_done_and_undecided_nodes_are_returned(self, repository):
        document = {
            "schema_version": 1,
            "nodes": {
                "spec": _done([{"kind": "file", "locator": "spec.md"}], path="spec.md"),
                "plan": {"state": "not_done"},
            },
            "contradictions": [],
        }

        result = _probe(repository, _print(document))

        assert result.state_of("spec") == NODE_DONE
        assert result.nodes["spec"].evidence[0].verified is True
        assert result.state_of("plan") == NODE_NOT_DONE
        assert result.state_of("build") == NODE_UNDECIDED

    def test_the_probe_receives_its_inputs_and_context(self, repository):
        body = (
            'printf \'{"schema_version": 1, "nodes": {"spec": {"state": "done", "outputs": '
            '{"requirement": "%s", "scope": "%s"}, "evidence": [{"kind": "file", '
            '"locator": "spec.md"}]}}}\' "$ARTALIZED_INPUT_requirement" '
            "\"$(python3 -c 'import json,os; "
            'print(",".join(json.loads(os.environ["ARTALIZED_STATE_PROBE_CONTEXT"])["node_ids"]))\')"'
        )

        result = _probe(repository, body)

        assert result.nodes["spec"].outputs == {"requirement": "REQ-1", "scope": "spec,plan,build"}

    def test_a_git_ref_and_a_commit_that_resolve_are_verified(self, repository):
        head = subprocess.run(
            ["git", "-C", str(repository), "rev-parse", "HEAD"], capture_output=True, text=True
        ).stdout.strip()
        document = {
            "schema_version": 1,
            "nodes": {
                "spec": _done(
                    [
                        {"kind": "git_ref", "locator": "main"},
                        {"kind": "commit", "locator": head},
                        {"kind": "note", "locator": "a human said so"},
                    ]
                )
            },
        }

        result = _probe(repository, _print(document))

        verified = [item.verified for item in result.nodes["spec"].evidence]
        assert verified == [True, True, False]


class TestAWorkspaceWithoutACommit:
    """A workspace that holds no commit has no record to compare, before the probe or after it."""

    @pytest.fixture
    def unborn_repository(self, tmp_path, monkeypatch) -> Path:
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        (tmp_path / "home").mkdir()
        root = tmp_path / "unborn"
        root.mkdir()
        _git(root, "init", "-q", "-b", "main")
        return root

    def test_a_probe_that_writes_nothing_is_not_refused(self, unborn_repository):
        result = _probe(unborn_repository, _print({"schema_version": 1, "nodes": {}}))

        assert result.nodes == {}

    def test_a_probe_that_makes_the_first_commit_is_probe_changed_workspace(
        self, unborn_repository
    ):
        body = "git -c user.name=t -c user.email=t@t commit -q --allow-empty -m probe\n"
        body += _print({"schema_version": 1, "nodes": {}})

        with pytest.raises(StateProbeError) as refusal:
            _probe(unborn_repository, body)

        assert refusal.value.code is EntryPlanRefusal.PROBE_CHANGED_WORKSPACE


class TestRefusals:
    def test_a_non_zero_exit_is_probe_failed_and_never_read_as_nothing_done(self, repository):
        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, "echo broken >&2; exit 3")

        assert refusal.value.code is EntryPlanRefusal.PROBE_FAILED
        assert refusal.value.details["returncode"] == "3"
        assert "broken" in refusal.value.details["stderr"]

    def test_a_timeout_is_probe_failed(self, repository):
        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, "sleep 30", timeout_seconds=1)

        assert refusal.value.code is EntryPlanRefusal.PROBE_FAILED
        assert refusal.value.details["cause"] == "timeout"

    def test_a_probe_ended_for_its_memory_is_not_reported_as_a_timeout(
        self, repository, monkeypatch
    ):
        def exceed_memory(*_arguments, **_options):
            raise SandboxLimitExceeded("memory", "used more than 100 MB")

        monkeypatch.setattr(state_probe, "execute_script_node", exceed_memory)

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, "true")

        assert refusal.value.code is EntryPlanRefusal.PROBE_FAILED
        assert refusal.value.details == {"cause": "memory"}
        assert "memory limit" in str(refusal.value)
        assert "time limit" not in str(refusal.value)

    def test_a_probe_that_writes_a_file_is_probe_changed_workspace(self, repository):
        body = "echo stray > stray.txt\n" + _print({"schema_version": 1, "nodes": {}})

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, body)

        assert refusal.value.code is EntryPlanRefusal.PROBE_CHANGED_WORKSPACE
        assert refusal.value.details["differences"]

    def test_a_probe_that_commits_is_probe_changed_workspace(self, repository):
        body = "git -c user.name=t -c user.email=t@t commit -q --allow-empty -m probe\n"
        body += _print({"schema_version": 1, "nodes": {}})

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, body)

        assert refusal.value.code is EntryPlanRefusal.PROBE_CHANGED_WORKSPACE

    @pytest.mark.parametrize(
        "text",
        ["not json", json.dumps({"schema_version": 7, "nodes": {}}), json.dumps({"nodes": {}})],
        ids=["not-json", "wrong-version", "no-version"],
    )
    def test_a_result_that_fails_the_schema_is_probe_invalid(self, repository, text):
        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, f"cat <<'JSON'\n{text}\nJSON\n")

        assert refusal.value.code is EntryPlanRefusal.PROBE_INVALID

    def test_a_node_the_scope_does_not_contain_is_probe_invalid(self, repository):
        document = {"schema_version": 1, "nodes": {"ghost": {"state": "not_done"}}}

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, _print(document))

        assert refusal.value.code is EntryPlanRefusal.PROBE_INVALID
        assert refusal.value.details["unknown_nodes"] == ["ghost"]

    def test_a_contradiction_naming_an_unknown_node_is_probe_invalid(self, repository):
        document = {
            "schema_version": 1,
            "nodes": {},
            "contradictions": [{"nodes": ["ghost"], "statement": "x"}],
        }

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, _print(document))

        assert refusal.value.code is EntryPlanRefusal.PROBE_INVALID

    def test_done_outputs_that_do_not_satisfy_the_declared_schema_are_probe_invalid(
        self, repository
    ):
        document = {
            "schema_version": 1,
            "nodes": {"spec": _done([{"kind": "file", "locator": "spec.md"}], path="spec.md")},
        }
        schemas = {"spec": {"count": OutputField(type="number", required=True)}}

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, _print(document), output_schemas=schemas)

        assert refusal.value.code is EntryPlanRefusal.PROBE_INVALID
        assert refusal.value.details["node"] == "spec"

    @pytest.mark.parametrize(
        "evidence",
        [
            {"kind": "file", "locator": "missing.md"},
            {"kind": "file", "locator": "../outside.md"},
            {"kind": "git_ref", "locator": "no-such-branch"},
            {"kind": "commit", "locator": "0123456789abcdef0123456789abcdef01234567"},
        ],
        ids=["file-missing", "file-outside", "ref-unknown", "commit-unknown"],
    )
    def test_evidence_that_does_not_hold_is_probe_invalid(self, repository, evidence):
        (repository.parent / "outside.md").write_text("outside the workspace")
        document = {"schema_version": 1, "nodes": {"spec": _done([evidence])}}

        with pytest.raises(StateProbeError) as refusal:
            _probe(repository, _print(document))

        assert refusal.value.code is EntryPlanRefusal.PROBE_INVALID
        assert refusal.value.details["node"] == "spec"

    def test_a_refused_probe_leaves_no_identity_or_usage_rows(self, repository):
        with pytest.raises(StateProbeError):
            _probe(repository, "exit 1")

        assert not list(repository.rglob("*.db"))

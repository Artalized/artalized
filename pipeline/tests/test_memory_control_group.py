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

"""REQ-BUG-041: a node execution is limited by the real memory of its whole process tree."""

from __future__ import annotations

import resource
import sys
from pathlib import Path

import pytest

from artalized_pipeline import memory_control_group
from artalized_pipeline.memory_control_group import StepGroup
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import NodeExecutionError, execute_script_node
from artalized_pipeline.sandbox import SandboxLimits, SandboxPolicy, run_extension
from tests.delegated_unit import requires_delegated_unit, run_in_unit

_BOTH_MODES = pytest.mark.parametrize("mode", ["enforced", "disabled"])
_MEMORY = "ARTALIZED_SANDBOX_MEMORY_MB"

# Runs one script node the way the engine does and reports its output or failure reason.
_RUN_NODE = """
import json, os, time
from artalized_pipeline import memory_control_group
from artalized_pipeline.memory_control_group import step_group_parent
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.runner import NodeExecutionError, execute_node

workspace = Path("workspace").resolve()
workspace.mkdir(exist_ok=True)

def run_node(script):
    node = PipelineNode(id="step", type=NodeType.SCRIPT, script=script)
    config = PipelineConfig(id="p", nodes=[node])
    try:
        outcome = execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")
        return {"output": outcome[0].strip()}
    except NodeExecutionError as error:
        return {"failure": str(error)}

def step_groups():
    return [path.name for path in step_group_parent().glob("step-*")]
"""

# Five children of about 40 MB each; every one records its pid, and one leaves the session.
_TREE = """
hold = "import os,time; open('pids','a').write(str(os.getpid())+chr(10)); b=bytearray(40<<20); time.sleep(10)"
script = f'''
setsid /usr/bin/python3 -c "{hold}" &
for i in 1 2 3 4; do /usr/bin/python3 -c "{hold}" & done
wait
'''
outcome = run_node(script)
"""


@requires_delegated_unit
class TestStepGroup:
    def test_a_group_carries_the_limit_without_swap_and_is_gone_after_removal(self, tmp_path):
        result = run_in_unit(
            tmp_path,
            """
from artalized_pipeline.memory_control_group import StepGroup
group = StepGroup.create(100 << 20)
names = ("memory.max", "memory.swap.max", "memory.oom.group")
result = {name: (group.path / name).read_text().strip() for name in names}
group.remove()
result["left"] = group.path.exists()
""",
        )

        assert result == {
            "memory.max": str(100 << 20),
            "memory.swap.max": "0",
            "memory.oom.group": "1",
            "left": False,
        }

    def test_a_group_without_a_limit_still_ends_as_a_whole(self, tmp_path):
        result = run_in_unit(
            tmp_path,
            """
from artalized_pipeline.memory_control_group import StepGroup
group = StepGroup.create(None)
names = ("memory.max", "memory.swap.max", "memory.oom.group")
result = {name: (group.path / name).read_text().strip() for name in names}
group.remove()
""",
        )

        assert result == {"memory.max": "max", "memory.swap.max": "max", "memory.oom.group": "1"}

    def test_entering_again_keeps_the_group_and_clears_only_leftovers_of_dead_engines(
        self, tmp_path
    ):
        result = run_in_unit(
            tmp_path,
            """
import subprocess
from artalized_pipeline.memory_control_group import StepGroup, step_group_parent
dead = subprocess.Popen(["true"]); dead.wait()
leftover = step_group_parent() / f"step-{dead.pid}-abc"
leftover.mkdir()
own = StepGroup.create(100 << 20)
again = enter_server_group()
result = [again, leftover.exists(), own.path.exists()]
own.remove()
""",
        )

        assert result == [None, False, True]

    def test_removal_ends_the_processes_on_a_kernel_without_a_kill_file(self, tmp_path):
        result = run_in_unit(
            tmp_path,
            """
import subprocess, time
from artalized_pipeline.memory_control_group import StepGroup
write_text = Path.write_text
def write_without_kill_file(path, *arguments, **options):
    if path.name == "cgroup.kill":
        raise FileNotFoundError(path)
    return write_text(path, *arguments, **options)
Path.write_text = write_without_kill_file
group = StepGroup.create(100 << 20)
child = subprocess.Popen(["sleep", "60"], start_new_session=True)
(group.path / "cgroup.procs").write_text(str(child.pid))
started = time.monotonic()
group.remove()
result = [group.path.exists(), time.monotonic() - started < 1]
try:
    result.append(child.wait(timeout=2))
except subprocess.TimeoutExpired:
    result.append("still running")
    child.kill()
""",
        )

        assert result == [False, True, -9]

    def test_a_unit_that_is_not_delegated_is_refused_and_left_as_it_was(self, tmp_path):
        result = run_in_unit(
            tmp_path,
            """
from artalized_pipeline.memory_control_group import StepGroup, enter_server_group, group_of_process
before = group_of_process()
refusal = enter_server_group()
result = [refusal, before == group_of_process(), StepGroup.create(1 << 20) is None]
""",
            delegated=False,
        )

        assert "Delegate=yes" in result[0]
        assert result[1:] == [True, True]

    def test_a_group_shared_with_another_process_is_refused_and_left_as_it_was(self, tmp_path):
        result = run_in_unit(
            tmp_path,
            """
import subprocess
from artalized_pipeline import memory_control_group as groups
unit = groups.group_of_process().parent
(unit / "cgroup.subtree_control").write_text("-memory")
(unit / "cgroup.procs").write_text("0")
(unit / groups.SERVER_GROUP_NAME).rmdir()
other = subprocess.Popen(["sleep", "30"])
refusal = groups.enter_server_group()
result = [refusal, groups.group_of_process() == unit, (unit / groups.SERVER_GROUP_NAME).exists()]
other.kill()
""",
        )

        assert "could not be set up" in result[0]
        assert result[1:] == [True, False]


class TestMemoryVerdict:
    @pytest.mark.parametrize(
        ("events", "exceeded", "host_ran_out"),
        [
            ("oom 5\noom_kill 7\n", True, False),
            ("oom 0\noom_kill 1\n", False, True),
            ("oom 2\noom_kill 0\n", False, False),
            ("oom 0\noom_kill 0\n", False, False),
        ],
    )
    def test_a_kill_is_told_apart_by_whose_limit_was_reached(
        self, tmp_path, events, exceeded, host_ran_out
    ):
        (tmp_path / "memory.events").write_text(events)

        assert StepGroup(tmp_path).exceeded_memory_limit() is exceeded
        assert StepGroup(tmp_path).ended_for_memory_outside_the_group() is host_ran_out

    def test_a_group_that_is_gone_gives_no_verdict(self, tmp_path):
        group = StepGroup(tmp_path / "gone")

        assert group.exceeded_memory_limit() is False
        assert group.ended_for_memory_outside_the_group() is False


@requires_delegated_unit
class TestNodeLimit:
    @_BOTH_MODES
    def test_children_that_together_exceed_the_limit_end_the_node(self, tmp_path, mode):
        result = run_in_unit(
            tmp_path,
            _RUN_NODE
            + _TREE
            + """
pids = [int(line) for line in (workspace / "pids").read_text().split()]
def holds(entry):
    try:
        return b"bytearray(40<<20)" in (entry / "cmdline").read_bytes() and (entry / "cwd").resolve() == workspace
    except OSError:
        return False
left = [entry.name for entry in Path("/proc").glob("[0-9]*") if holds(entry)]
result = {**outcome, "started": len(pids), "left": left, "groups": step_groups()}
""",
            environment={_MEMORY: "100", "ARTALIZED_SANDBOX": mode},
        )

        assert "memory limit" in result["failure"]
        assert "100 MB" in result["failure"]
        assert result["started"] >= 2
        assert result["left"] == []
        assert result["groups"] == []

    @_BOTH_MODES
    def test_a_configured_memory_limit_sets_no_address_space_cap(self, tmp_path, mode):
        result = run_in_unit(
            tmp_path,
            _RUN_NODE + 'result = run_node("ulimit -v; ulimit -t")',
            environment={
                "ARTALIZED_SANDBOX": mode,
                _MEMORY: "500",
                "ARTALIZED_SANDBOX_CPU_SECONDS": "900",
            },
        )

        assert result["output"] == "unlimited\n900"

    @_BOTH_MODES
    def test_without_settings_a_node_has_no_limit_and_a_group_of_its_own(self, tmp_path, mode):
        result = run_in_unit(
            tmp_path,
            _RUN_NODE
            + """
seen = []
create = memory_control_group.StepGroup.create.__func__
def recording_create(cls, limit_bytes):
    group = create(cls, limit_bytes)
    seen.append((group.path / "memory.max").read_text().strip())
    return group
memory_control_group.StepGroup.create = classmethod(recording_create)
result = {**run_node("ulimit -v; ulimit -t"), "memory.max": seen, "groups": step_groups()}
""",
            environment={"ARTALIZED_SANDBOX": mode},
        )

        assert result == {"output": "unlimited\nunlimited", "memory.max": ["max"], "groups": []}

    @pytest.mark.parametrize(
        ("variable", "script", "reason"),
        [
            ("ARTALIZED_SANDBOX_CPU_SECONDS", "while :; do :; done", "cpu limit"),
            ("ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS", "sleep 30", "wall_clock limit"),
        ],
    )
    def test_the_other_limits_still_end_a_node(self, tmp_path, variable, script, reason):
        result = run_in_unit(
            tmp_path,
            _RUN_NODE + f"result = {{**run_node({script!r}), 'groups': step_groups()}}",
            environment={variable: "1"},
        )

        assert reason in result["failure"]
        assert result["groups"] == []

    def test_a_program_that_only_mentions_memory_is_not_blamed_on_the_limit(self, tmp_path):
        result = run_in_unit(
            tmp_path, _RUN_NODE + 'result = run_node("echo out of memory >&2; exit 3")'
        )

        assert "memory limit" not in result["failure"]


# The unit has a limit of its own that stands in for a machine without memory left. This process
# holds more than any single process of the step, so the kernel would end it first if the step did
# not have the higher score.
_FILL_THE_UNIT = """
ballast = bytearray(110 << 20)
hold = "import time; b = bytearray(35 << 20); time.sleep(20)"
script = f'for i in 1 2 3 4 5 6; do /usr/bin/python3 -c "{hold}" & done; wait'
result = {**run_node(script), "groups": step_groups(), "after": run_node("echo alive")}
"""


@requires_delegated_unit
@_BOTH_MODES
def test_memory_that_runs_out_outside_the_step_ends_the_step_and_names_the_cause(tmp_path, mode):
    result = run_in_unit(
        tmp_path,
        _RUN_NODE + _FILL_THE_UNIT,
        environment={"ARTALIZED_SANDBOX": mode},
        properties={"MemoryMax": "300M", "MemorySwapMax": "0"},
    )

    assert "memory ran out on the host" in result["failure"]
    assert "exceeding" not in result["failure"]
    assert result["groups"] == []
    assert result["after"] == {"output": "alive"}


@requires_delegated_unit
def test_an_agent_ended_for_its_memory_records_the_cause(tmp_path):
    result = run_in_unit(
        tmp_path,
        """
import asyncio
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.assistant_backends.claude_code import _stream_agent_json
from artalized_pipeline.sandbox import SandboxLimitExceeded, SandboxLimits, SandboxPolicy

here = Path.cwd()
store = IdentityStore(here / "state.db")
run = store.create_run("p", store.create_branch("p", "main")["id"], "api", dag_snapshot_id="s")
store.transition_run(run["id"], RunStatus.RUNNING)
node_run = store.create_node_run(run["id"], node_id="agent")
policy = SandboxPolicy.for_execution(
    here, home_dir=here / "home", limits=SandboxLimits(memory_bytes=60 << 20)
)
command = ["/usr/bin/python3", "-c", "b = bytearray(200 << 20)"]
try:
    asyncio.run(_stream_agent_json(
        command, policy=policy, run_id=run["id"], node_run_id=node_run["id"], node_id="agent",
        registry=None, chunk_sink=None, workspace_root=here, db_path=store._db_path,
    ))
    limit = None
except SandboxLimitExceeded as error:
    limit = error.limit
result = [limit, store.list_invocation_usage(run["id"])[0]["partial_cause"]]
""",
    )

    assert result == ["memory", "memory"]


class TestAddressSpaceFallback:
    def _cap_inside(self, tmp_path: Path) -> int:
        policy = SandboxPolicy.for_execution(
            tmp_path, home_dir=tmp_path, limits=SandboxLimits(memory_bytes=4 << 30)
        )
        code = "import resource; print(resource.getrlimit(resource.RLIMIT_AS)[1])"
        completed = run_extension([sys.executable, "-c", code], policy, enforced=False)
        return int(completed.stdout)

    def test_the_cap_stays_where_no_group_can_be_created(self, tmp_path, monkeypatch):
        monkeypatch.setattr(memory_control_group, "step_group_parent", lambda pid="self": None)

        assert self._cap_inside(tmp_path) == 4 << 30
        assert resource.getrlimit(resource.RLIMIT_AS)[1] != 4 << 30

    def test_the_cap_stays_when_creating_the_group_fails(self, tmp_path, monkeypatch):
        absent = tmp_path / "absent"
        monkeypatch.setattr(memory_control_group, "step_group_parent", lambda pid="self": absent)

        assert self._cap_inside(tmp_path) == 4 << 30

    def test_a_breach_of_the_cap_is_named_when_only_this_group_could_not_be_created(
        self, tmp_path, monkeypatch, caplog
    ):
        absent = tmp_path / "absent"
        monkeypatch.setattr(memory_control_group, "step_group_parent", lambda pid="self": absent)
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        monkeypatch.setenv(_MEMORY, "4096")
        node = PipelineNode(
            id="step", type=NodeType.SCRIPT, script="echo Cannot allocate memory >&2; exit 1"
        )

        with pytest.raises(NodeExecutionError) as failure:
            execute_script_node(node, tmp_path)

        assert "memory limit" in str(failure.value)
        assert str(absent) in caplog.text

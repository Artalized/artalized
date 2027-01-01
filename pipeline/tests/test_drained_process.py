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
"""A child that out-writes the OS pipe buffer never blocks under DrainedProcess (REQ-CI-008)."""

from __future__ import annotations

import os
import subprocess
import sys
import time

import pytest

from artalized_pipeline.drained_process import DrainedProcess
from artalized_pipeline.process_tree import kill_quietly

# Four times the 64 KiB default pipe buffer, on each stream.
_PAYLOAD_BYTES = 256 * 1024
_TIMEOUT_SECONDS = 20

# The marker comes first: a harness that stops reading at it leaves the whole flood unread.
_FLOOD = f"""
import sys, time
print("ready", flush=True)
line = "x" * 1023 + "\\n"
for _ in range({_PAYLOAD_BYTES} // 1024):
    sys.stdout.write(line)
    sys.stderr.write(line)
sys.stdout.flush()
sys.stderr.flush()
print("flooded", flush=True)
time.sleep(float(sys.argv[1]))
sys.exit(3)
"""


def _exit_status(child: DrainedProcess) -> int:
    try:
        return child.wait(timeout=_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        pytest.fail("the child blocked on an unread pipe")


@pytest.mark.parametrize("merge_stderr", [True, False])
def test_child_flooding_both_streams_exits_with_its_status(merge_stderr: bool) -> None:
    with DrainedProcess([sys.executable, "-c", _FLOOD, "0.2"], merge_stderr=merge_stderr) as child:
        child.wait_for_line("ready", timeout=_TIMEOUT_SECONDS)

        assert _exit_status(child) == 3

        captured = child.output()
        assert captured.count("x") >= 2 * (_PAYLOAD_BYTES - 1024)
        if not merge_stderr:
            assert len(child.stderr_text) >= _PAYLOAD_BYTES
            assert len(child.stdout_text) >= _PAYLOAD_BYTES


def test_lines_printed_after_the_first_marker_stay_readable_while_running() -> None:
    with DrainedProcess([sys.executable, "-c", _FLOOD, "60"]) as child:
        child.wait_for_line("ready", timeout=_TIMEOUT_SECONDS)
        child.wait_for_line("flooded", timeout=_TIMEOUT_SECONDS)

        assert child.poll() is None
    assert child.poll() is not None


def test_a_child_exiting_without_the_marker_reports_its_status_and_output() -> None:
    command = [sys.executable, "-c", "print('boom'); raise SystemExit(5)"]
    with DrainedProcess(command) as child:
        with pytest.raises(AssertionError, match=r"(?s)code 5.*boom"):
            child.wait_for_line("never", timeout=_TIMEOUT_SECONDS)


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_caller_supplied_output_streams_are_refused(stream: str) -> None:
    with pytest.raises(TypeError):
        DrainedProcess([sys.executable, "-c", ""], **{stream: subprocess.DEVNULL})


@pytest.mark.parametrize("argument", ["text", "universal_newlines"])
def test_caller_supplied_text_mode_is_refused(argument: str) -> None:
    with pytest.raises(TypeError):
        DrainedProcess([sys.executable, "-c", ""], **{argument: False})


# A grandchild in its own session and process group, stopped the way a paused run's node is.
_PARENT_OF_A_STOPPED_GRANDCHILD = """
import os, signal, subprocess, sys, time
grandchild = subprocess.Popen(
    [sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGSTOP)"],
    start_new_session=True,
)
print(grandchild.pid, flush=True)
time.sleep(60)
"""


# Gone, a zombie, or "dead", which the kernel reports for a moment while it reaps a process.
_ENDED_STATES = (None, "Z", "X")


def _process_state(pid: int) -> str | None:
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as stat_file:
            return stat_file.read().rsplit(")", 1)[-1].split()[0]
    except OSError:
        return None


def _wait_for_state(pid: int, states: tuple[str | None, ...]) -> None:
    deadline = time.monotonic() + _TIMEOUT_SECONDS
    while _process_state(pid) not in states and time.monotonic() < deadline:
        time.sleep(0.05)
    assert _process_state(pid) in states


@pytest.mark.skipif(not os.path.isdir("/proc"), reason="the process tree is read from /proc")
def test_stop_also_removes_a_stopped_grandchild_the_child_leaves_behind() -> None:
    with DrainedProcess([sys.executable, "-c", _PARENT_OF_A_STOPPED_GRANDCHILD]) as child:
        grandchild_pid = int(child.wait_for_line("\n", timeout=_TIMEOUT_SECONDS))
        _wait_for_state(grandchild_pid, ("T",))

        child.stop()

    _wait_for_state(grandchild_pid, _ENDED_STATES)


@pytest.mark.skipif(not os.path.isdir("/proc"), reason="the process tree is read from /proc")
def test_a_restart_stop_leaves_the_grandchild_until_the_final_stop() -> None:
    with DrainedProcess([sys.executable, "-c", _PARENT_OF_A_STOPPED_GRANDCHILD]) as child:
        grandchild_pid = int(child.wait_for_line("\n", timeout=_TIMEOUT_SECONDS))
        _wait_for_state(grandchild_pid, ("T",))

        child.stop(kill_descendants=False)

        time.sleep(0.5)  # a SIGKILL would have taken effect by now
        assert _process_state(grandchild_pid) == "T"
        child.stop()
        _wait_for_state(grandchild_pid, _ENDED_STATES)


@pytest.mark.skipif(not os.path.isdir("/proc"), reason="start times are read from /proc")
def test_a_remembered_pid_now_naming_another_process_is_not_killed() -> None:
    with DrainedProcess([sys.executable, "-c", "import time; time.sleep(60)"]) as bystander:
        # No process started at tick 0: the remembered one is gone and its pid was reused.
        kill_quietly({bystander.pid: 0})

        with pytest.raises(subprocess.TimeoutExpired):
            bystander.wait(timeout=0.5)

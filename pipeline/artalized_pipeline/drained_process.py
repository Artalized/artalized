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
"""Run a long-lived child whose output is read for its whole lifetime (REQ-CI-008).

A child connected to ``subprocess.PIPE`` blocks on its own write once the OS pipe buffer
(64 KiB by default on Linux) is full and nothing reads it. A harness that stops reading
after a startup line therefore hangs a chatty child, and the failure looks like an
intermittent timeout. :class:`DrainedProcess` reads every pipe on a thread until
end-of-file, so the child never blocks, and keeps the text for startup markers and
failure messages. :meth:`DrainedProcess.stop` also removes what the child left behind: a
server that is stopped while its engine is paused (SIGSTOP) does not take that engine
down, and a stopped process ignores SIGTERM, so it would otherwise outlive the test.
"""

from __future__ import annotations

import subprocess
import threading
import time
from collections.abc import Sequence
from typing import IO, Any

from artalized_pipeline.process_tree import descendant_processes, kill_quietly

_JOIN_SECONDS = 5.0


class DrainedProcess:
    """A ``subprocess.Popen`` child with its stdout and stderr drained on reader threads.

    ``merge_stderr`` folds stderr into stdout; otherwise the two are kept apart. Other
    keyword arguments go to ``Popen``; ``stdout``, ``stderr`` and the text mode (always
    on: ``text``, ``universal_newlines``) belong to this class. :meth:`stop` also kills
    the descendants the child leaves behind.
    """

    def __init__(
        self,
        command: Sequence[str],
        *,
        merge_stderr: bool = True,
        **popen_kwargs: Any,
    ) -> None:
        owned = {"stdout", "stderr", "text", "universal_newlines"} & popen_kwargs.keys()
        if owned:
            raise TypeError(f"DrainedProcess owns {sorted(owned)}")
        popen_kwargs.setdefault("errors", "replace")
        popen_kwargs["text"] = True
        self.process = subprocess.Popen(  # unread-pipe-ok: reader threads drain both pipes
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT if merge_stderr else subprocess.PIPE,
            **popen_kwargs,
        )
        self._descendants: dict[int, int] = {}
        self._lines: list[tuple[str, str]] = []
        self._changed = threading.Condition()
        streams = {"stdout": self.process.stdout, "stderr": self.process.stderr}
        self._readers = [
            threading.Thread(target=self._read, args=(name, stream), daemon=True)
            for name, stream in streams.items()
            if stream is not None
        ]
        for reader in self._readers:
            reader.start()

    def _read(self, name: str, stream: IO[str]) -> None:
        with stream:
            for line in stream:
                with self._changed:
                    self._lines.append((name, line))
                    self._changed.notify_all()
        with self._changed:
            self._changed.notify_all()

    def _join_readers(self) -> None:
        # Bounded: a grandchild that inherited a pipe can hold it open after the child exits.
        deadline = time.monotonic() + _JOIN_SECONDS
        for reader in self._readers:
            reader.join(max(0.0, deadline - time.monotonic()))

    @property
    def pid(self) -> int:
        return self.process.pid

    @property
    def returncode(self) -> int | None:
        return self.process.returncode

    def poll(self) -> int | None:
        return self.process.poll()

    def wait(self, timeout: float | None = None) -> int:
        """Wait for the child to exit, then for its remaining output to be read."""
        status = self.process.wait(timeout)
        self._join_readers()
        return status

    def send_signal(self, signal_number: int) -> None:
        self.process.send_signal(signal_number)

    def terminate(self) -> None:
        self.process.terminate()

    def kill(self) -> None:
        self.process.kill()

    def stop(self, timeout: float = 10.0, *, kill_descendants: bool = True) -> int:
        """Terminate the child, killing it when it outlives ``timeout``.

        The processes below the child are noted first, because they are orphaned the
        moment it exits, and killed once it is gone: a graceful shutdown that leaves an
        engine or a script behind, or one that was paused, never outlives the harness.
        A restart step passes ``kill_descendants=False`` so they survive as they would in
        a real restart; they are remembered and killed by the next ``stop()``.
        """
        if self.process.poll() is None:
            self._descendants.update(descendant_processes(self.process.pid))
            self.process.terminate()
        try:
            status = self.wait(timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            status = self.wait(timeout)
        if kill_descendants:
            kill_quietly(self._descendants)
            self._descendants.clear()
        return status

    def lines(self, stream: str | None = None) -> list[str]:
        """The lines read so far, from ``stream`` (``stdout``/``stderr``) or from both."""
        with self._changed:
            return [line for name, line in self._lines if stream in (None, name)]

    def output(self) -> str:
        return "".join(self.lines())

    @property
    def stdout_text(self) -> str:
        return "".join(self.lines("stdout"))

    @property
    def stderr_text(self) -> str:
        return "".join(self.lines("stderr"))

    def wait_for_line(self, needle: str, timeout: float) -> str:
        """Return the first line containing ``needle``, waiting up to ``timeout`` seconds.

        Raises ``AssertionError`` with the exit status and the captured output when the
        output ends or the timeout expires first.
        """
        deadline = time.monotonic() + timeout
        seen = 0
        while True:
            # Sampled before the search: once true, the search below has seen every line.
            exited = self.process.poll() is not None
            if exited:
                self._join_readers()
            with self._changed:
                for _, line in self._lines[seen:]:
                    if needle in line:
                        return line
                seen = len(self._lines)
                remaining = deadline - time.monotonic()
                if exited or remaining <= 0:
                    break
                self._changed.wait(min(remaining, 0.1))
        raise AssertionError(
            f"did not see {needle!r} (exit code {self.process.poll()}); output:\n{self.output()}"
        )

    def __enter__(self) -> DrainedProcess:
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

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

"""Hot-reload tests (REQ-SERVER-003).

Covers the ``SourceReloadWatcher`` (AC-001 source-change detection, AC-002
reload latency budget, AC-005 watchdog-backed watching), the ``--reload`` opt-in
CLI flag (AC-004), and the graceful WebSocket close that the reload path inherits
from the server shutdown sequence (AC-003).
"""

import contextlib
import os
import threading
import time
from pathlib import Path

import pytest
import websockets

from artalized_server.__main__ import _build_parser
from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.reload import SourceReloadWatcher, server_source_root

# Ceiling from AC-002: a reload must complete within 3 seconds of the change.
_RELOAD_BUDGET_SECONDS = 3.0
# Generous upper bound for a filesystem event to surface in a test before we
# declare a miss; well above the real inotify + debounce latency.
_DETECT_TIMEOUT_SECONDS = 5.0


class _ReloadRecorder:
    """Thread-safe reload callback: records each fire and signals the first."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.fire_times: list[float] = []
        self.fired = threading.Event()

    def __call__(self) -> None:
        with self._lock:
            self.fire_times.append(time.monotonic())
        self.fired.set()

    @property
    def fire_count(self) -> int:
        with self._lock:
            return len(self.fire_times)


@contextlib.contextmanager
def _running_watcher(
    watch_path: Path,
    recorder: _ReloadRecorder,
    debounce_seconds: float | None = None,
):
    # debounce_seconds=None keeps the production default so a test can assert
    # the real configuration meets the latency budget.
    overrides = {} if debounce_seconds is None else {"debounce_seconds": debounce_seconds}
    watcher = SourceReloadWatcher(on_reload=recorder, watch_path=watch_path, **overrides)
    watcher.start()
    # Give the OS watch a moment to register before the test mutates files, so
    # the first write is not missed by a not-yet-armed observer.
    time.sleep(0.2)
    try:
        yield watcher
    finally:
        watcher.stop()


# --- AC-001 / AC-005: source-change detection via watchdog -------------------


def test_server_source_root_is_the_server_package_dir():
    root = server_source_root()
    assert root.is_dir()
    assert (root / "__init__.py").exists()
    # The watched tree holds the real server sources this module lives in.
    assert (root / "reload.py").exists()
    assert (root / "__main__.py").exists()


def test_watcher_uses_watchdog_observer(tmp_path):
    watcher = SourceReloadWatcher(on_reload=lambda: None, watch_path=tmp_path)
    # AC-005: file watching is backed by the watchdog library, not ad-hoc polling.
    assert type(watcher._observer).__module__.startswith("watchdog")


def test_fire_reload_suppressed_after_stop(tmp_path):
    """A debounce timer that already elapsed when stop() ran must not fire a
    reload after shutdown -- the watcher's shutdown contract cannot rely on the
    callback being idempotent (REVIEW-001 #4)."""
    calls = []
    watcher = SourceReloadWatcher(on_reload=lambda: calls.append(1), watch_path=tmp_path)
    watcher.start()
    watcher._fire_reload()  # normal fire before shutdown
    assert calls == [1]
    watcher.stop()
    watcher._fire_reload()  # a timer that elapsed during/after stop()
    assert calls == [1]  # no reload fired after stop


def test_watcher_fires_on_py_file_change(tmp_path):
    recorder = _ReloadRecorder()
    with _running_watcher(tmp_path, recorder, debounce_seconds=0.1):
        (tmp_path / "module.py").write_text("VALUE = 1\n")
        assert recorder.fired.wait(_DETECT_TIMEOUT_SECONDS), "no reload on .py change"


def test_watcher_fires_on_nested_py_file_change(tmp_path):
    recorder = _ReloadRecorder()
    nested = tmp_path / "pkg" / "sub"
    nested.mkdir(parents=True)
    with _running_watcher(tmp_path, recorder, debounce_seconds=0.1):
        (nested / "deep.py").write_text("VALUE = 2\n")
        assert recorder.fired.wait(_DETECT_TIMEOUT_SECONDS), "recursive watch missed nested .py"


def test_watcher_fires_on_atomic_save_rename(tmp_path):
    # Many editors save by writing a temp file then renaming it over the target.
    recorder = _ReloadRecorder()
    with _running_watcher(tmp_path, recorder, debounce_seconds=0.1):
        temp = tmp_path / "module.py.tmp"
        temp.write_text("VALUE = 3\n")
        os.rename(temp, tmp_path / "module.py")
        assert recorder.fired.wait(_DETECT_TIMEOUT_SECONDS), "atomic-save rename missed"


def test_watcher_ignores_non_py_change(tmp_path):
    recorder = _ReloadRecorder()
    with _running_watcher(tmp_path, recorder, debounce_seconds=0.1):
        (tmp_path / "notes.txt").write_text("not source\n")
        (tmp_path / "data.json").write_text("{}\n")
        # A non-.py change must never trigger a reload.
        assert not recorder.fired.wait(1.0), "non-.py change wrongly triggered reload"


def test_watcher_debounces_a_save_burst_into_one_reload(tmp_path):
    recorder = _ReloadRecorder()
    target = tmp_path / "module.py"
    with _running_watcher(tmp_path, recorder, debounce_seconds=0.3):
        for value in range(5):
            target.write_text(f"VALUE = {value}\n")
        assert recorder.fired.wait(_DETECT_TIMEOUT_SECONDS), "burst produced no reload"
        # Let any straggler timers elapse, then confirm the burst collapsed to one.
        time.sleep(0.6)
    assert recorder.fire_count == 1, f"expected 1 reload, got {recorder.fire_count}"


def test_watcher_reload_within_latency_budget(tmp_path):
    # AC-002: uses the production default debounce to prove the real config
    # detects and signals a reload well inside the 3-second budget.
    recorder = _ReloadRecorder()
    with _running_watcher(tmp_path, recorder):
        start = time.monotonic()
        (tmp_path / "module.py").write_text("VALUE = 1\n")
        assert recorder.fired.wait(_RELOAD_BUDGET_SECONDS), "reload exceeded 3s budget"
        assert recorder.fire_times[0] - start <= _RELOAD_BUDGET_SECONDS


# --- AC-004: --reload is opt-in and off by default ---------------------------


def test_reload_flag_defaults_off():
    args = _build_parser().parse_args([])
    assert args.reload is False


def test_reload_flag_enables_when_supplied():
    args = _build_parser().parse_args(["--reload"])
    assert args.reload is True


# --- AC-003: active WebSocket connections closed gracefully before reload -----


class _StubVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


async def test_active_websocket_closed_gracefully_on_shutdown(tmp_path):
    # The reload path reuses the server shutdown sequence: on a source change it
    # requests a restart, which runs `server.stop()` before re-executing. This
    # asserts that shutdown closes an open connection with a proper close frame
    # (graceful) rather than dropping it abruptly (1006).
    server = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_StubVerifier(),
    )
    await server.start()
    port = server._api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    try:
        await server.stop()
        with pytest.raises(websockets.exceptions.ConnectionClosed):
            await ws.recv()
        # 1006 == abnormal closure (no close frame); a graceful close carries a code.
        assert ws.close_code is not None
        assert ws.close_code != 1006
    finally:
        await ws.close()

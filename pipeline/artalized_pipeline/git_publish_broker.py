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

"""Out-of-sandbox git broker for the ``publish_branch`` and ``fetch_origin`` capabilities.

A sandboxed node cannot push over an SSH remote: it homes at the workspace and
binds no SSH configuration, key or agent. This module lets the engine, running
outside the sandbox, perform the transfer on the node's behalf (REQ-SECURITY-012):

* :class:`GitPublishBroker` listens on a unix socket for one node execution. A
  remote helper inside the sandbox (``git_remote_artalized``) relays git's
  ``connect`` byte stream to it.
* The broker only ever talks to the origin URL captured when the run started. It
  never receives a URL or a remote name from the node, so rewriting the
  workspace configuration cannot redirect it.
* For ``git-receive-pack`` it reads the client's command list before forwarding
  a byte and refuses the whole push unless every command updates exactly
  ``refs/heads/<declared branch>``, deletes nothing and is a fast-forward (or
  force was conveyed). Fast-forward ancestry is checked in an engine-owned bare
  repository that borrows the workspace object store, so no workspace
  configuration, include or hook is read or run on the host.
* The host side of the transfer is the operator's own ``ssh`` in the engine's
  environment, so the host alias, agent and ``known_hosts`` apply unchanged;
  only the operator's *global* ``core.sshCommand`` is honored, never a
  repository-local setting.

Nothing SSH-related is ever bound into the sandbox: what the node receives is
the socket, the helper executable and one git configuration override.
"""

import contextlib
import io
import os
import re
import shutil
import signal
import socket
import subprocess
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO
from urllib.parse import unquote, urlsplit

from .git_pkt_line import error_packet, read_packet, refusal_after_commands, sideband_negotiated
from .git_worktree import common_directory_of, git_directory_of
from .host_git import host_git_environment

SOCKET_FILE_NAME = "broker.sock"

SERVICE_UPLOAD_PACK = "git-upload-pack"
SERVICE_RECEIVE_PACK = "git-receive-pack"
_SERVICES = (SERVICE_UPLOAD_PACK, SERVICE_RECEIVE_PACK)

# `sockaddr_un.sun_path` holds 108 bytes including the terminator.
_UNIX_SOCKET_PATH_LIMIT = 107
_CHUNK_BYTES = 65536
_ACCEPT_POLL_SECONDS = 0.1
_SERVICE_LINE_LIMIT = 64
_HOST_GIT_TIMEOUT_SECONDS = 30
_STDERR_TAIL_CHARACTERS = 400
_ZERO_OBJECT_PATTERN = re.compile(rb"^0+$")
_COMMAND_PATTERN = re.compile(rb"^([0-9a-f]{40}|[0-9a-f]{64}) ([0-9a-f]{40}|[0-9a-f]{64}) (.+)$")
_SCP_LIKE_PATTERN = re.compile(
    r"^(?:(?P<user>[^@/:]+)@)?(?P<host>\[[^\]]+\]|[^:/@]+):(?P<path>.*)$"
)
_USERINFO_PASSWORD_PATTERN = re.compile(r"(://[^/@:\s]+):[^/@\s]+@")
_SSH_SCHEMES = ("ssh", "git+ssh", "ssh+git")
_OPERATOR_FORCE_POLICY = "ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE"


class UnsupportedOriginError(ValueError):
    """The captured origin URL cannot be reached by the broker, named for the operator."""


class BrokerSetupError(RuntimeError):
    """The broker could not be prepared for a node execution."""


@dataclass(frozen=True)
class RemoteTarget:
    """Where the host-side transfer goes, derived from the captured origin URL.

    Attributes:
        kind: ``ssh`` for a remote reached over the operator's SSH setup, ``local``
            for a repository on this host.
        host: ``[user@]host`` for ``ssh``; empty for ``local``.
        port: Explicit SSH port, when the URL carried one.
        path: Repository path on the remote host (``ssh``) or on this host (``local``).
    """

    kind: str
    host: str
    port: int | None
    path: str


def redact_origin(origin_url: str) -> str:
    """Return ``origin_url`` with any ``user:password@`` credential removed for display."""
    return _USERINFO_PASSWORD_PATTERN.sub(r"\1@", origin_url)


def host_rejects_branch_name(branch: str) -> bool:
    """Whether host ``git check-ref-format --branch`` rejects ``branch``."""
    try:
        completed = subprocess.run(
            ["git", "check-ref-format", "--branch", branch],
            capture_output=True,
            check=False,
            timeout=_HOST_GIT_TIMEOUT_SECONDS,
            env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1"},
        )
    except (OSError, subprocess.SubprocessError):
        return True
    return completed.returncode != 0


def parse_origin_url(origin_url: str, workspace: Path) -> RemoteTarget:
    """Derive the host-side target from an origin URL.

    Accepts ``ssh://[user@]host[:port]/path``, the scp-like ``[user@]host:path``,
    ``file://`` URLs and plain local paths. Every other scheme (``https``, ``git``)
    is refused by name: the operator's remote URL is never switched to another
    transport.

    Raises:
        UnsupportedOriginError: The URL is empty, names an unsupported scheme or
            carries a host that could be read as an option.
    """
    stripped = origin_url.strip()
    if not stripped:
        raise UnsupportedOriginError("the workspace has no origin URL to broker")
    if "://" in stripped:
        return _parse_scheme_url(stripped)
    scp_like = _SCP_LIKE_PATTERN.match(stripped)
    if scp_like is not None and "/" not in stripped.split(":", 1)[0]:
        return _ssh_target(
            scp_like.group("user"), scp_like.group("host"), None, scp_like.group("path")
        )
    local_path = Path(stripped)
    if not local_path.is_absolute():
        local_path = workspace / local_path
    return RemoteTarget(kind="local", host="", port=None, path=str(local_path))


def _parse_scheme_url(url: str) -> RemoteTarget:
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme == "file":
        return RemoteTarget(kind="local", host="", port=None, path=unquote(parts.path))
    if scheme not in _SSH_SCHEMES:
        raise UnsupportedOriginError(
            f"origin scheme {scheme!r} is not supported by the git broker "
            f"(supported: ssh, scp-like host:path, file, local path); "
            f"origin {redact_origin(url)}"
        )
    path = unquote(parts.path)
    if path.startswith("/~"):
        path = path[1:]
    return _ssh_target(parts.username, parts.hostname or "", parts.port, path)


def _ssh_target(user: str | None, host: str, port: int | None, path: str) -> RemoteTarget:
    if not host or host.startswith("-") or (user is not None and user.startswith("-")):
        raise UnsupportedOriginError(f"origin host {host!r} is not a valid SSH host")
    qualified_host = f"{user}@{host}" if user else host
    return RemoteTarget(kind="ssh", host=qualified_host, port=port, path=path)


def operator_ssh_command() -> list[str]:
    """Return the ssh command words the operator's own setup selects.

    Mirrors git's precedence (``GIT_SSH_COMMAND``, the *global* ``core.sshCommand``,
    ``GIT_SSH``, plain ``ssh``) without ever reading repository configuration.
    """
    environment_command = os.environ.get("GIT_SSH_COMMAND", "").strip()
    if environment_command:
        return ["sh", "-c", f'{environment_command} "$@"', "sh"]
    configured = _global_git_config("core.sshCommand")
    if configured:
        return ["sh", "-c", f'{configured} "$@"', "sh"]
    return [os.environ.get("GIT_SSH", "").strip() or "ssh"]


def _global_git_config(key: str) -> str:
    try:
        completed = subprocess.run(
            ["git", "config", "--global", "--get", key],
            capture_output=True,
            check=False,
            timeout=_HOST_GIT_TIMEOUT_SECONDS,
            env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1"},
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return completed.stdout.decode(errors="replace").strip() if completed.returncode == 0 else ""


def _single_quote(text: str) -> str:
    """Quote ``text`` for a remote shell the way git does: always single-quoted."""
    return "'" + text.replace("'", "'\\''") + "'"


def host_command(target: RemoteTarget, service: str) -> list[str]:
    """Return the host-side argv that serves ``service`` for ``target``."""
    if target.kind == "local":
        return [
            "git",
            "-c",
            "core.hooksPath=/dev/null",
            service.removeprefix("git-"),
            target.path,
        ]
    argv = operator_ssh_command()
    if target.port is not None:
        argv += ["-p", str(target.port)]
    return [*argv, "--", target.host, f"{service} {_single_quote(target.path)}"]


@dataclass(frozen=True)
class PushVerdict:
    """The broker's decision on one receive-pack command list."""

    refusal: str | None


@dataclass
class _Session:
    """Per-connection state shared by the relay helpers."""

    connection: socket.socket
    reader: io.BufferedReader
    remote: subprocess.Popen[bytes]
    remote_stdin: IO[bytes]
    remote_stdout: io.BufferedReader
    remote_stderr: io.BufferedReader
    forwarded_bytes: int = 0
    stderr_chunks: list[bytes] = field(default_factory=list)


def _buffered_pipe(stream: IO[bytes] | None) -> io.BufferedReader:
    """The buffered read end of a pipe `subprocess.Popen` opened with `stdout`/`stderr=PIPE`."""
    if not isinstance(stream, io.BufferedReader):
        raise RuntimeError(f"expected a buffered pipe from the host transfer, got {stream!r}")
    return stream


def _write_pipe(stream: IO[bytes] | None) -> IO[bytes]:
    """The write end of the pipe `subprocess.Popen` opened with `stdin=PIPE`."""
    if stream is None:
        raise RuntimeError("the host transfer has no stdin pipe")
    return stream


class GitPublishBroker:
    """Brokers git transfers for one node execution over a unix socket.

    Args:
        node_id: The declaring node, named in every refusal.
        origin_url: The origin URL captured when the run started.
        workspace: The workspace the node is scoped to; its object store is
            borrowed, read-only, for the fast-forward check.
        scratch_dir: Engine-owned directory that holds the socket and the
            ancestry repository.
        branch: The one branch the node may publish, or ``None`` for a read-only
            (``fetch_origin``) grant, which refuses every write.
        force: Whether a non-fast-forward update of ``branch`` is allowed.
        force_withheld: Whether the node asked for force and operator policy
            dropped it, so the refusal can say so.
    """

    def __init__(
        self,
        *,
        node_id: str,
        origin_url: str,
        workspace: Path,
        scratch_dir: Path,
        branch: str | None,
        force: bool = False,
        force_withheld: bool = False,
    ) -> None:
        self._node_id = node_id
        self._origin_url = origin_url
        self._workspace = workspace
        self._scratch_dir = scratch_dir
        self._branch = branch
        self._force = force
        self._force_withheld = force_withheld
        self._target = parse_origin_url(origin_url, workspace)
        self.socket_path = scratch_dir / SOCKET_FILE_NAME
        self._server: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._workers: list[threading.Thread] = []
        self._ancestry_repository: Path | None = None
        self._stopping = threading.Event()

    def __enter__(self) -> "GitPublishBroker":
        self.start()
        return self

    def __exit__(self, *_exception_info) -> None:
        self.stop()

    def start(self) -> None:
        """Bind the socket and begin accepting connections."""
        if len(str(self.socket_path)) > _UNIX_SOCKET_PATH_LIMIT:
            raise BrokerSetupError(
                f"the broker socket path {self.socket_path} is too long for a unix socket"
            )
        self._scratch_dir.mkdir(parents=True, exist_ok=True)
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(str(self.socket_path))
        os.chmod(self.socket_path, 0o600)
        server.listen(8)
        server.settimeout(_ACCEPT_POLL_SECONDS)
        self._server = server
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="git-publish-broker", daemon=True
        )
        self._accept_thread.start()

    def stop(self) -> None:
        """Stop accepting, close the socket and wait briefly for in-flight transfers."""
        self._stopping.set()
        server, self._server = self._server, None
        if server is not None:
            with contextlib.suppress(OSError):
                server.close()
        for worker in [self._accept_thread, *self._workers]:
            if worker is not None and worker is not threading.current_thread():
                worker.join(timeout=5)
        with contextlib.suppress(OSError):
            self.socket_path.unlink()
        if self._ancestry_repository is not None:
            shutil.rmtree(self._ancestry_repository, ignore_errors=True)

    def _accept_loop(self) -> None:
        server = self._server
        while server is not None and not self._stopping.is_set():
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            connection.settimeout(None)
            worker = threading.Thread(
                target=self._serve_connection,
                args=(connection,),
                name="git-broker-conn",
                daemon=True,
            )
            self._workers.append(worker)
            worker.start()

    # ------------------------------------------------------------------
    # Per-connection handling
    # ------------------------------------------------------------------

    def _serve_connection(self, connection: socket.socket) -> None:
        reader = connection.makefile("rb")
        try:
            service = self._read_service(reader)
            if service not in _SERVICES:
                self._refuse(connection, reader, f"unsupported git service {service!r}")
            elif service == SERVICE_RECEIVE_PACK and self._branch is None:
                self._refuse(
                    connection,
                    reader,
                    self._message(
                        "this grant is read-only (capabilities.fetch_origin); every write is "
                        "refused, declare capabilities.publish_branch to publish a branch"
                    ),
                )
            else:
                self._relay(connection, reader, service)
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                reader.close()
            with contextlib.suppress(OSError):
                connection.close()

    @staticmethod
    def _read_service(reader: io.BufferedReader) -> str:
        line = reader.readline(_SERVICE_LINE_LIMIT)
        return line.decode("ascii", errors="replace").strip()

    def _message(self, reason: str, branch: str | None = None) -> str:
        declared = branch or self._branch or "none declared"
        return (
            f"artalized: node '{self._node_id}' may not use remote origin "
            f"({redact_origin(self._origin_url)}) (branch: {declared}): {reason}"
        )

    def _refuse(self, connection: socket.socket, reader: io.BufferedReader, message: str) -> None:
        """Answer with an ERR packet and drain the client so it can finish writing."""
        with contextlib.suppress(OSError):
            connection.sendall(error_packet(message))
        with contextlib.suppress(OSError):
            while reader.read1(_CHUNK_BYTES):
                pass

    def _relay(self, connection: socket.socket, reader: io.BufferedReader, service: str) -> None:
        argv = host_command(self._target, service)
        # A repository on this computer can name programs in its own settings.
        environment = (
            host_git_environment(Path(self._target.path)) if self._target.kind == "local" else None
        )
        try:
            remote = subprocess.Popen(
                argv,
                env=environment,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self._scratch_dir,
                start_new_session=True,
            )
        except OSError as error:
            self._refuse(connection, reader, self._message(f"host-side transfer failed: {error}"))
            return
        session = _Session(
            connection=connection,
            reader=reader,
            remote=remote,
            remote_stdin=_write_pipe(remote.stdin),
            remote_stdout=_buffered_pipe(remote.stdout),
            remote_stderr=_buffered_pipe(remote.stderr),
        )
        stderr_thread = threading.Thread(target=self._collect_stderr, args=(session,), daemon=True)
        stderr_thread.start()
        try:
            if service == SERVICE_RECEIVE_PACK and not self._screen_push(session):
                return
            self._pump(session)
        finally:
            with contextlib.suppress(OSError):
                os.killpg(remote.pid, signal.SIGKILL)
            remote.wait()
            stderr_thread.join(timeout=2)
            self._report_silent_failure(session)
            with contextlib.suppress(OSError):
                connection.shutdown(socket.SHUT_WR)

    @staticmethod
    def _collect_stderr(session: _Session) -> None:
        stream = session.remote_stderr
        with contextlib.suppress(OSError, ValueError):
            while True:
                chunk = stream.read1(_CHUNK_BYTES)
                if not chunk:
                    break
                session.stderr_chunks.append(chunk)

    def _report_silent_failure(self, session: _Session) -> None:
        """Tell the node why the host transfer produced nothing, e.g. an SSH failure."""
        if session.forwarded_bytes or session.remote.returncode in (0, None, -signal.SIGKILL):
            return
        tail = b"".join(session.stderr_chunks).decode(errors="replace").strip()
        tail = tail[-_STDERR_TAIL_CHARACTERS:] or f"exit status {session.remote.returncode}"
        with contextlib.suppress(OSError):
            session.connection.sendall(
                error_packet(self._message(f"host-side transfer failed: {tail}"))
            )

    def _screen_push(self, session: _Session) -> bool:
        """Relay the advertisement, then vet the command list before forwarding any of it.

        Returns whether the push may proceed. A refusal forwards nothing to the
        remote.
        """
        remote_out = session.remote_stdout
        while True:
            packet = read_packet(remote_out)
            if packet is None:
                return False
            raw, payload = packet
            session.connection.sendall(raw)
            session.forwarded_bytes += len(raw)
            if payload is None:
                break
        commands: list[bytes] = []
        command_bytes = bytearray()
        while True:
            packet = read_packet(session.reader)
            if packet is None:
                return False
            raw, payload = packet
            command_bytes += raw
            if payload is None:
                break
            commands.append(payload)
        verdict = self.evaluate_push_commands(commands)
        if verdict.refusal is not None:
            with contextlib.suppress(OSError):
                session.connection.sendall(
                    refusal_after_commands(verdict.refusal, sideband_negotiated(commands))
                )
            with contextlib.suppress(OSError):
                while session.reader.read1(_CHUNK_BYTES):
                    pass
            return False
        session.remote_stdin.write(bytes(command_bytes))
        session.remote_stdin.flush()
        return True

    def _pump(self, session: _Session) -> None:
        """Relay the remaining bytes in both directions until the remote finishes."""
        remote = session.remote

        def client_to_remote() -> None:
            try:
                while True:
                    chunk = session.reader.read1(_CHUNK_BYTES)
                    if not chunk:
                        break
                    session.remote_stdin.write(chunk)
                    session.remote_stdin.flush()
            except (OSError, ValueError):
                pass
            finally:
                with contextlib.suppress(OSError, ValueError):
                    session.remote_stdin.close()

        uploader = threading.Thread(target=client_to_remote, daemon=True)
        uploader.start()
        try:
            while True:
                chunk = session.remote_stdout.read1(_CHUNK_BYTES)
                if not chunk:
                    break
                session.connection.sendall(chunk)
                session.forwarded_bytes += len(chunk)
        except (OSError, ValueError):
            pass
        remote.wait()

    # ------------------------------------------------------------------
    # Push enforcement
    # ------------------------------------------------------------------

    def evaluate_push_commands(self, commands: list[bytes]) -> PushVerdict:
        """Decide whether a receive-pack command list may be forwarded.

        The whole push is refused when any command updates a ref other than the
        declared branch, touches a tag, deletes a ref or is a non-fast-forward
        update without a conveyed force.
        """
        refusal: str | None = None
        for payload in commands:
            refusal = self._command_refusal(payload)
            if refusal is not None:
                break
        return PushVerdict(refusal=refusal)

    def _command_refusal(self, payload: bytes) -> str | None:
        line = payload.split(b"\0", 1)[0].rstrip(b"\n")
        if line.startswith(b"shallow "):
            return None
        if line.startswith(b"push-cert"):
            return self._message("signed pushes (push-cert) are not supported by the broker")
        match = _COMMAND_PATTERN.match(line)
        if match is None:
            return self._message("the push command list is malformed")
        old_id, new_id, reference = match.group(1), match.group(2), match.group(3)
        reference_text = reference.decode("utf-8", errors="replace")
        if reference.startswith(b"refs/tags/"):
            return self._message(
                f"tags may not be published (ref {reference_text})", reference_text
            )
        if reference != f"refs/heads/{self._branch}".encode():
            return self._message(
                f"ref {reference_text} is not the declared branch refs/heads/{self._branch}",
                reference_text,
            )
        if _ZERO_OBJECT_PATTERN.match(new_id):
            return self._message(
                f"deleting {reference_text} is refused; the grant publishes, it never deletes"
            )
        if self._force or _ZERO_OBJECT_PATTERN.match(old_id) or old_id == new_id:
            return None
        if self._is_fast_forward(old_id.decode(), new_id.decode()):
            return None
        why = (
            f"operator policy withholds force ({_OPERATOR_FORCE_POLICY}=deny)"
            if self._force_withheld
            else "the node did not declare force: true"
        )
        return self._message(f"non-fast-forward update of {reference_text} refused; {why}")

    def _is_fast_forward(self, old_id: str, new_id: str) -> bool:
        """Return whether ``old_id`` is an ancestor of ``new_id`` in the workspace objects.

        An object the workspace does not hold cannot be shown to be an ancestor,
        so it counts as non-fast-forward.
        """
        repository = self._ensure_ancestry_repository()
        object_directories = _workspace_object_directories(self._workspace)
        if repository is None or not object_directories:
            return False
        completed = subprocess.run(
            [
                "git",
                "-c",
                "core.hooksPath=/dev/null",
                f"--git-dir={repository}",
                "merge-base",
                "--is-ancestor",
                old_id,
                new_id,
            ],
            capture_output=True,
            check=False,
            timeout=_HOST_GIT_TIMEOUT_SECONDS,
            env=_isolated_git_environment(self._scratch_dir, object_directories),
        )
        return completed.returncode == 0

    def _ensure_ancestry_repository(self) -> Path | None:
        if self._ancestry_repository is None:
            repository = self._scratch_dir / "ancestry.git"
            completed = subprocess.run(
                ["git", "init", "--bare", "-q", "--template=", str(repository)],
                capture_output=True,
                check=False,
                timeout=_HOST_GIT_TIMEOUT_SECONDS,
                env=_isolated_git_environment(self._scratch_dir, ()),
            )
            if completed.returncode != 0:
                return None
            self._ancestry_repository = repository
        return self._ancestry_repository


def _isolated_git_environment(home: Path, object_directories: tuple[str, ...]) -> dict[str, str]:
    """Return an environment in which git reads no operator or workspace configuration."""
    environment = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_TERMINAL_PROMPT": "0",
    }
    if object_directories:
        environment["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = os.pathsep.join(object_directories)
    return environment


def _workspace_object_directories(workspace: Path) -> tuple[str, ...]:
    """Locate the workspace object store without running git against the workspace."""
    git_entry = _find_git_entry(workspace)
    common_directory: Path | None = None
    if git_entry is not None and git_entry.is_dir():
        common_directory = git_entry
    elif git_entry is not None:
        common_directory = _worktree_common_directory(git_entry)
    objects = common_directory / "objects" if common_directory is not None else None
    return (str(objects),) if objects is not None and objects.is_dir() else ()


def _find_git_entry(start: Path) -> Path | None:
    for candidate in (start.resolve(), *start.resolve().parents):
        entry = candidate / ".git"
        if entry.exists():
            return entry
    return None


def _worktree_common_directory(git_file: Path) -> Path | None:
    """Resolve a linked worktree's ``.git`` file to the shared git directory."""
    git_directory = git_directory_of(git_file.parent)
    if git_directory is None:
        return None
    return common_directory_of(git_directory) or git_directory

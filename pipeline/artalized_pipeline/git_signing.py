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


"""Host git signing for sandboxed ``script`` and ``agent`` nodes (REQ-SECURITY-011).

A repository that requires signed commits cannot be committed to from a
sandbox: the sandbox homes at the workspace, so the operator's signing key and
agent are unreachable. This module composes what a node receives, depending on
whether its pack holds the ``git_signing`` capability:

* **Granted** -- :func:`granted_conveyance` selects exactly one agent from the
  repository's effective ``gpg.format`` (SSH or GPG), binds that single agent
  socket, and conveys only the *public* half of the signing key by value. No
  directory of the operator's home is bound and no private key material is
  read, copied or exported.
* **Ungranted** -- :func:`refusal_conveyance` points git's signing programs at a
  shim that fails the signing step with a diagnostic naming the signing
  setting and the grant command. The shim is a diagnostic, not the boundary: a
  node can still opt out of signing and commit unsigned, which gains it no
  authority. The enforced boundary is that the agent socket is never in an
  ungranted sandbox.

Resolution reads the host: it runs ``git config``, ``gpgconf`` and ``gpg`` as
host subprocesses, reads the signing key's public half from disk, and writes
engine-owned files (the refusal shim, a password-file stand-in, a public-only
GnuPG home) into the caller's scratch directory. The SSH agent socket is
discovered from an environment mapping the caller passes in. The module has
two seams: the host commands in :func:`_run_host`, and the composition of a
:class:`GitSigningConveyance`. Deciding whether a node is granted, and
applying the result to a sandbox policy, belongs to the runner. The module
never sets network posture.
"""

import os
import pwd
import shlex
import stat
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from .sandbox import merge_git_config_env

SSH_AUTH_SOCK_VAR = "SSH_AUTH_SOCK"
REFUSAL_SHIM_NAME = "artalized-signing-refused"
SSH_FORMAT = "ssh"
OPENPGP_FORMAT = "openpgp"
X509_FORMAT = "x509"

_HOST_COMMAND_TIMEOUT_SECONDS = 15
_PUBLIC_KEY_PREFIXES = (b"ssh-", b"ecdsa-", b"sk-")
_PUBLIC_KEY_PEEK_BYTES = 16
_KEY_LITERAL_PREFIX = "key::"
# `sockaddr_un.sun_path` holds 108 bytes including the terminator.
_UNIX_SOCKET_PATH_LIMIT = 107
_IDENTITY_PASSWD_DESTINATION = Path("/etc/passwd")

_REFUSAL_SHIM_TEMPLATE = """#!/bin/sh
# Rendered by artalized: this pack does not hold the git_signing capability.
gpgsign=$(git config --get commit.gpgsign 2>/dev/null)
format=$(git config --get gpg.format 2>/dev/null)
if [ -n "$gpgsign" ]; then
    setting="commit.gpgsign=$gpgsign"
else
    setting="signing was requested by -S (or an equivalent per-invocation option)"
fi
if [ -z "$format" ]; then
    format="openpgp (default)"
fi
echo "artalized: commit signing refused: $setting, gpg.format=$format" >&2
printf '%s\n' __SUBJECT_LINE__ >&2
printf '%s\n' __GRANT_LINE__ >&2
exit 1
"""


@dataclass(frozen=True)
class GitSigningConveyance:
    """What a node's sandbox receives for git signing; the empty value conveys nothing.

    Attributes:
        env: Plain environment variables (``SSH_AUTH_SOCK``, ``GNUPGHOME``).
        git_config: ``(key, value)`` git configuration overrides, delivered
            through the ``GIT_CONFIG_*`` channel by :meth:`merged_env`.
        executables: Host binaries exposed by name (the refusal shim).
        writable_paths: Engine-created scratch directories to bind writable.
        socket_binds: Sandbox destination -> host agent socket.
        identity_file_binds: Sandbox destination -> engine-written file. The
            SSH signing program resolves the invoking user through the
            password database and aborts when the sandbox, which binds no
            ``/etc/passwd``, has no entry for its uid; the engine supplies a
            one-line stand-in instead of binding the host's directory.
        warning: One-line reason the grant conveyed nothing; empty on success.
    """

    env: Mapping[str, str] = field(default_factory=dict)
    git_config: tuple[tuple[str, str], ...] = ()
    executables: Mapping[str, Path] = field(default_factory=dict)
    writable_paths: tuple[Path, ...] = ()
    socket_binds: Mapping[Path, Path] = field(default_factory=dict)
    identity_file_binds: Mapping[Path, Path] = field(default_factory=dict)
    warning: str = ""

    def merged_env(self, existing_env: Mapping[str, str]) -> dict[str, str]:
        """Return ``existing_env`` extended with this conveyance's variables and git config."""
        merged = merge_git_config_env({**existing_env, **self.env}, self.git_config)
        return merged


def _run_host(argv: list[str], *, stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        argv,
        input=stdin,
        capture_output=True,
        check=False,
        timeout=_HOST_COMMAND_TIMEOUT_SECONDS,
    )


def _host_git_config(exec_cwd: Path, key: str) -> str:
    """Return the host-effective value of git config ``key`` for ``exec_cwd``, or ``""``."""
    try:
        result = _run_host(["git", "-C", str(exec_cwd), "config", "--get", key])
    except (OSError, subprocess.SubprocessError):
        return ""
    return result.stdout.decode(errors="replace").strip() if result.returncode == 0 else ""


def resolve_signing_format(exec_cwd: Path) -> str:
    """Return ``ssh``, ``openpgp`` (also when unset) or ``x509`` per the host's ``gpg.format``."""
    configured = _host_git_config(exec_cwd, "gpg.format")
    if configured in (SSH_FORMAT, X509_FORMAT):
        return configured
    return OPENPGP_FORMAT


def _is_unix_socket(path: Path) -> bool:
    try:
        return stat.S_ISSOCK(path.stat().st_mode)
    except OSError:
        return False


def _read_public_key_line(candidate: Path) -> str | None:
    """Return the public key line of ``candidate``, never reading a non-public-key file.

    Only the first few bytes are inspected to classify the file; its content is
    read in full only when it starts like a public key line.
    """
    try:
        with candidate.open("rb") as handle:
            if not handle.read(_PUBLIC_KEY_PEEK_BYTES).startswith(_PUBLIC_KEY_PREFIXES):
                return None
            handle.seek(0)
            first_line = handle.readline().decode(errors="replace").strip()
    except OSError:
        return None
    return first_line or None


def _ssh_public_key_literal(signing_key: str, exec_cwd: Path) -> str | None:
    """Return ``key::<public key>`` for a ``user.signingkey`` value, or None when unresolvable."""
    if signing_key.startswith(_KEY_LITERAL_PREFIX):
        return signing_key
    if signing_key.encode().startswith(_PUBLIC_KEY_PREFIXES):
        return f"{_KEY_LITERAL_PREFIX}{signing_key}"
    key_path = Path(signing_key).expanduser()
    if not key_path.is_absolute():
        key_path = exec_cwd / key_path
    for candidate in (key_path, key_path.with_name(key_path.name + ".pub")):
        public_line = _read_public_key_line(candidate)
        if public_line is not None:
            return f"{_KEY_LITERAL_PREFIX}{public_line}"
    return None


def _no_conveyance(reason: str) -> GitSigningConveyance:
    return GitSigningConveyance(warning=f"artalized: git_signing granted but {reason}")


def _write_identity_passwd(scratch_dir: Path) -> Path:
    """Write a one-entry password file for the invoking uid and return its path."""
    user_id = os.getuid()
    try:
        user_name = pwd.getpwuid(user_id).pw_name
    except KeyError:
        user_name = "user"
    passwd_path = scratch_dir / "passwd"
    passwd_path.write_text(f"{user_name}:x:{user_id}:{os.getgid()}::/:/bin/sh\n", encoding="utf-8")
    return passwd_path


def _ssh_conveyance(
    exec_cwd: Path, scratch_dir: Path, environ: Mapping[str, str]
) -> GitSigningConveyance:
    socket_value = environ.get(SSH_AUTH_SOCK_VAR, "")
    if not socket_value or not _is_unix_socket(Path(socket_value)):
        return _no_conveyance(
            "SSH_AUTH_SOCK is unset or is not a unix socket; no signing agent conveyed"
        )
    # The sandbox binds the resolved path (SandboxPolicy resolves every socket
    # bind), so the variable must name that path, not a symlink to it.
    socket_path = Path(socket_value).resolve()

    git_config: list[tuple[str, str]] = [("gpg.format", SSH_FORMAT)]
    warning = ""
    signing_key = _host_git_config(exec_cwd, "user.signingkey")
    if signing_key:
        literal = _ssh_public_key_literal(signing_key, exec_cwd)
        if literal is None:
            warning = "artalized: git_signing granted but the public key for user.signingkey was not found"
        else:
            git_config.append(("user.signingkey", literal))
    return GitSigningConveyance(
        env={SSH_AUTH_SOCK_VAR: str(socket_path)},
        git_config=tuple(git_config),
        socket_binds={socket_path: socket_path},
        identity_file_binds={_IDENTITY_PASSWD_DESTINATION: _write_identity_passwd(scratch_dir)},
        warning=warning,
    )


def _gpg_agent_socket() -> Path | None:
    try:
        result = _run_host(["gpgconf", "--list-dirs", "agent-socket"])
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    socket_path = Path(result.stdout.decode(errors="replace").strip())
    return socket_path if _is_unix_socket(socket_path) else None


def _export_and_import_public_key(key_selector: str, scratch_home: Path) -> bool:
    """Copy only the public key for ``key_selector`` into ``scratch_home``; return success."""
    try:
        exported = _run_host(["gpg", "--batch", "--no-autostart", "--export", key_selector])
        if exported.returncode != 0 or not exported.stdout:
            return False
        imported = _run_host(
            ["gpg", "--batch", "--no-autostart", "--homedir", str(scratch_home), "--import"],
            stdin=exported.stdout,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return imported.returncode == 0


def _gpg_conveyance(exec_cwd: Path, scratch_dir: Path) -> GitSigningConveyance:
    agent_socket = _gpg_agent_socket()
    if agent_socket is None:
        return _no_conveyance("the gpg-agent socket was not found; no signing agent conveyed")

    scratch_home = scratch_dir / "gnupg"
    socket_destination = scratch_home / "S.gpg-agent"
    if len(str(socket_destination)) > _UNIX_SOCKET_PATH_LIMIT:
        return _no_conveyance(
            "the scratch directory path is too long for a unix socket; no signing agent conveyed"
        )

    signing_key = _host_git_config(exec_cwd, "user.signingkey")
    key_selector = signing_key or _host_git_config(exec_cwd, "user.email")
    scratch_home.mkdir(mode=0o700, parents=True, exist_ok=True)
    scratch_home.chmod(0o700)
    if not key_selector or not _export_and_import_public_key(key_selector, scratch_home):
        return _no_conveyance(
            "the public signing key could not be exported; no signing agent conveyed"
        )

    git_config: list[tuple[str, str]] = [("gpg.format", OPENPGP_FORMAT)]
    if signing_key:
        git_config.append(("user.signingkey", signing_key))
    return GitSigningConveyance(
        env={"GNUPGHOME": str(scratch_home)},
        git_config=tuple(git_config),
        writable_paths=(scratch_home,),
        socket_binds={socket_destination: agent_socket},
    )


def granted_conveyance(
    exec_cwd: Path, scratch_dir: Path, environ: Mapping[str, str]
) -> GitSigningConveyance:
    """Return what a node of a pack holding ``git_signing`` receives.

    ``environ`` is the host environment the SSH agent socket is discovered
    from (``SSH_AUTH_SOCK``); the caller passes it so this module never reads
    the process environment itself.

    Exactly one agent is chosen from the repository's effective ``gpg.format``.
    Any shortfall (missing socket, ``x509`` format, unexportable key) fails
    closed: nothing is conveyed and ``warning`` says why.
    """
    signing_format = resolve_signing_format(exec_cwd)
    if signing_format == SSH_FORMAT:
        return _ssh_conveyance(exec_cwd, scratch_dir, environ)
    if signing_format == X509_FORMAT:
        return _no_conveyance(
            "gpg.format=x509 is not supported by the grant; no signing agent conveyed"
        )
    return _gpg_conveyance(exec_cwd, scratch_dir)


def _render_refusal_shim(pack: str) -> str:
    if pack:
        subject = f"pack {shlex.quote(pack)}"
        grant_command = f"artalized pack grant --capability git_signing --pack {shlex.quote(pack)}"
    else:
        subject = "this pipeline's pack"
        grant_command = "artalized pack grant --capability git_signing"
    subject_line = f"artalized: {subject} does not hold the git_signing sandbox capability."
    grant_line = f"artalized: to allow signing, run: {grant_command}"
    return _REFUSAL_SHIM_TEMPLATE.replace("__SUBJECT_LINE__", shlex.quote(subject_line)).replace(
        "__GRANT_LINE__", shlex.quote(grant_line)
    )


def refusal_conveyance(
    scratch_dir: Path, pack: str, *, program_by_path: bool = False
) -> GitSigningConveyance:
    """Return the refusal shim and the git config pointing every signing program at it.

    ``pack`` is the empty string for a pipeline without a pack, which selects
    the unqualified grant command.

    A sandbox exposes the shim by its bare name (``SandboxPolicy.executables``),
    so the signing programs name it bare. An unconfined run has no such
    exposure and the bare name would not resolve on the node's ``PATH``;
    ``program_by_path`` names the shim by its absolute path instead.
    """
    shim_path = scratch_dir / REFUSAL_SHIM_NAME
    shim_path.write_text(_render_refusal_shim(pack), encoding="utf-8")
    shim_path.chmod(0o755)
    program = str(shim_path) if program_by_path else REFUSAL_SHIM_NAME
    return GitSigningConveyance(
        git_config=(
            ("gpg.program", program),
            ("gpg.ssh.program", program),
            ("gpg.x509.program", program),
        ),
        executables={REFUSAL_SHIM_NAME: shim_path},
    )

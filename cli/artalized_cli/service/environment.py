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

"""The environment a registered service starts the server with (REQ-PLATFORM-078).

A systemd user unit or launchd agent starts the server without the user's login shell, so the
PATH the install shell resolved ``claude`` through and any credential exported in a shell profile
are missing, and a pipeline that works under a foreground ``artalized-server`` fails under the
registered service. ``artalized server install`` therefore records two things in the service
definition: the install shell's PATH, and a reference to a per-user environment file
(``~/.artalized/service.env``, mode 0600) that holds the credentials the user named. The
credential values never appear in the unit, plist or task definition text.

The environment file holds one ``NAME="value"`` line per credential, quoted so systemd's
``EnvironmentFile=`` and a POSIX shell (the launchd wrapper sources it) read the same value back.
"""

import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path

SERVICE_ENV_FILENAME = "service.env"
_ENV_FILE_MODE = 0o600
_ENV_FILE_HEADER = (
    "# Credentials for the registered artalized server (artalized server install --credential).\n"
    "# Readable only by its owner; the service definition references this file, never the values.\n"
)
_VARIABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ASSIGNMENT_LINE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=")
# Characters a double-quoted value must escape for both systemd and a POSIX shell.
_DOUBLE_QUOTE_ESCAPED = '\\"$`'


class CredentialError(ValueError):
    """A named credential cannot be recorded; the message names the variable and the reason."""


@dataclass(frozen=True)
class ServiceEnvironment:
    """What a service definition records so the server starts with the install shell's setup.

    ``path`` is the install shell's PATH (``None`` leaves the service manager's own PATH).
    ``env_file`` is the per-user environment file the definition references. ``credentials_changed``
    says the file's content changed in this install, so an otherwise unchanged definition still
    needs a restart for the server to see the new values.
    """

    path: str | None = None
    env_file: Path | None = None
    credentials_changed: bool = False


def default_service_env_path() -> Path:
    """``~/.artalized/service.env``, next to ``registered-service.json``."""
    return Path.home() / ".artalized" / SERVICE_ENV_FILENAME


def recorded_path(shell_path: str | None) -> str | None:
    """The install shell's PATH reduced to the entries a service can use: absolute, non-empty.

    A relative or empty entry means "the current directory" in a shell and nothing meaningful in
    a service, so it is dropped. ``None`` when nothing usable remains.
    """
    entries = [entry for entry in (shell_path or "").split(os.pathsep) if os.path.isabs(entry)]
    return os.pathsep.join(entries) if entries else None


def validate_credential(name: str, environ: dict[str, str]) -> str:
    """The value of credential ``name`` in ``environ``, or a :class:`CredentialError`."""
    if not _VARIABLE_NAME.match(name):
        raise CredentialError(f"'{name}' is not a valid environment variable name")
    value = environ.get(name, "")
    if not value:
        raise CredentialError(
            f"credential {name} is not set in this shell; export it, then run install again"
        )
    if "\n" in value or "\r" in value or "\0" in value:
        raise CredentialError(
            f"credential {name} contains a newline or NUL character, which an environment file "
            "cannot hold"
        )
    return value


def _quote_value(value: str) -> str:
    escaped = "".join(
        f"\\{character}" if character in _DOUBLE_QUOTE_ESCAPED else character for character in value
    )
    return f'"{escaped}"'


def _existing_assignments(env_path: Path) -> dict[str, str]:
    """The file's ``NAME=...`` lines keyed by name, kept verbatim so a rewrite preserves them."""
    if not env_path.exists():
        return {}
    assignments: dict[str, str] = {}
    for line in env_path.read_text().splitlines():
        match = _ASSIGNMENT_LINE.match(line)
        if match:
            assignments[match.group(1)] = line
    return assignments


def credential_names(env_path: Path) -> tuple[str, ...]:
    """Names of the credentials the environment file holds (empty when it does not exist)."""
    try:
        return tuple(_existing_assignments(env_path))
    except OSError:
        return ()


def write_credentials(env_path: Path, credentials: dict[str, str]) -> bool:
    """Record ``credentials`` in the environment file with mode 0600; True when its content changed.

    Credentials already in the file and not named again are kept. The file is replaced atomically
    from a private temporary file, so its content is never readable by another user, and a file
    found with a wider mode is narrowed to 0600 even when nothing else changes.
    """
    previous = _existing_assignments(env_path)
    merged = dict(previous)
    merged.update({name: f"{name}={_quote_value(value)}" for name, value in credentials.items()})
    changed = merged != previous
    if changed:
        env_path.parent.mkdir(parents=True, exist_ok=True)
        text = _ENV_FILE_HEADER + "".join(f"{line}\n" for line in merged.values())
        handle, temp_name = tempfile.mkstemp(dir=env_path.parent, prefix=".service.env.")
        try:
            os.fchmod(handle, _ENV_FILE_MODE)
            with os.fdopen(handle, "w") as temp_file:
                temp_file.write(text)
            os.replace(temp_name, env_path)
        except BaseException:
            Path(temp_name).unlink(missing_ok=True)
            raise
    elif env_path.exists() and stat.S_IMODE(env_path.stat().st_mode) != _ENV_FILE_MODE:
        env_path.chmod(_ENV_FILE_MODE)
    return changed

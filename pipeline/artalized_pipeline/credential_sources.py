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

"""Host credential sources: where the engine finds a credential its environment lacks.

A node declares a credential by name (``GH_TOKEN``). When the engine process
environment does not hold it, a :class:`CredentialSource` registered for that
name may resolve it from the host -- for GitHub, the owner's signed-in ``gh``
session. Each source names the pack capability that must be granted before the
runner consults it, so the grant is the owner's consent and the source is only
the mechanism.

The conveyance code in ``node_capabilities`` knows none of this: it receives
resolver callables and conveys what they return. Adding a provider means
registering another :class:`CredentialSource`; no conveyance code changes.

A :class:`Resolution` never carries provider output beyond the credential value
itself: the ``detail`` of a refusal is composed here and cannot contain the
value, so it is safe to log and to show a user.
"""

import shutil
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

import yaml

from .pack_capability_grants import GITHUB_SESSION_CAPABILITY

CauseKind = Literal["missing_tool", "signed_out", "keyring_locked", "unresolved"]

GITHUB_TOKEN_NAME = "GH_TOKEN"

_GH_COMMAND = "gh"
_GH_TIMEOUT_SECONDS = 15
_GITHUB_HOST = "github.com"
# gh answers with these instead of its stored login; each is governed by its own declaration.
_GH_TOKEN_VARIABLES = frozenset({"GH_TOKEN", "GITHUB_TOKEN"})
_SIGNED_OUT_MARKERS = ("not logged in", "no oauth token", "gh auth login", "not authenticated")
_KEYRING_MARKERS = ("keyring", "secret service", "secret-service", "dbus", "keychain", "locked")


@dataclass(frozen=True)
class Resolution:
    """What a source answers for one credential: a value, or a typed refusal."""

    value: str | None = None
    cause: CauseKind | None = None
    detail: str = ""

    @classmethod
    def resolved(cls, value: str) -> "Resolution":
        return cls(value=value)

    @classmethod
    def refused(cls, cause: CauseKind, detail: str) -> "Resolution":
        return cls(cause=cause, detail=detail)


class CredentialSource(Protocol):
    """A host-side provider for one named credential."""

    credential_name: str
    pack_capability: str
    # The executable ``resolve`` needs on the engine's PATH.
    host_command: str

    def resolve(self, environ: Mapping[str, str]) -> Resolution:
        """Resolve the credential using ``environ`` for the host command."""
        ...


def _gh_config_dir(environ: Mapping[str, str]) -> Path | None:
    """Return gh's configuration directory, in gh's own order of precedence."""
    candidates = (
        ("GH_CONFIG_DIR", ()),
        ("XDG_CONFIG_HOME", ("gh",)),
        ("AppData", ("GitHub CLI",)),
        ("HOME", (".config", "gh")),
    )
    for variable, subdirectories in candidates:
        base = environ.get(variable)
        if base:
            return Path(base, *subdirectories)
    return None


def _login_is_held_in_keyring(environ: Mapping[str, str]) -> bool:
    """Return whether gh's hosts file names a github.com user but stores no token for it.

    gh prints the same "no oauth token" answer when nobody is signed in and when
    it could not read the keyring. Signing out removes the user from this file,
    so a user left there without a token means the keyring holds the login.
    """
    config_dir = _gh_config_dir(environ)
    if config_dir is None:
        return False
    try:
        hosts = yaml.safe_load((config_dir / "hosts.yml").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        return False
    host = hosts.get(_GITHUB_HOST) if isinstance(hosts, dict) else None
    return isinstance(host, dict) and bool(host.get("user")) and not host.get("oauth_token")


class GitHubCliSource:
    """Resolve ``GH_TOKEN`` from the host's signed-in ``gh`` session."""

    credential_name = GITHUB_TOKEN_NAME
    pack_capability = GITHUB_SESSION_CAPABILITY
    host_command = _GH_COMMAND

    def resolve(self, environ: Mapping[str, str]) -> Resolution:
        executable = shutil.which(self.host_command, path=environ.get("PATH"))
        if executable is None:
            return Resolution.refused("missing_tool", "gh is not installed on the engine PATH")
        try:
            result = subprocess.run(
                [executable, "auth", "token", "--hostname", _GITHUB_HOST],
                capture_output=True,
                check=False,
                timeout=_GH_TIMEOUT_SECONDS,
                env={
                    name: value
                    for name, value in environ.items()
                    if name not in _GH_TOKEN_VARIABLES
                },
            )
        except subprocess.TimeoutExpired:
            return Resolution.refused("unresolved", "login could not be resolved (gh timed out)")
        except OSError:
            return Resolution.refused("missing_tool", "gh could not be run on the engine host")
        return self._classify(result, environ)

    @staticmethod
    def _classify(
        result: "subprocess.CompletedProcess[bytes]", environ: Mapping[str, str]
    ) -> Resolution:
        if result.returncode == 0:
            token = result.stdout.decode(errors="replace").strip()
            if token:
                return Resolution.resolved(token)
        diagnostics = result.stderr.decode(errors="replace").lower()
        has_no_token = result.returncode == 0 or any(
            marker in diagnostics for marker in _SIGNED_OUT_MARKERS
        )
        if any(marker in diagnostics for marker in _KEYRING_MARKERS) or (
            has_no_token and _login_is_held_in_keyring(environ)
        ):
            return Resolution.refused(
                "keyring_locked",
                "the host keyring holding the gh session is locked or cannot be read",
            )
        if has_no_token:
            return Resolution.refused("signed_out", "gh is not signed in to github.com")
        return Resolution.refused(
            "unresolved", f"login could not be resolved (gh exit status {result.returncode})"
        )


_REGISTRY: dict[str, CredentialSource] = {}


def register_credential_source(source: CredentialSource) -> None:
    """Register ``source`` for its credential name, replacing any earlier one."""
    _REGISTRY[source.credential_name] = source


def unregister_credential_source(credential_name: str) -> None:
    """Remove the source registered for ``credential_name``, if any."""
    _REGISTRY.pop(credential_name, None)


def lookup_credential_source(credential_name: str) -> CredentialSource | None:
    """Return the source registered for ``credential_name``, or ``None``."""
    return _REGISTRY.get(credential_name)


register_credential_source(GitHubCliSource())

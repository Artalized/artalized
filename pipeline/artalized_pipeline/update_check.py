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

"""Whether a newer platform version exists, and which public API major it serves.

The server's update-check call and `artalized server status` both call `check_for_updates` and
only show what it returns. It asks the package index this installation upgrades from for the
newest version this server can install, and the signed platform manifest for the public API major
of that version. The two fail on their own: without the index there is no answer, without the
manifest only the API major is unknown. When the operator switched the check off, it makes no
request and answers with the local facts. No exception leaves the check, and no text it returns or
logs holds the credentials of an index URL.
"""

import logging
import platform
import queue
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.tags import sys_tags
from packaging.version import InvalidVersion, Version

from artalized_pipeline.platform_version import PLATFORM_DISTRIBUTION
from artalized_pipeline.update_advice import UpgradeBlocker, find_blocker, manual_upgrade_steps
from artalized_pipeline.update_http import UpdateFetchError
from artalized_pipeline.update_index import (
    IndexConfigurationError,
    IndexPlan,
    resolve_package_indexes,
)
from artalized_pipeline.update_index_page import IndexFile, read_index_files
from artalized_pipeline.update_install import InstallMethod, detect_installation
from artalized_pipeline.update_manifest import (
    PLATFORM_MANIFEST_PUBLIC_KEY,
    PLATFORM_MANIFEST_URL,
    ManifestError,
    PlatformManifest,
    fetch_platform_manifest,
)
from artalized_pipeline.update_setting import update_check_is_on

__all__ = ["DEFAULT_TIMEOUT_SECONDS", "UpdateCheck", "check_for_updates"]

#: How long the index and the manifest each may take; both are read at the same time.
DEFAULT_TIMEOUT_SECONDS = 5.0

_NOT_FOUND = 404
#: Lets a request that times out by itself report its own reason first.
_GRACE_SECONDS = 0.5

_logger = logging.getLogger(__name__)


class _IndexQueryError(Exception):
    """The package index gave no usable answer. The message is safe to show."""


@dataclass(frozen=True)
class UpdateCheck:
    """The answer of one check. `unavailable_reason` is set when the newest version is unknown.

    `switched_off` means that nothing was asked, so every fact about newer versions is absent.

    `cannot_upgrade_reason` says why this server cannot upgrade itself. `manual_steps` upgrade it
    by hand, whether it can or not.
    """

    running_version: str
    switched_off: bool = False
    newest_version: str | None = None
    update_available: bool = False
    newest_public_api_major: int | None = None
    newest_public_api_major_reason: str | None = None
    unavailable_reason: str | None = None
    install_method: InstallMethod = InstallMethod.UNKNOWN
    can_upgrade: bool = False
    cannot_upgrade_reason: UpgradeBlocker | None = None
    cannot_upgrade_message: str | None = None
    manual_steps: tuple[str, ...] = ()


def check_for_updates(
    running_version: str,
    *,
    settings_files: Iterable[Path],
    registered_service: bool = False,
    upgrade_in_progress: bool = False,
    prefix: Path | None = None,
    environ: Mapping[str, str] | None = None,
    manifest_url: str = PLATFORM_MANIFEST_URL,
    public_key: str = PLATFORM_MANIFEST_PUBLIC_KEY,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
) -> UpdateCheck:
    """Compare `running_version` with the newest version this installation can upgrade to.

    The caller tells whether this server runs as the registered service and whether an upgrade is
    in progress; the check alone combines these facts into `can_upgrade`.

    `settings_files` are the files that can hold the `update_check` setting: the `server.json` of
    the server's workspace, if it has one, and `registered-service.json`. Pass a path also when
    the file does not exist. They are read before any request.

    `prefix` and `environ` describe the environment the server runs from and default to this
    process's own.
    """
    if update_check_is_on(settings_files):
        versions = _compare_versions(
            running_version, prefix, environ, manifest_url, public_key, timeout_seconds
        )
    else:
        versions = UpdateCheck(running_version, switched_off=True)
    installation = detect_installation(prefix)
    blocker = find_blocker(
        installation,
        running_version,
        versions.newest_version if versions.update_available else None,
        registered_service=registered_service,
        update_check_on=not versions.switched_off,
        upgrade_in_progress=upgrade_in_progress,
        unavailable_reason=versions.unavailable_reason,
        public_api_major=versions.newest_public_api_major,
        public_api_major_reason=versions.newest_public_api_major_reason,
        environ=environ,
    )
    return replace(
        versions,
        install_method=installation.method,
        can_upgrade=blocker is None,
        cannot_upgrade_reason=blocker.reason if blocker is not None else None,
        cannot_upgrade_message=blocker.message if blocker is not None else None,
        manual_steps=manual_upgrade_steps(
            installation,
            running_version,
            versions.newest_version if versions.update_available else None,
            registered_service=registered_service,
            environ=environ,
        ),
    )


def _compare_versions(
    running_version: str,
    prefix: Path | None,
    environ: Mapping[str, str] | None,
    manifest_url: str,
    public_key: str,
    timeout_seconds: float,
) -> UpdateCheck:
    """The versions and the API major only, without what this installation can do with them."""
    deadline = time.monotonic() + timeout_seconds + _GRACE_SECONDS
    pending_manifest = _in_background(
        lambda: _manifest_or_reason(manifest_url, public_key, timeout_seconds)
    )
    pending_newest = _in_background(
        lambda: _newest_or_reason(running_version, prefix, environ, timeout_seconds)
    )
    newest, unavailable_reason = _answer(pending_newest, "package index", deadline)
    manifest, manifest_reason = _answer(pending_manifest, "platform manifest", deadline)
    if newest is None:
        return UpdateCheck(running_version, unavailable_reason=unavailable_reason)
    api_major = manifest.public_api_major(str(newest)) if manifest is not None else None
    if manifest is not None and api_major is None:
        manifest_reason = f"the platform manifest does not list version {newest}"
    running = _parse_version(running_version)
    return UpdateCheck(
        running_version=running_version,
        newest_version=str(newest),
        update_available=running is not None and newest > running,
        newest_public_api_major=api_major,
        newest_public_api_major_reason=manifest_reason,
    )


def _in_background(lookup: Callable[[], tuple]) -> queue.SimpleQueue:
    """Run `lookup` in a daemon thread: no timeout covers a name lookup that hangs, and neither
    the caller nor the end of the process may wait for one."""
    answers: queue.SimpleQueue = queue.SimpleQueue()
    threading.Thread(target=lambda: answers.put(lookup()), daemon=True).start()
    return answers


def _answer(answers: queue.SimpleQueue, subject: str, deadline: float) -> tuple:
    try:
        answer = answers.get(timeout=max(deadline - time.monotonic(), 0))
    except queue.Empty:
        answer = None, f"the {subject} did not answer in time"
    return answer


def _manifest_or_reason(
    url: str, public_key: str, timeout_seconds: float
) -> tuple[PlatformManifest | None, str | None]:
    manifest, reason = None, None
    try:
        manifest = fetch_platform_manifest(url, public_key, timeout_seconds)
    except ManifestError as error:
        reason = str(error)
    except Exception as error:  # noqa: BLE001 -- no exception may leave the check
        reason = _unexpected("platform manifest", error)
    return manifest, reason


def _newest_or_reason(
    running_version: str,
    prefix: Path | None,
    environ: Mapping[str, str] | None,
    timeout_seconds: float,
) -> tuple[Version | None, str | None]:
    newest, reason = None, None
    try:
        plan = resolve_package_indexes(prefix, environ)
        newest = _newest_version(_listed_files(plan, timeout_seconds), running_version)
        if newest is None:
            reason = f"the package index lists no {PLATFORM_DISTRIBUTION} version for this server"
    except (IndexConfigurationError, _IndexQueryError) as error:
        reason = str(error)
    except Exception as error:  # noqa: BLE001 -- no exception may leave the check
        reason = _unexpected("package index", error)
    return newest, reason


def _unexpected(subject: str, error: Exception) -> str:
    # The exception's own text may quote an index URL, so only its type is shown and logged.
    _logger.warning("update check: reading the %s failed with %s", subject, type(error).__name__)
    return f"the {subject} could not be read ({type(error).__name__})"


# --- package index --------------------------------------------------------------------------


def _listed_files(plan: IndexPlan, timeout_seconds: float) -> list[IndexFile]:
    """The files of the first index that knows the package, or of all of them for pip.

    Only an index that answers "not found" is passed over: skipping one that fails could offer a
    package of the same name from another index.
    """
    deadline = time.monotonic() + timeout_seconds
    files: list[IndexFile] = []
    known = False
    for index in plan.indexes:
        if known and not plan.merge:
            break
        try:
            files += read_index_files(
                index.url, timeout_seconds=max(deadline - time.monotonic(), 0.1)
            )
            known = True
        except UpdateFetchError as error:
            if error.status != _NOT_FOUND:
                raise _IndexQueryError(f"the package index is not available: {error}") from None
    if not known:
        shown = ", ".join(index.shown_url for index in plan.indexes)
        raise _IndexQueryError(f"no package named {PLATFORM_DISTRIBUTION} on {shown}")
    return files


# --- versions -------------------------------------------------------------------------------


def _newest_version(files: list[IndexFile], running_version: str) -> Version | None:
    """The newest version with a file this Python can install; a pre-release only for a server
    that runs one itself."""
    running = _parse_version(running_version)
    pre_releases = running is not None and running.is_prerelease
    supported_tags = frozenset(sys_tags())
    offered = [
        file.version
        for file in files
        if not file.yanked
        and (file.tags is None or not supported_tags.isdisjoint(file.tags))
        and _accepts_this_python(file.requires_python)
        and (pre_releases or not file.version.is_prerelease)
    ]
    return max(offered, default=None)


def _accepts_this_python(requires_python: str | None) -> bool:
    if not requires_python:
        return True
    try:
        return SpecifierSet(requires_python).contains(platform.python_version(), prereleases=True)
    except InvalidSpecifier:
        return False


def _parse_version(text: str) -> Version | None:
    try:
        return Version(text)
    except InvalidVersion:
        return None

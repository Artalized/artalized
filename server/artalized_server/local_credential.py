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

"""The credential that lets the owner's own programs on this computer in.

In remote-access mode every connection looks local, because a tunnel ends on this computer,
so the server trusts none of them for where it comes from. A program can still prove that it
runs under the account of the owner: it reads a file that only that account can read. The
server writes a new value at every start and removes the file when it stops.
"""

import os
import secrets
import tempfile
from pathlib import Path

LOCAL_CREDENTIAL_DIRECTORY = "local-access"


def local_credential_path(port: int) -> Path:
    """Return where the server that listens on *port* keeps its credential."""
    return Path.home() / ".artalized" / LOCAL_CREDENTIAL_DIRECTORY / str(port)


def write_local_credential(path: Path) -> str:
    """Store a new credential at *path*, readable by this account only, and return it."""
    credential = secrets.token_urlsafe(32)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    # `mkstemp` creates the file with mode 0600, and the replacement keeps it.
    descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".new-")
    try:
        with os.fdopen(descriptor, "w", encoding="ascii") as handle:
            handle.write(credential)
        os.replace(temporary, path)
    except OSError:
        Path(temporary).unlink(missing_ok=True)
        raise
    return credential


def remove_local_credential(path: Path) -> None:
    path.unlink(missing_ok=True)

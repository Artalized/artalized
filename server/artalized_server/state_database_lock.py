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

"""One server per state database.

A starting server ends every run its database shows as running, because after a crash nobody else
would. On a database another live server uses, that ends the other server's runs, so a server holds
an exclusive lock on its database for as long as it runs and refuses to start without it. The lock
belongs to the open file: the kernel releases it when the process ends, however it ends, and the
file itself stays behind. Child processes do not inherit it.
"""

from pathlib import Path
from typing import TextIO

LOCK_SUFFIX = ".server.lock"


class StateDatabaseInUseError(RuntimeError):
    """Another live server uses the state database."""


def lock_state_database(db_path: Path) -> TextIO | None:
    """Lock *db_path* for this server; the lock holds until the returned file is closed.

    Returns ``None`` on a platform without advisory file locks, where nothing is checked.

    Raises:
        StateDatabaseInUseError: When another server holds the lock, naming its pid when it is known.
    """
    try:
        import fcntl
    except ImportError:
        return None

    lock_path = db_path.with_name(db_path.name + LOCK_SUFFIX)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as error:
        handle.seek(0)
        holder = handle.read().strip()
        handle.close()
        named = f" (pid {holder})" if holder else ""
        raise StateDatabaseInUseError(
            f"another Artalized server{named} is using the state database {db_path}. Starting a second "
            "one would end the runs of the first. Use the running server, stop it first, or give this "
            "one its own database with --db."
        ) from error
    return handle


def record_lock_holder(handle: TextIO, pid: int) -> None:
    """Write the pid of the server that holds the lock into the lock file."""
    handle.truncate(0)
    handle.write(f"{pid}\n")
    handle.flush()

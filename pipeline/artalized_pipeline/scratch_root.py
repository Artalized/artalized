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

"""The directory under which every run keeps its temporary files.

It sits in the shared temporary folder, where any account of the computer can create the name first.
A step's inputs, outputs and login copies go here, so the directory has to belong to this account and
to be closed to every other one.
"""

import os
import stat
from pathlib import Path

_SHARED_NAME = Path("/tmp/artalized")


class ScratchRootError(RuntimeError):
    """The directory for temporary files belongs to someone else."""


def default_scratch_root(shared_name: Path = _SHARED_NAME) -> Path:
    """Return *shared_name*, or a name of this account's own when another account holds it."""
    if _belongs_to_someone_else(shared_name):
        return shared_name.with_name(f"{shared_name.name}-{os.getuid()}")
    return shared_name


def prepare_scratch_root(root: Path) -> None:
    """Create *root* when it is absent, and close it to every other account.

    Raises:
        ScratchRootError: Another account made it, or it is not a directory.
    """
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if _belongs_to_someone_else(root):
        raise ScratchRootError(
            f"{root} is not a directory of this account, so the temporary files of a run are not "
            "safe there. Remove it and start the run again."
        )
    if stat.S_IMODE(root.stat().st_mode) != 0o700:
        root.chmod(0o700)


def _belongs_to_someone_else(path: Path) -> bool:
    try:
        status = path.lstat()
    except FileNotFoundError:
        return False
    return not stat.S_ISDIR(status.st_mode) or status.st_uid != os.getuid()

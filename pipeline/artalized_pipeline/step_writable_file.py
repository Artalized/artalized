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

"""Writes a host file into a folder that a step can write too.

The step can leave a link under the name of the file, to a file of the owner. Opening that
name for writing would follow the link, so the host never does.
"""

import contextlib
import os
import tempfile
import uuid
from pathlib import Path


def write_below(folder: Path, relative: Path, text: str) -> None:
    """Put a new file with *text* at *relative* in *folder*, and make the folders it needs.

    Raises:
        OSError: A step put a link or a file in the place of one of those folders.
    """
    parent = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for name in relative.parts[:-1]:
            with contextlib.suppress(FileExistsError):
                os.mkdir(name, dir_fd=parent)
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = child
        temporary = f".{relative.name}.{uuid.uuid4().hex}"
        descriptor = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode=0o600, dir_fd=parent
        )
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(temporary, relative.name, src_dir_fd=parent, dst_dir_fd=parent)
    finally:
        os.close(parent)


def replace_file(path: Path, text: str) -> None:
    """Put a new file with *text* at *path*, readable by the owner only.

    Whatever is there now, a link included, is replaced and not followed.
    """
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise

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

"""Environment-isolation helpers shared by server tests."""

from __future__ import annotations

from pathlib import Path


def isolated_environment_prefix(home: Path) -> list[str]:
    """Return an ``env`` invocation that strips the harness variables for a child.

    ``sudo`` may or may not reset the caller's environment depending on the
    host's sudoers policy, so the child is cleaned explicitly inside the
    namespace: the sandbox kill switch, pack-source override and PYTHONPATH are
    unset, and HOME is an empty directory so the owner's ~/.artalized is never
    read.
    """
    return [
        "env",
        "-u",
        "ARTALIZED_SANDBOX",
        "-u",
        "ARTALIZED_PACK_SOURCE",
        "-u",
        "PYTHONPATH",
        f"HOME={home}",
    ]

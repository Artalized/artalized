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

"""What a node's sandbox receives to reach the origin through the git broker (REQ-SECURITY-012).

The node-side half of the capability: the remote helper executable, the socket bind, the
``GIT_CONFIG_*`` override that routes the captured origin URL to the helper, and the refusing variant a
node without origin access gets. The host-side broker and its push policy live in
:mod:`artalized_pipeline.git_publish_broker`; the runner consumes this module only. Nothing SSH-related is
ever bound or injected.
"""

import shutil
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from .sandbox import merge_git_config_env

HELPER_COMMAND_NAME = "git-remote-artalized"
HELPER_SOURCE_NAME = "git_remote_artalized.py"
SOCKET_ENV_VAR = "ARTALIZED_GIT_BROKER_SOCKET"
REFUSAL_ENV_VAR = "ARTALIZED_GIT_BROKER_REFUSAL"
HELPER_URL = "artalized::origin"


@dataclass(frozen=True)
class GitBrokerConveyance:
    """What a node's sandbox receives to reach the origin through the broker.

    The empty value conveys nothing. Never contains a key, an agent socket or a
    path under the operator's home directory.

    Attributes:
        env: Plain environment variables (the broker socket or the refusal text).
        git_config: ``(key, value)`` git configuration overrides, delivered
            through the ``GIT_CONFIG_*`` channel by :meth:`merged_env`.
        executables: The remote helper, exposed by command name.
        writable_paths: Engine-created scratch directories to bind writable.
        socket_binds: Sandbox destination -> host broker socket.
    """

    env: Mapping[str, str] = field(default_factory=dict)
    git_config: tuple[tuple[str, str], ...] = ()
    executables: Mapping[str, Path] = field(default_factory=dict)
    writable_paths: tuple[Path, ...] = ()
    socket_binds: Mapping[Path, Path] = field(default_factory=dict)

    def merged_env(self, existing_env: Mapping[str, str]) -> dict[str, str]:
        """Return ``existing_env`` extended with this conveyance's variables and git config."""
        return merge_git_config_env({**existing_env, **self.env}, self.git_config)


def _origin_rewrite(origin_url: str) -> tuple[tuple[str, str], ...]:
    """Route every access to the captured origin URL to the remote helper."""
    return ((f"url.{HELPER_URL}.insteadOf", origin_url),)


def write_remote_helper(scratch_dir: Path) -> Path:
    """Write the engine-owned remote helper into ``scratch_dir`` and return its path."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    helper_path = scratch_dir / HELPER_COMMAND_NAME
    shutil.copyfile(Path(__file__).with_name(HELPER_SOURCE_NAME), helper_path)
    helper_path.chmod(0o755)
    return helper_path


def brokered_conveyance(socket_path: Path, origin_url: str) -> GitBrokerConveyance:
    """Return the conveyance of a running broker at ``socket_path``: socket, helper, git override."""
    scratch_dir = socket_path.parent
    helper_path = write_remote_helper(scratch_dir)
    return GitBrokerConveyance(
        env={SOCKET_ENV_VAR: str(socket_path)},
        git_config=_origin_rewrite(origin_url),
        executables={HELPER_COMMAND_NAME: helper_path},
        writable_paths=(scratch_dir,),
        socket_binds={socket_path: socket_path},
    )


def refusing_conveyance(scratch_dir: Path, origin_url: str, message: str) -> GitBrokerConveyance:
    """Return a conveyance whose helper answers every access with ``message``.

    Installed for a node that holds no origin access, so git prints a named
    refusal instead of a bare SSH failure. No socket and no broker exist.
    """
    helper_path = write_remote_helper(scratch_dir)
    return GitBrokerConveyance(
        env={REFUSAL_ENV_VAR: message},
        git_config=_origin_rewrite(origin_url),
        executables={HELPER_COMMAND_NAME: helper_path},
    )

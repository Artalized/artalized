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

"""Asks the owner, at the terminal, for the permissions a pack needs before it can be used."""

from collections.abc import Sequence
from typing import TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.first_use_registration import ACCEPTING_ANSWERS, default_is_interactive
from artalized_cli.pack import GRANT_RESPONSE_TYPES, build_grant_request
from artalized_cli.run_attach import StdinReader

__all__ = ["PERMISSIONS_MISSING_CODE", "ask_for_permissions", "grant_commands"]

# The code the server refuses a start with, before any run exists.
PERMISSIONS_MISSING_CODE = "pack_permissions_missing"

_GRANT_TIMEOUT_SECONDS = 30.0

_DESCRIPTIONS = {
    "oauth_session": "run AI steps with your Claude login",
    "github_session": "use your GitHub login in the steps that ask for it",
    "repositories": "reach the other repositories this project declared, in the steps that ask",
    "generated_executables": "run the programs its generator declares",
}


def grant_commands(pack: str, capabilities: Sequence[str]) -> list[str]:
    """The command that allows each of *capabilities* to *pack*."""
    return [
        f"artalized pack grant --capability {capability} --pack {pack}"
        for capability in capabilities
    ]


async def ask_for_permissions(
    client: RequestCapableClient,
    pack: str,
    capabilities: Sequence[str],
    *,
    stdin_reader: StdinReader,
    stderr: TextIO,
) -> bool:
    """Ask once for all of *capabilities* and store a yes; True when the pack holds them now.

    Without a terminal nobody can answer, so nothing is asked.
    """
    if not default_is_interactive():
        return False
    print(f"The pack '{pack}' can be used once it may:", file=stderr)
    for capability in capabilities:
        print(f"  - {_DESCRIPTIONS.get(capability, capability)}", file=stderr)
    stderr.write("Allow all of this, now and in later runs? [y/N] ")
    stderr.flush()
    if stdin_reader().strip().lower() not in ACCEPTING_ANSWERS:
        return False
    for capability in capabilities:
        reply = await client.request(
            build_grant_request(pack, capability),
            expected_types=GRANT_RESPONSE_TYPES,
            timeout=_GRANT_TIMEOUT_SECONDS,
        )
        if reply.get("type") == "error":
            print(f"error: {reply.get('message', 'the grant failed')}", file=stderr)
            return False
    return True

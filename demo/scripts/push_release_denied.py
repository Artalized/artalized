#!/usr/bin/env python3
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

"""Demo release-push node - deterministic environmental failure (REQ-PIPELINE-113).

Prints the message git writes when a remote rejects the node's credentials,
then exits non-zero with no return-code routing declared, so the failure is
terminal. The cause is the remote's authentication, not the node's code, so
the Agent Watchdog classifies it as ``git_remote_unavailable`` and does not
dispatch a repair: no code edit can fix a rejected credential.
"""

import sys


def main() -> None:
    upstream = sys.stdin.read().strip()
    print(f"[push_release] push started (upstream: {upstream or '<empty>'})")
    print(
        "fatal: Authentication failed for 'https://github.com/example/release.git/'",
        file=sys.stderr,
    )
    sys.exit(128)


if __name__ == "__main__":
    main()

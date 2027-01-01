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

"""One-shot subcommand handlers for the admin CLI.

Subcommand modules are imported lazily by ``cli/artalized_cli/app.py`` only when the
matching argparse subcommand is invoked, so ``--help`` and each subcommand do
not pay the import cost of the other handlers.
"""

# Exit codes shared across subcommand handlers, so subcommand callers, tests, and
# any future shell wrapper agree on a single mapping.
EXIT_OK: int = 0
EXIT_RUNTIME: int = 1
EXIT_INPUT: int = 2
EXIT_NOT_AUTHORIZED: int = 3
EXIT_OTHER_SERVER: int = 4

#!/bin/sh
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
# Reference helper of wrapped-deploy.sh for example-watchdog-helper-repair: always fails, so the
# watchdog-bound repair pipeline has a defect to patch in a helper. It is never changed; the repair
# publishes a patched copy and the engine puts it in force through a shadow pack root.
echo "deploy failed: the installed helper script is broken" >&2
exit 2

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

# Noop pass node -- forwards the upstream output unchanged.
#
# The engine executes a script node by running the resolved command with the
# resolved upstream output piped into stdin and capturing stdout as the node's
# output. This script therefore reads stdin and writes it back verbatim: the
# smallest possible node that still participates in output propagation.
#
# A start node has no upstream, so stdin is empty. The script emits a fixed
# marker line in that case so the run monitor shows a non-empty output rather
# than a blank panel.
#
# It is POSIX shell rather than Python on purpose: a script node runs inside a sandbox
# whose PATH holds only the base runtime, so a machine with the sandbox prerequisite but no
# system python3 (a bare container, a uv-only host) could not run a Python node.

# The trailing marker character keeps trailing newlines, which command substitution strips.
content=$(cat; printf x)
content=${content%x}

case $content in
    *[![:space:]]*) printf '%s' "$content" ;;
    *) printf '%s' "[noop-pass] no upstream input" ;;
esac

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

# Noop echo node -- prefixes the upstream output with "echo: ".
#
# Reads the upstream node's output from stdin and writes the prefixed text to
# stdout, following the same stdin/stdout contract the engine's script node
# executor establishes. The prefix is what makes edge traversal observable: the
# downstream output differs from the upstream output, so a run that renders
# "echo: ..." proves the edge carried the value.
#
# POSIX shell for the same reason as pass.sh: the sandbox PATH holds no Python interpreter.

content=$(cat; printf x)
content=${content%x}

case $content in
    *[![:space:]]*) printf 'echo: %s' "$content" ;;
    *) printf '%s' "[noop-echo] no upstream input" ;;
esac

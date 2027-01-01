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
#
# Generic .venv auto-activation hook for interactive bash shells. Not specific to any
# project: on every prompt it walks up from the current directory looking for the
# nearest ancestor `.venv/bin/activate`, activates it if not already active, and
# deactivates when you leave that tree. Installed into a developer's shell rc file by
# scripts/install-shell-hooks.sh; safe to source multiple times.

_venv_auto_activate() {
    local dir="$PWD" venv_path=""
    while [ "$dir" != "/" ]; do
        if [ -f "$dir/.venv/bin/activate" ]; then
            venv_path="$dir/.venv"
            break
        fi
        dir="$(dirname "$dir")"
    done

    if [ -n "$venv_path" ]; then
        [ "$VIRTUAL_ENV" != "$venv_path" ] && source "$venv_path/bin/activate"
    elif [ -n "$VIRTUAL_ENV" ]; then
        deactivate
    fi
}
PROMPT_COMMAND="_venv_auto_activate${PROMPT_COMMAND:+; $PROMPT_COMMAND}"

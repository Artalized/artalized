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

"""Run-mode vocabulary and the layered resolution of the default run mode.

``artalized run`` either blocks until the run reaches a terminal state
(*attached*, the historical behaviour) or submits the run, prints its id, and
returns immediately (*detached*). Which one applies when no flag is given is a
**caller** concern, never a property of the pipeline: the same pipeline must
behave the same way for every invoker, and a pipeline-declared default would
both destroy that predictability and be honoured by only one host. The pipeline
contributes facts (traits); the CLI owns this policy.

The default is resolved across four layers, each overriding the one before it:

1. the built-in default (``attached``),
2. the committed project config (``.artalized/config.json``, ``cli.default_run_mode``),
3. the per-machine user config (``~/.artalized/config.toml``, ``[cli] default_run_mode``),
4. the per-invocation flag, which always wins.

The user layer deliberately overrides the project layer, inverting the rule that
governs aliases. An alias defines what a name *means* and is shared project
semantics; a run mode defines how this human's terminal behaves and belongs to
whoever is typing.

Only ``attached`` and ``detached`` are accepted. Any other configured value is a
config-parse-time error, so it surfaces at startup rather than mid-invocation.
"""

ATTACHED: str = "attached"
DETACHED: str = "detached"

VALID_RUN_MODES: frozenset[str] = frozenset({ATTACHED, DETACHED})

# Layer 1: the built-in default applied when no config layer and no flag speak.
BUILTIN_DEFAULT_RUN_MODE: str = ATTACHED

# Config key naming, shared by both layers so the two readers cannot drift.
CONFIG_SECTION: str = "cli"
CONFIG_KEY: str = "default_run_mode"


class InvalidRunModeError(ValueError):
    """Raised when a configured run mode is not ``attached`` or ``detached``.

    Carries a machine-readable ``code`` so the command layer can format the
    structured ``error[<code>]: <message>`` envelope the rest of the CLI uses.
    """

    code: str = "invalid_run_mode"

    def __init__(self, value: object, origin: str) -> None:
        self.value = value
        self.origin = origin
        accepted = ", ".join(sorted(VALID_RUN_MODES))
        super().__init__(
            f"{CONFIG_SECTION}.{CONFIG_KEY} in {origin} must be one of {accepted}; got {value!r}"
        )


def validate_run_mode(value: object, origin: str) -> str:
    """Return ``value`` when it names a run mode, else raise.

    ``origin`` names the config file the value came from so the error points the
    reader at the exact file to fix.
    """
    if not isinstance(value, str) or value not in VALID_RUN_MODES:
        raise InvalidRunModeError(value, origin)
    return value


def resolve_run_mode(
    *,
    flag_mode: str | None,
    user_default: str | None,
    project_default: str | None,
) -> str:
    """Resolve the effective run mode from the four layers, highest first.

    Each argument is ``None`` when its layer expresses no opinion. The flag
    always wins; below it the user config beats the project config; the built-in
    default applies when nothing speaks.
    """
    for candidate in (flag_mode, user_default, project_default):
        if candidate is not None:
            return candidate
    return BUILTIN_DEFAULT_RUN_MODE


def flag_mode_from_args(*, detach: bool, attach: bool) -> str | None:
    """Map the mutually exclusive ``--detach`` / ``--attach`` pair to a mode.

    Returns ``None`` when neither flag was supplied, so the configured layers
    decide. Argparse enforces that the two are never both set.
    """
    if detach:
        return DETACHED
    if attach:
        return ATTACHED
    return None

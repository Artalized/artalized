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

"""Build the redacted transcript record of one agent invocation.

REQ-PIPELINE-111 (AC-004, D-10, D-11). The record is taken from the
invocation's own evidence -- argv, raw stream-json stdout and stderr -- never
from the tool's on-disk session files, so it survives deletion of the scratch
home. The environment is never part of it, and the values of secret-bound
inputs (see ``invocation_evidence.SECRET_KEY_PATTERN``) are replaced by
``***``.
"""

from collections.abc import Sequence

from .invocation_evidence import InvocationEvidence

REDACTION = "***"


def redact(text: str, secrets: Sequence[str]) -> str:
    """Replace every non-empty secret in `text` with ``***``, longest first."""
    redacted = text
    for secret in sorted({value for value in secrets if value}, key=len, reverse=True):
        redacted = redacted.replace(secret, REDACTION)
    return redacted


def transcript_record(evidence: InvocationEvidence) -> tuple[list[str], str, str]:
    """Return the redacted ``(argv, stdout, stderr)`` to store for an invocation."""
    secrets = evidence.secret_values
    return (
        [redact(token, secrets) for token in evidence.command],
        redact(evidence.stdout, secrets),
        redact(evidence.stderr, secrets),
    )

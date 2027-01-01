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

"""Registration-access decision for the ``register_pipeline`` path.

The decision is a pure function so it is exhaustively unit-testable without a
live WebSocket connection, and so the same logic drives both the live gate (in
the WebSocket handler) and the restart re-validation (in the server core). The
caller supplies the resolved owner status, caller email, and active policy; this
module never reads configuration or connection state itself.

The owner is an always-permitted baseline across every policy: switching to
``allowlisted`` or ``owner-only`` can never lock the workspace owner out of
registration. The registration allowlist therefore *adds* permitted non-owner
identities rather than replacing the owner gate — it composes with, and does not
overload, the owner-identification model used by the other mutation paths.
"""

from .registration_policy import RegistrationPolicy


def is_registration_permitted(
    *,
    policy: RegistrationPolicy,
    is_owner: bool,
    caller_email: str | None,
    registration_allowlist: frozenset[str] | None,
) -> bool:
    """Return whether a caller may register under the active policy.

    ``policy`` is the active registration policy. ``is_owner`` is the resolved
    workspace-owner status of the caller (localhost trust or matching owner
    subject). ``caller_email`` is the caller's verified email (``None`` when
    unauthenticated / anonymous). ``registration_allowlist`` is the dedicated
    server-level registration allowlist (``None`` when unset).
    """
    if policy is RegistrationPolicy.OPEN:
        return True
    # The owner may always register, regardless of the mode (owner-only baseline).
    if is_owner:
        return True
    if policy is RegistrationPolicy.OWNER_ONLY:
        return False
    # RegistrationPolicy.ALLOWLISTED: a non-owner is permitted only when its
    # verified email is present in the registration allowlist.
    if caller_email is None or registration_allowlist is None:
        return False
    return caller_email in registration_allowlist

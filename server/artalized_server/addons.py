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

"""The authorization decision for a governed add-on request.

This module holds the one place an *allow* decision can be produced for an
add-on. It is deliberately pure -- it takes a verb, a resolved scope and the
grants currently held by the identity, and returns a decision. It reads no
store, touches no connection, and caches nothing: the caller performs the live
grant lookup per request, which is what makes a revocation take effect on the
add-on's very next request.

The model is deny-by-default. A decision is ``allowed`` only when the verb is a
connection-lifecycle verb that exposes no workspace state, or when the identity
holds a grant for exactly the capability the verb requires on a scope that
covers the request.

The module also owns the other half of the principal question -- *whether* a
verified identity is an add-on at all -- as an equally pure classification over
an add-on registry row (``AddonNamespaceState``).
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import Enum

from .capabilities import (
    GLOBAL_SCOPE,
    NO_PACK,
    OWNER_ONLY_VERBS,
    UNSCOPED_VERBS,
    VERB_CAPABILITIES,
    Capability,
)
from .state import AddonGrantRow, AddonIdentityRow


class AddonNamespaceState(Enum):
    """Where a verified identity sits relative to the add-on identity namespace.

    Add-on principals and first-party user accounts are keyed by the same string
    (the verified email claim), so "is this an add-on?" is only answerable
    durably if the server keeps its own record of namespace membership. This
    enum is that answer, and it has three values rather than two on purpose:

    - ``ABSENT`` -- not an add-on identity; may hold a first-party session.
    - ``ACTIVE`` -- an add-on; binds as an add-on principal, confined to grants.
    - ``WITHDRAWN`` -- an identity an operator has withdrawn from the add-on
      namespace. It binds as *nothing*: treating it as ABSENT is precisely the
      escalation withdrawal must never cause, because a withdrawn add-on is
      necessarily still on the account allowlist and would return as an
      unconfined first-party principal on its next connect.
    """

    ABSENT = "absent"
    ACTIVE = "active"
    WITHDRAWN = "withdrawn"


def addon_namespace_state(row: AddonIdentityRow | None) -> AddonNamespaceState:
    """Classify an add-on registry lookup result into its namespace state."""
    if row is None:
        return AddonNamespaceState.ABSENT
    if row.withdrawn_at is not None:
        return AddonNamespaceState.WITHDRAWN
    return AddonNamespaceState.ACTIVE


@dataclass(frozen=True)
class AuthorizationDecision:
    """The outcome of evaluating one add-on request.

    ``reason`` is a stable machine-readable code describing *why* the decision
    fell out the way it did; it is recorded in the audit trail and echoed to the
    caller so an add-on developer can tell a missing grant apart from a verb that
    is not grantable at all.
    """

    allowed: bool
    reason: str
    message: str
    capability: str | None
    scope: str


def evaluate_addon_request(
    verb: str, scope: str, grants: Iterable[AddonGrantRow], target_pack: str = NO_PACK
) -> AuthorizationDecision:
    """Decide whether an add-on may invoke *verb* against *scope*.

    ``scope`` is the workspace the request targets, or ``GLOBAL_SCOPE`` when the
    request names no workspace. A request that names no workspace is satisfied
    only by a global grant: an add-on confined to one workspace must not reach a
    server-wide listing simply because the verb takes no workspace argument.

    ``target_pack`` is the pack the request's target carries provenance for, or
    ``NO_PACK`` when the verb has no pack dimension or the target itself carries
    no pack provenance. A pack-qualified grant covers a request only when
    ``target_pack`` matches its own pack exactly; an unqualified grant (the
    default) covers any ``target_pack``, which is what keeps a grant's meaning
    unchanged for every verb this requirement does not touch (REQ-SERVER-033
    AC-001).
    """
    if verb in UNSCOPED_VERBS:
        return AuthorizationDecision(
            allowed=True,
            reason="unscoped_verb",
            message=f"{verb!r} exposes no workspace state and requires no grant",
            capability=None,
            scope=scope,
        )
    if verb in OWNER_ONLY_VERBS:
        return AuthorizationDecision(
            allowed=False,
            reason="owner_only_verb",
            message=(
                f"{verb!r} administers the platform and is reserved to the "
                "workspace owner; no add-on grant can unlock it"
            ),
            capability=None,
            scope=scope,
        )
    capability = VERB_CAPABILITIES.get(verb)
    if capability is None:
        return AuthorizationDecision(
            allowed=False,
            reason="unclassified_verb",
            message=f"{verb!r} has no capability classification and is denied by default",
            capability=None,
            scope=scope,
        )
    grant_list = list(grants)
    if _holds_grant(grant_list, capability, scope, target_pack):
        return AuthorizationDecision(
            allowed=True,
            reason="grant_matched",
            message=f"identity holds {capability.value!r} on {scope!r}",
            capability=capability.value,
            scope=scope,
        )
    blocking_pack = _pack_blocking_grant(grant_list, capability, scope, target_pack)
    if blocking_pack is not None:
        target_pack_clause = (
            "the target carries no pack provenance"
            if target_pack == NO_PACK
            else f"qualified to pack {target_pack!r}"
        )
        return AuthorizationDecision(
            allowed=False,
            reason="pack_not_covered",
            message=(
                f"{verb!r} requires {capability.value!r} on {scope!r}, but "
                f"{target_pack_clause}, and the held grant covers only pack "
                f"{blocking_pack!r}"
            ),
            capability=capability.value,
            scope=scope,
        )
    return AuthorizationDecision(
        allowed=False,
        reason="capability_not_granted",
        message=(
            f"{verb!r} requires the {capability.value!r} capability on {scope!r}, "
            "which this add-on has not been granted"
        ),
        capability=capability.value,
        scope=scope,
    )


def evaluate_addon_request_scopes(
    verb: str,
    scopes: Sequence[str],
    grants: Iterable[AddonGrantRow],
    target_pack: str = NO_PACK,
) -> AuthorizationDecision:
    """Decide whether an add-on may invoke *verb* against every scope it targets.

    A request can name more than one workspace handle (``runs.get`` carries both
    a ``project_id`` and a ``run_id``, and nothing forces them to agree). The
    grant must cover *all* resolved scopes, so attaching a granted handle
    alongside an ungranted one cannot buy access: the first uncovered scope
    decides and its denial is what the caller and the audit trail see.

    An empty *scopes* means the request named no workspace at all, which is
    evaluated against ``GLOBAL_SCOPE`` -- satisfied only by a global grant.

    ``target_pack`` is resolved once for the whole request (a request targets
    at most one pack-provenanced resource) and applied to every scope check.
    """
    grant_list = list(grants)
    targets = tuple(scopes) or (GLOBAL_SCOPE,)
    decision = None
    for scope in targets:
        decision = evaluate_addon_request(verb, scope, grant_list, target_pack)
        if not decision.allowed:
            return decision
    return decision


def holds_read_grant(grants: Iterable[AddonGrantRow], scope: str) -> bool:
    """Return whether *grants* admit reading *scope*.

    Server-pushed events carry no verb, so the egress filter asks this directly:
    an add-on may observe a workspace only while it holds the same ``read``
    capability that admits the request-path read verbs on that workspace. No
    push event carries a pack dimension, so only an unqualified grant (the
    default ``target_pack=NO_PACK``) admits it -- a pack-qualified `read` grant
    narrows the request path the same way it narrows every other pack-less
    surface.
    """
    return _holds_grant(list(grants), Capability.READ, scope, NO_PACK)


def _pack_covers(grant_pack: str, target_pack: str) -> bool:
    """Return whether a grant's pack qualifier covers *target_pack*.

    An unqualified grant (``grant_pack == NO_PACK``) covers any target,
    including one with no pack provenance -- this is what "keeps exactly the
    meaning it has today" means for a grant nobody pack-qualified. A qualified
    grant covers only an exact match: a different pack, and a target with no
    provenance at all (``target_pack == NO_PACK``), are both uncovered.
    """
    return grant_pack == NO_PACK or grant_pack == target_pack


def _holds_grant(
    grants: Iterable[AddonGrantRow], capability: Capability, scope: str, target_pack: str
) -> bool:
    """Return whether any grant covers *capability* on *scope* for *target_pack*.

    A grant on ``GLOBAL_SCOPE`` covers every workspace scope. The converse never
    holds: a grant on one workspace never satisfies a global-scope request.
    """
    for grant in grants:
        if grant.capability != capability.value:
            continue
        if grant.scope != scope and grant.scope != GLOBAL_SCOPE:
            continue
        if _pack_covers(grant.pack, target_pack):
            return True
    return False


def _pack_blocking_grant(
    grants: Iterable[AddonGrantRow], capability: Capability, scope: str, target_pack: str
) -> str | None:
    """Return the pack of a scope-and-capability-matching grant the pack qualifier blocked.

    Distinguishes a denial caused specifically by the pack qualifier
    (REQ-SERVER-033 AC-006) from a plain missing grant: this returns non-``None``
    only when a grant otherwise admits the request but its pack qualifier does
    not cover ``target_pack``. When several such grants exist, the first match
    is reported -- any of them names a real cause of the denial.
    """
    for grant in grants:
        if grant.capability != capability.value:
            continue
        if grant.scope != scope and grant.scope != GLOBAL_SCOPE:
            continue
        # Reached only when `_pack_covers` already failed for every grant, so
        # every remaining candidate here is qualified and mismatched.
        return grant.pack
    return None

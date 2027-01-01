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

"""Capability vocabulary for governed add-on access to the public WebSocket API.

An *add-on* is a third-party client that authenticates as its own identity and is
confined by capability grants rather than by an OS sandbox. This module owns the
single declaration of what may be granted:

- ``Capability`` -- the grantable verb classes (``read``, ``trigger``, ``write``).
- ``VERB_CAPABILITIES`` -- the capability every dispatchable verb requires.
- ``VERB_SCOPE_SOURCES`` -- the message fields that carry each verb's *actual*
  target, so the authorization scope is derived from the handle the handler
  operates on rather than from any workspace handle the caller cares to attach.
- ``UNSCOPED_VERBS`` -- connection-lifecycle verbs admitted for any authenticated
  principal because they expose no workspace state.
- ``OWNER_ONLY_VERBS`` -- governance verbs that are *not grantable at all*; no
  grant can unlock them for an add-on, so administering the platform stays with
  the workspace owner.

Keeping this a pure module (no store, no WebSocket types) lets the classification
be exhaustively unit-tested, and lets a test assert that every verb reachable
through the dispatch table is classified -- a verb added without a classification
is a test failure rather than a silently reachable surface.
"""

from enum import Enum

# Scope sentinel for a grant that is not confined to one workspace. A grant on
# this scope satisfies any workspace scope; the reverse never holds.
GLOBAL_SCOPE = "*"

# Pack sentinel shared by grants and targets. On a grant it means "unqualified"
# -- the grant carries no pack qualifier and covers any target, which is
# exactly its meaning before the pack qualifier existed (REQ-SERVER-033
# AC-001). On a target it means "no pack provenance to check against" -- either
# the verb has no pack dimension at all, or the target it resolved to (e.g. a
# workspace-local pipeline under `.artalized/pipelines/`) was never installed
# from a pack. A target of ``NO_PACK`` is covered only by an unqualified grant:
# a pack-qualified grant never falls through to a wide match just because the
# target happens to carry no provenance.
NO_PACK = ""


class Capability(str, Enum):
    """The capability classes an add-on grant may carry.

    Inheriting from ``str`` lets a member serialize directly to its wire value,
    matching the existing ``AccessLevel`` and ``AuthMode`` enums.
    """

    READ = "read"
    TRIGGER = "trigger"
    WRITE = "write"


class CapabilityValueError(ValueError):
    """Raised when a capability value is not a recognised capability."""


def parse_capability(value: str) -> Capability:
    """Parse a wire string into a ``Capability``, failing on any other value."""
    try:
        return Capability(value)
    except ValueError as exc:
        valid = ", ".join(capability.value for capability in Capability)
        raise CapabilityValueError(
            f"Invalid capability value {value!r}. Valid values: {valid}"
        ) from exc


class PackSandboxCapability(str, Enum):
    """Capabilities grantable to a *pack* rather than to an add-on identity.

    A different grant dimension from ``Capability``: ``Capability`` classifies the
    verbs an add-on WebSocket client may invoke against the public API.
    ``PackSandboxCapability`` instead gates engine-side sandbox behavior for a pack's own
    nodes -- the executing pack is the principal, not a connected
    client -- so it is kept as its own vocabulary rather than added to
    ``Capability``, where it would misleadingly appear alongside the add-on verb
    classes.

    ``OAUTH_SESSION`` is REQ-SECURITY-004's per-pack narrowing of the
    REQ-SECURITY-003 OAuth-session credential grant: a pack must hold this
    capability, and the server-wide ``ARTALIZED_SANDBOX_OAUTH_SESSION`` off switch
    must not be denied, before any of its ``claude`` agent nodes receive
    the scoped session copy.

    ``GIT_SIGNING`` (REQ-SECURITY-011) gates the operator's signing agent for a
    pack's own ``script`` and ``agent`` nodes: a pack holding it receives the one
    agent socket selected by the repository's ``gpg.format`` plus only the public
    half of the signing key, so a commit can be signed; every other pack's nodes
    get a refusal shim in place of the signing program and no socket.

    ``GITHUB_SESSION`` (REQ-SECURITY-015) gates the owner's GitHub login for a pack's
    own ``script`` and ``agent`` nodes: a pack holding it receives the login as
    ``GH_TOKEN``, resolved on the host at step start, in only the steps that declare
    ``credentials: [GH_TOKEN]``; every other step of every pack receives no GitHub
    credential.

    ``GENERATED_EXECUTABLES`` (REQ-PLATFORM-077) conveys the executables a generating
    extension declares to the nodes of the one generated pack it is granted to. It is
    granted per generated pack and matched exactly: an unqualified grant is refused, so a
    grant never carries over to another pack, to the extension, or to a pack the extension
    generates under another name.

    ``REPOSITORIES`` (REQ-PIPELINE-153) lets a pack's ``script`` and ``agent`` nodes be granted
    a repository the project declared, when the node names it. It conveys filesystem reach
    only; a pack without it has a granted node's repository withheld and reported.
    """

    OAUTH_SESSION = "oauth_session"
    GIT_SIGNING = "git_signing"
    GITHUB_SESSION = "github_session"
    GENERATED_EXECUTABLES = "generated_executables"
    REPOSITORIES = "repositories"


class PackSandboxCapabilityValueError(ValueError):
    """Raised when a pack capability value is not a recognised pack capability."""


def parse_pack_sandbox_capability(value: str) -> PackSandboxCapability:
    """Parse a wire string into a ``PackSandboxCapability``, failing on any other value."""
    try:
        return PackSandboxCapability(value)
    except ValueError as exc:
        valid = ", ".join(capability.value for capability in PackSandboxCapability)
        raise PackSandboxCapabilityValueError(
            f"Invalid pack capability value {value!r}. Valid values: {valid}"
        ) from exc


# Verbs admitted for any authenticated principal. They carry no workspace state:
# `logout` ends the caller's own session and `server.info` reports the server's
# own advertised configuration, which an add-on must read to negotiate versions.
UNSCOPED_VERBS: frozenset[str] = frozenset(
    {
        "logout",
        "server.info",
    }
)


# Governance verbs that no grant can unlock. These administer the platform
# itself -- who may connect, what an add-on may do, how the server is
# configured -- so they remain owner-only regardless of any grant. Listing them
# explicitly (rather than leaving them merely ungranted) makes an accidental
# grant of platform administration impossible to express.
OWNER_ONLY_VERBS: frozenset[str] = frozenset(
    {
        "add_project",
        "rename_project",
        "remove_project",
        "install_packs",
        "install_third_party_pack",
        "register_pack",
        "deploy_pack",
        "pack_registration_status",
        "remove_pack",
        "accounts_list",
        "account_add",
        "account_remove",
        "account_sign_out",
        "account_request_ignore",
        "accounts.subscribe",
        "admin_restart",
        "server.upgrade",
        "allowlist_add",
        "allowlist_remove",
        "allowlist_set_access",
        "list_allowlist",
        "auth_mode.set",
        "audit_list",
        "audit_show",
        "config_show",
        "register_pipeline",
        "repair_project_config",
        "workspace_multi_user_write_set",
        "addon_register",
        "addon_unregister",
        "addon_release",
        "list_addons",
        "addon_grant_add",
        "addon_grant_revoke",
        "list_addon_grants",
        "list_addon_pack_dependencies",
        "addon_credential_revoke",
        "pack_grant_add",
        "pack_grant_revoke",
        "list_pack_grants",
    }
)


# The capability each grantable verb requires. Every verb in the dispatch table
# that is neither unscoped nor owner-only must appear here.
VERB_CAPABILITIES: dict[str, Capability] = {
    # Observing pipelines, runs, workspaces and threads.
    "branches.list": Capability.READ,
    "chat.get_thread": Capability.READ,
    "chat.list_threads": Capability.READ,
    # REQ-PIPELINE-073: read-only access to a paused node's captured
    # inputs/outputs/config/run-state -- a query, like `hitl.get`.
    "debug.inspect_paused_node": Capability.READ,
    "hitl.get": Capability.READ,
    "hitl.history": Capability.READ,
    "incidents.list": Capability.READ,
    "list_available_packs": Capability.READ,
    "list_contracts": Capability.READ,
    "list_installed_packs": Capability.READ,
    "packs.readiness": Capability.READ,
    "list_pipelines": Capability.READ,
    "list_projects": Capability.READ,
    "update.check": Capability.READ,
    "node_run.draft.get": Capability.READ,
    # The generic pack-capability verbs. They carry no capability class of their
    # own: a pack capability is served through the same grant model as every
    # other verb, classified by what the *verb* does rather than by which
    # capability a pack happens to have declared. Both kinds are reads -- a
    # `query` returns pack-computed state and a `subscribe` streams it -- so a
    # `read` grant on the target workspace is exactly what they require. Grant
    # granularity deliberately stops at the workspace: a per-capability-name
    # grant would be a different, finer grant model than the one the platform
    # has, and inventing one here would fork it.
    "pack.query": Capability.READ,
    "pack.subscribe": Capability.READ,
    "pack.unsubscribe": Capability.READ,
    "pipeline.bindings.list": Capability.READ,
    "pipeline.read": Capability.READ,
    "pipeline.scan_hitl": Capability.READ,
    "pipeline.scan_inputs": Capability.READ,
    "pipeline.test.list": Capability.READ,
    "script.read": Capability.READ,
    "skill.read": Capability.READ,
    "pipeline.test.read": Capability.READ,
    "review_pipeline": Capability.READ,
    "stub_run_pipeline": Capability.READ,
    "runs.dag": Capability.READ,
    "runs.get": Capability.READ,
    "runs.interactions": Capability.READ,
    "runs.list": Capability.READ,
    "runs.usage": Capability.READ,
    "node_history.list": Capability.READ,
    "node_history.get": Capability.READ,
    "node_history.storage": Capability.READ,
    "node_history.analytics": Capability.READ,
    "node_history.compare": Capability.READ,
    "node_history.replay": Capability.TRIGGER,
    "node_history.replay_comparison.get": Capability.READ,
    "node_history.replay_comparisons.list": Capability.READ,
    "pipeline_analytics.rollup": Capability.READ,
    "pipeline_audit.get": Capability.READ,
    # Every call stores a plan row, so a read-only add-on may not send it.
    "deep_audit.plan": Capability.TRIGGER,
    "deep_audit.get": Capability.READ,
    "deep_audit.list": Capability.READ,
    "deep_audit.approve": Capability.TRIGGER,
    # Every call stores a plan row, so a read-only add-on may not send it.
    "audit_patches.plan": Capability.TRIGGER,
    "audit_patches.get": Capability.READ,
    "audit_patches.list": Capability.READ,
    "audit_patches.approve": Capability.TRIGGER,
    "runs.subscribe": Capability.READ,
    "worktrees.list": Capability.READ,
    "lines.list": Capability.READ,
    "runs.unsubscribe": Capability.READ,
    "workspace.artalized_config": Capability.READ,
    "workspace.browse": Capability.READ,
    "workspace_multi_user_write_status": Capability.READ,
    # Starting and stopping work.
    "runs.cancel": Capability.TRIGGER,
    # REQ-SERVER-037: run-scoped pause/resume, addressed the same way as
    # `runs.cancel` (project_id + run_id). Its own entries, not an alias.
    "runs.pause": Capability.TRIGGER,
    "runs.resume": Capability.TRIGGER,
    # REQ-PIPELINE-134: starts a new run that continues a failed or cancelled one.
    "runs.continue": Capability.TRIGGER,
    "runs.fix": Capability.TRIGGER,
    "runs.enter": Capability.TRIGGER,
    "trigger_pipeline": Capability.TRIGGER,
    # REQ-PIPELINE-073: debug-mode suspension of an in-flight node's own
    # subprocess, distinct from the `interactive`/HITL pause. Mirrors
    # `runs.cancel`'s TRIGGER classification: both start/stop a node's OS
    # process.
    "debug.pause_node": Capability.TRIGGER,
    # Authoring content that the platform or an agent will act on.
    "chat.mark_read": Capability.WRITE,
    "chat.post_message": Capability.WRITE,
    "hitl.respond.accept": Capability.WRITE,
    "hitl.respond.message": Capability.WRITE,
    "hitl.review.decide": Capability.WRITE,
    "incidents.resolve": Capability.WRITE,
    "incidents.resolve_many": Capability.WRITE,
    "pipeline.write": Capability.WRITE,
    "skill.write": Capability.WRITE,
    "pipeline.bindings.copy_targets": Capability.READ,
    "pipeline.bindings.copy": Capability.WRITE,
    # Runs `pipeline.write`'s checks without writing: read-only.
    "pipeline.validate": Capability.READ,
    # REQ-PIPELINE-073: rewrites a paused node's stored config before
    # resuming it -- an authoring action like `pipeline.write`, even though
    # it also resumes execution.
    "debug.patch_and_resume": Capability.WRITE,
}


# Verbs that a signed-in person who is not the owner may use without naming a project. They
# list only what that person may see, or report on the server itself.
ACCOUNT_VERBS_WITHOUT_PROJECT: frozenset[str] = frozenset(
    {
        "list_available_packs",
        "list_pipelines",
        "list_projects",
        "pack.unsubscribe",
        "runs.unsubscribe",
        "update.check",
        "workspace_multi_user_write_status",
    }
)


# Verbs that change content which a step or the platform later runs as the operator. Only the
# owner may use them in person; an add-on needs a `write` grant.
OWNER_WRITE_VERBS: frozenset[str] = frozenset(
    {
        "debug.patch_and_resume",
        "incidents.resolve",
        "incidents.resolve_many",
        "pipeline.bindings.copy",
        "pipeline.write",
        "skill.write",
    }
)


class ScopeSource(str, Enum):
    """A message field that can carry the workspace a request targets.

    Each member names the handle a handler dereferences, not merely a field that
    may appear in the message. ``SUBSCRIPTION_SCOPE`` is the ``scope`` /
    ``scope_id`` pair used by ``runs.subscribe`` / ``runs.unsubscribe``, where
    the kind of handle in ``scope_id`` is named by ``scope``.
    """

    PROJECT_ID = "project_id"
    WORKSPACE_PATH = "workspace"
    PIPELINE_ID = "pipeline_id"
    RUN_ID = "run_id"
    NODE_RUN_ID = "node_run_id"
    SUBSCRIPTION_SCOPE = "subscription_scope"


# The handles each grantable verb actually acts on. Authorization resolves every
# declared source that the message carries and requires the grant to cover *all*
# of them; a source the verb does not declare is ignored no matter what the
# caller attaches, so a `project_id` a handler never reads can no longer stand in
# as the authorization scope for a pipeline in another workspace. A
# verb that declares no source, or whose declared sources are all absent,
# resolves to ``GLOBAL_SCOPE`` and so fails closed.
VERB_SCOPE_SOURCES: dict[str, tuple[ScopeSource, ...]] = {
    "branches.list": (ScopeSource.PIPELINE_ID,),
    "chat.get_thread": (ScopeSource.RUN_ID,),
    "chat.list_threads": (ScopeSource.RUN_ID,),
    "chat.mark_read": (ScopeSource.RUN_ID,),
    "chat.post_message": (ScopeSource.RUN_ID,),
    # REQ-PIPELINE-073: addressed by `node_run_id` alone, exactly like
    # `node_run.draft.get` below -- the target node run is the only handle
    # these three verbs' handlers dereference.
    "debug.pause_node": (ScopeSource.NODE_RUN_ID,),
    "debug.inspect_paused_node": (ScopeSource.NODE_RUN_ID,),
    "debug.patch_and_resume": (ScopeSource.NODE_RUN_ID,),
    "hitl.get": (ScopeSource.RUN_ID, ScopeSource.NODE_RUN_ID),
    "hitl.history": (ScopeSource.RUN_ID,),
    "hitl.respond.accept": (ScopeSource.RUN_ID, ScopeSource.NODE_RUN_ID),
    "hitl.respond.message": (ScopeSource.RUN_ID, ScopeSource.NODE_RUN_ID),
    "hitl.review.decide": (ScopeSource.RUN_ID, ScopeSource.NODE_RUN_ID),
    "incidents.list": (ScopeSource.PROJECT_ID, ScopeSource.PIPELINE_ID, ScopeSource.RUN_ID),
    # incidents.resolve acts on an `incident_id` that carries no workspace
    # handle, so an unscoped call fails closed to GLOBAL_SCOPE (global-only
    # grant). The optional `project_id` it also reads confines the resolve to
    # that project's incidents, so it is the one handle the resolver derives
    # the scope from when present.
    "incidents.resolve": (ScopeSource.PROJECT_ID,),
    "incidents.resolve_many": (ScopeSource.PROJECT_ID,),
    "list_available_packs": (),
    "list_contracts": (ScopeSource.WORKSPACE_PATH,),
    "list_installed_packs": (ScopeSource.WORKSPACE_PATH,),
    "packs.readiness": (ScopeSource.PROJECT_ID,),
    "list_pipelines": (ScopeSource.PROJECT_ID,),
    "list_projects": (),
    "update.check": (),
    "node_run.draft.get": (ScopeSource.NODE_RUN_ID,),
    # A pack capability is addressed by project, pack and capability name. Only
    # the project names a workspace, so it alone is the authorization scope: the
    # pack and capability names select *what* runs inside that workspace, never
    # *which* workspace is reached.
    "pack.query": (ScopeSource.PROJECT_ID,),
    "pack.subscribe": (ScopeSource.PROJECT_ID,),
    "pack.unsubscribe": (ScopeSource.PROJECT_ID,),
    "pipeline.bindings.list": (ScopeSource.PIPELINE_ID,),
    "pipeline.read": (ScopeSource.WORKSPACE_PATH,),
    "pipeline.scan_hitl": (ScopeSource.PIPELINE_ID,),
    "pipeline.scan_inputs": (ScopeSource.PIPELINE_ID,),
    "pipeline.test.list": (ScopeSource.PIPELINE_ID,),
    "pipeline.test.read": (ScopeSource.PIPELINE_ID,),
    "pipeline.write": (ScopeSource.WORKSPACE_PATH,),
    "script.read": (ScopeSource.WORKSPACE_PATH,),
    "skill.read": (ScopeSource.WORKSPACE_PATH,),
    "skill.write": (ScopeSource.WORKSPACE_PATH,),
    "pipeline.bindings.copy_targets": (ScopeSource.WORKSPACE_PATH,),
    "pipeline.bindings.copy": (ScopeSource.WORKSPACE_PATH,),
    "pipeline.validate": (ScopeSource.WORKSPACE_PATH,),
    "review_pipeline": (ScopeSource.WORKSPACE_PATH,),
    "stub_run_pipeline": (ScopeSource.WORKSPACE_PATH,),
    "runs.cancel": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.pause": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.resume": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.continue": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.fix": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.enter": (ScopeSource.PROJECT_ID, ScopeSource.PIPELINE_ID),
    "runs.dag": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.get": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.interactions": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "runs.usage": (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID),
    "node_history.list": (ScopeSource.PROJECT_ID,),
    "node_history.get": (ScopeSource.PROJECT_ID,),
    "node_history.storage": (ScopeSource.PROJECT_ID,),
    "node_history.analytics": (ScopeSource.PROJECT_ID,),
    "node_history.compare": (ScopeSource.PROJECT_ID,),
    "node_history.replay": (ScopeSource.PROJECT_ID,),
    "node_history.replay_comparison.get": (ScopeSource.PROJECT_ID,),
    "node_history.replay_comparisons.list": (ScopeSource.PROJECT_ID,),
    "pipeline_analytics.rollup": (ScopeSource.PROJECT_ID,),
    "pipeline_audit.get": (ScopeSource.PROJECT_ID,),
    "deep_audit.plan": (ScopeSource.PROJECT_ID,),
    "deep_audit.get": (ScopeSource.PROJECT_ID,),
    "deep_audit.list": (ScopeSource.PROJECT_ID,),
    "deep_audit.approve": (ScopeSource.PROJECT_ID,),
    "audit_patches.plan": (ScopeSource.PROJECT_ID,),
    "audit_patches.get": (ScopeSource.PROJECT_ID,),
    "audit_patches.list": (ScopeSource.PROJECT_ID,),
    "audit_patches.approve": (ScopeSource.PROJECT_ID,),
    # `runs.list` names a project and, optionally, one of its pipelines. Both
    # handles are covered when both are present; the project-wide form (no
    # `pipeline_id`) is authorized on the project alone.
    "runs.list": (ScopeSource.PROJECT_ID, ScopeSource.PIPELINE_ID),
    "runs.subscribe": (ScopeSource.SUBSCRIPTION_SCOPE,),
    "worktrees.list": (ScopeSource.PROJECT_ID,),
    "lines.list": (ScopeSource.PROJECT_ID,),
    "runs.unsubscribe": (ScopeSource.SUBSCRIPTION_SCOPE,),
    "trigger_pipeline": (ScopeSource.PIPELINE_ID,),
    "workspace.artalized_config": (ScopeSource.WORKSPACE_PATH,),
    "workspace.browse": (ScopeSource.PROJECT_ID,),
    "workspace_multi_user_write_status": (),
}


def scope_sources(verb: str) -> tuple[ScopeSource, ...]:
    """Return the handles *verb* targets, empty when it names no workspace.

    An unknown verb yields no sources, which resolves to the global scope and
    therefore denies every workspace-scoped grant -- the fail-closed direction.
    """
    return VERB_SCOPE_SOURCES.get(verb, ())


class PackSource(str, Enum):
    """How a verb's *target pack* -- the pack a pack-qualified grant checks against
    -- is resolved.

    Most verbs have no pack dimension at all: they act on state (a workspace, a
    run, a chat thread) that carries no pack provenance, so a pack-qualified
    grant can never cover them (they resolve to ``NO_PACK`` and only an
    unqualified grant admits them). Only two shapes exist for a verb that does
    have one:

    - ``PIPELINE_PROVENANCE`` -- the target is the pipeline the request names,
      and the pack checked is the one that pipeline was *installed from*
      (server-side provenance), never a pack the caller names on the request
      (REQ-SERVER-033 AC-003). ``trigger_pipeline`` is the motivating case: an
      add-on granted `trigger` qualified to its own pack must not be able to
      start a pipeline belonging to a different pack, or one registered
      outside any pack, by naming a `pipeline_id` that happens to resolve
      there -- there is no caller-supplied pack field to begin with.
    - ``MESSAGE_PACK`` -- the target *is* the pack the request addresses
      directly (`pack.query` / `pack.subscribe` / `pack.unsubscribe` already
      carry a `pack` field that selects which pack's capability code runs), so
      the message's own ``pack`` field is exactly the target.
    """

    PIPELINE_PROVENANCE = "pipeline_provenance"
    MESSAGE_PACK = "message_pack"


# The pack dimension each verb carries, explicit rather than derived from
# `VERB_SCOPE_SOURCES`. Most verbs that resolve a `pipeline_id` scope (e.g.
# `branches.list`, `runs.list`) are deliberately absent here: composing a wide
# `read` grant for those with a narrow, pack-qualified `trigger` grant is the
# documented shape (see the requirement's Notes), so giving every
# pipeline-scoped verb a pack dimension by default would force an operator to
# pack-qualify reads they never asked to narrow.
VERB_PACK_SOURCES: dict[str, PackSource] = {
    "trigger_pipeline": PackSource.PIPELINE_PROVENANCE,
    # REQ-PIPELINE-134: the request names a run and no pipeline, so the pipeline
    # whose provenance is checked is the source run's.
    "runs.continue": PackSource.PIPELINE_PROVENANCE,
    "runs.enter": PackSource.PIPELINE_PROVENANCE,
    "pack.query": PackSource.MESSAGE_PACK,
    "pack.subscribe": PackSource.MESSAGE_PACK,
    "pack.unsubscribe": PackSource.MESSAGE_PACK,
}


def pack_source(verb: str) -> PackSource | None:
    """Return how *verb*'s target pack is resolved, or ``None`` with no dimension."""
    return VERB_PACK_SOURCES.get(verb)


def required_capability(verb: str) -> Capability | None:
    """Return the capability *verb* requires, or ``None`` when it needs no grant.

    ``None`` means "no capability check applies" and is returned only for the
    unscoped connection-lifecycle verbs. Owner-only and unknown verbs raise, so a
    caller can never mistake an unclassified verb for a grantable one.
    """
    if verb in UNSCOPED_VERBS:
        return None
    if verb in OWNER_ONLY_VERBS:
        raise CapabilityValueError(f"Verb {verb!r} is owner-only and cannot be granted")
    capability = VERB_CAPABILITIES.get(verb)
    if capability is None:
        raise CapabilityValueError(f"Verb {verb!r} has no capability classification")
    return capability


def classified_verbs() -> frozenset[str]:
    """Return every verb this module classifies, in any of the three categories."""
    return frozenset(VERB_CAPABILITIES) | UNSCOPED_VERBS | OWNER_ONLY_VERBS


class Stability(str, Enum):
    """The stability classification of a dispatchable verb.

    ``PUBLIC`` verbs form the published add-on contract: they are covered by the
    public API compatibility policy, so within one major they change only
    additively. ``INTERNAL`` verbs sit outside that promise -- the platform's
    own clients use them, but they may change or disappear in any release.
    """

    PUBLIC = "public"
    INTERNAL = "internal"


# The stability of every dispatchable verb, held here alongside the capability
# classification so verb classification stays in one pure module. The published
# API reference derives its verb table from this map; it is never maintained by
# hand there. The rule applied:
#
# - The grantable verbs and the unscoped connection-lifecycle verbs -- the
#   parity subset an add-on can actually reach -- are public, EXCEPT verbs the
#   platform has deprecated, which the compatibility policy cannot promise to
#   keep and are therefore internal.
# - The owner-only governance verbs are internal: no grant can unlock them, so
#   they evolve with the operator surface rather than the add-on contract.
VERB_STABILITY: dict[str, Stability] = {
    # Connection lifecycle.
    "logout": Stability.PUBLIC,
    "server.info": Stability.PUBLIC,
    # Observing pipelines, runs, workspaces and threads.
    "branches.list": Stability.PUBLIC,
    "chat.get_thread": Stability.PUBLIC,
    "chat.list_threads": Stability.PUBLIC,
    # REQ-PIPELINE-073: the documented external contract for the Autonomous
    # Pipeline Monitor (REQ-PLATFORM-030) and any other debug tooling.
    "debug.pause_node": Stability.PUBLIC,
    "debug.inspect_paused_node": Stability.PUBLIC,
    "debug.patch_and_resume": Stability.PUBLIC,
    "hitl.get": Stability.PUBLIC,
    "hitl.history": Stability.PUBLIC,
    "incidents.list": Stability.PUBLIC,
    "list_available_packs": Stability.PUBLIC,
    "list_contracts": Stability.PUBLIC,
    "list_installed_packs": Stability.PUBLIC,
    "packs.readiness": Stability.PUBLIC,
    "list_pipelines": Stability.PUBLIC,
    "list_projects": Stability.PUBLIC,
    "update.check": Stability.PUBLIC,
    "node_run.draft.get": Stability.PUBLIC,
    "pack.query": Stability.PUBLIC,
    "pack.subscribe": Stability.PUBLIC,
    "pack.unsubscribe": Stability.PUBLIC,
    "pipeline.bindings.list": Stability.PUBLIC,
    "pipeline.read": Stability.PUBLIC,
    "script.read": Stability.PUBLIC,
    "skill.read": Stability.PUBLIC,
    "pipeline.test.list": Stability.PUBLIC,
    "pipeline.test.read": Stability.PUBLIC,
    "review_pipeline": Stability.PUBLIC,
    "stub_run_pipeline": Stability.PUBLIC,
    "runs.dag": Stability.PUBLIC,
    "runs.get": Stability.PUBLIC,
    "runs.interactions": Stability.PUBLIC,
    "runs.usage": Stability.PUBLIC,
    "node_history.list": Stability.PUBLIC,
    "node_history.get": Stability.PUBLIC,
    "node_history.storage": Stability.PUBLIC,
    "node_history.analytics": Stability.PUBLIC,
    "node_history.compare": Stability.PUBLIC,
    "node_history.replay": Stability.PUBLIC,
    "node_history.replay_comparison.get": Stability.PUBLIC,
    "node_history.replay_comparisons.list": Stability.PUBLIC,
    # Deprecated: superseded by `pipeline_audit.get` and removed by the client requirement.
    # It stays PUBLIC until then: a public -> internal reclassification is breaking.
    "pipeline_analytics.rollup": Stability.PUBLIC,
    "pipeline_audit.get": Stability.PUBLIC,
    "deep_audit.plan": Stability.PUBLIC,
    "deep_audit.get": Stability.PUBLIC,
    "deep_audit.list": Stability.PUBLIC,
    "deep_audit.approve": Stability.PUBLIC,
    "audit_patches.plan": Stability.PUBLIC,
    "audit_patches.get": Stability.PUBLIC,
    "audit_patches.list": Stability.PUBLIC,
    "audit_patches.approve": Stability.PUBLIC,
    "runs.list": Stability.PUBLIC,
    "runs.subscribe": Stability.PUBLIC,
    "worktrees.list": Stability.PUBLIC,
    "lines.list": Stability.PUBLIC,
    "runs.unsubscribe": Stability.PUBLIC,
    "workspace.artalized_config": Stability.PUBLIC,
    "workspace.browse": Stability.PUBLIC,
    "workspace_multi_user_write_status": Stability.PUBLIC,
    # Deprecated read verbs: grantable, but the compatibility policy cannot
    # promise a surface the platform is already steering clients away from.
    "pipeline.scan_hitl": Stability.INTERNAL,
    "pipeline.scan_inputs": Stability.INTERNAL,
    # Starting and stopping work.
    "runs.cancel": Stability.PUBLIC,
    "runs.pause": Stability.PUBLIC,
    "runs.resume": Stability.PUBLIC,
    "runs.continue": Stability.PUBLIC,
    "runs.fix": Stability.PUBLIC,
    "runs.enter": Stability.PUBLIC,
    "trigger_pipeline": Stability.PUBLIC,
    # Authoring content that the platform or an agent will act on.
    "chat.mark_read": Stability.PUBLIC,
    "chat.post_message": Stability.PUBLIC,
    "hitl.respond.accept": Stability.PUBLIC,
    "hitl.respond.message": Stability.PUBLIC,
    "hitl.review.decide": Stability.PUBLIC,
    "incidents.resolve": Stability.PUBLIC,
    "incidents.resolve_many": Stability.PUBLIC,
    "pipeline.write": Stability.PUBLIC,
    "skill.write": Stability.PUBLIC,
    "pipeline.bindings.copy_targets": Stability.PUBLIC,
    "pipeline.bindings.copy": Stability.PUBLIC,
    "pipeline.validate": Stability.PUBLIC,
    # Owner-only platform governance.
    "add_project": Stability.INTERNAL,
    "rename_project": Stability.INTERNAL,
    "remove_project": Stability.INTERNAL,
    "install_packs": Stability.INTERNAL,
    "install_third_party_pack": Stability.INTERNAL,
    "register_pack": Stability.INTERNAL,
    "deploy_pack": Stability.INTERNAL,
    "pack_registration_status": Stability.INTERNAL,
    "remove_pack": Stability.INTERNAL,
    "accounts_list": Stability.INTERNAL,
    "account_add": Stability.INTERNAL,
    "account_remove": Stability.INTERNAL,
    "account_sign_out": Stability.INTERNAL,
    "account_request_ignore": Stability.INTERNAL,
    "accounts.subscribe": Stability.INTERNAL,
    "admin_restart": Stability.INTERNAL,
    "server.upgrade": Stability.INTERNAL,
    "allowlist_add": Stability.INTERNAL,
    "allowlist_remove": Stability.INTERNAL,
    "allowlist_set_access": Stability.INTERNAL,
    "list_allowlist": Stability.INTERNAL,
    "auth_mode.set": Stability.INTERNAL,
    "audit_list": Stability.INTERNAL,
    "audit_show": Stability.INTERNAL,
    "config_show": Stability.INTERNAL,
    "register_pipeline": Stability.INTERNAL,
    "repair_project_config": Stability.INTERNAL,
    "workspace_multi_user_write_set": Stability.INTERNAL,
    "addon_register": Stability.INTERNAL,
    "addon_unregister": Stability.INTERNAL,
    "addon_release": Stability.INTERNAL,
    "list_addons": Stability.INTERNAL,
    "addon_grant_add": Stability.INTERNAL,
    "addon_grant_revoke": Stability.INTERNAL,
    "list_addon_grants": Stability.INTERNAL,
    "list_addon_pack_dependencies": Stability.INTERNAL,
    "addon_credential_revoke": Stability.INTERNAL,
    "pack_grant_add": Stability.INTERNAL,
    "pack_grant_revoke": Stability.INTERNAL,
    "list_pack_grants": Stability.INTERNAL,
}


def render_verb_classification() -> str:
    """Render the verb classification as the published reference's table.

    The published API reference embeds exactly this output between generator
    markers, and a test regenerates and compares it, so the published table can
    never drift from the classification held here: it is derived, not
    maintained by hand.
    """
    lines = [
        "| Verb | Stability | Capability |",
        "| --- | --- | --- |",
    ]
    for verb in sorted(VERB_STABILITY):
        stability = VERB_STABILITY[verb].value
        if verb in UNSCOPED_VERBS:
            capability = "none (unscoped)"
        elif verb in OWNER_ONLY_VERBS:
            capability = "owner-only"
        else:
            capability = VERB_CAPABILITIES[verb].value
        lines.append(f"| `{verb}` | {stability} | {capability} |")
    return "\n".join(lines)


def verb_stability(verb: str) -> Stability:
    """Return the stability of *verb*, raising on an unclassified one.

    Raising (rather than defaulting) keeps an unclassified dispatchable verb a
    hard failure: the exhaustiveness test turns it into a build break instead
    of a silently unpublished surface.
    """
    stability = VERB_STABILITY.get(verb)
    if stability is None:
        raise CapabilityValueError(f"Verb {verb!r} has no stability classification")
    return stability

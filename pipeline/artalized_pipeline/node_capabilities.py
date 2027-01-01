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

"""Declarative per-node capability requests and the policy that answers them.

A node states what its execution needs -- egress, a named credential -- and the
platform decides whether it gets it. The two halves are deliberately separate
types:

* :class:`NodeCapabilities` is the *request*, parsed from the node's YAML. It
  is inert: holding one grants nothing.
* :class:`CapabilityPolicy` is the *answer*, resolved from operator environment
  alongside the other sandbox settings. It can only ever narrow a request.

:func:`convey` is the single place the two meet, and it is a set intersection
in one direction: a capability absent from the request is never conveyed no
matter what policy permits, and a capability policy withholds is dropped no
matter what the node asked for. A node that declares nothing therefore keeps
exactly the deny-by-default posture it has today -- no network, no host
environment, no filesystem reach beyond its workspace.

A request is declarable on ``script`` nodes (every kind) and on ``agent`` nodes
(``credentials`` only: an agent execution already holds network egress, and
``executables`` is script-only). ``publish_branch`` and ``fetch_origin``
(REQ-SECURITY-012) are script-only: they ask the engine, running outside the
sandbox, to publish one declared branch to -- or read from -- the workspace
origin through the git publish broker. The engine validator enforces the split.

Credential names resolve only from :data:`NODE_CREDENTIAL_ALLOWLIST`, a
platform-maintained enumeration mirroring the agent-credential grant in
``runner``. A declaration naming anything outside it is rejected when the
pipeline is validated, before any run starts, so a pack cannot widen its own
confinement by naming an arbitrary host variable.
"""

import os
import re
import shutil
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from .repository_types import OwnerLink, RepositoryAccess, RepositoryGrant

# Host environment variables a node's execution may name. Enumerated rather
# than pattern-matched for the same reason the agent grant is: a node states a
# name and the platform decides, so the set of nameable secrets is a platform
# decision that no pack participates in. Adding an entry here is a deliberate
# platform change, reviewed as one.
NODE_CREDENTIAL_ALLOWLIST: tuple[str, ...] = (
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GIT_ASKPASS",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "SSH_AUTH_SOCK",
    # A node that drives another real-agent run (the pipeline improver measuring a
    # target on the real binding) must hand that run the operator's sandbox opt-ins
    # and the directory holding the logged-in `claude` configuration. All three
    # still reach a node only when it declares them *and* they are set in the
    # engine's own environment.
    "ARTALIZED_SANDBOX",
    "ARTALIZED_SANDBOX_OAUTH_SESSION",
    "CLAUDE_CONFIG_DIR",
    # The address of the server a node's `artalized` CLI calls speak to. The supervision
    # pipeline (REQ-CLI-035) drives the public CLI from script nodes; the address is not a
    # secret, and the CLI accepts only a localhost URL. Conveyed only when the node declares it
    # and the engine's own environment sets it.
    "ARTALIZED_SERVER_URL",
)

CAPABILITY_NETWORK = "network"
CAPABILITY_CREDENTIALS = "credentials"
CAPABILITY_EXECUTABLES = "executables"
CAPABILITY_PUBLISH_BRANCH = "publish_branch"
CAPABILITY_FETCH_ORIGIN = "fetch_origin"
CAPABILITY_REPOSITORIES = "repositories"
CAPABILITY_RUN_EXERCISES = "run_exercises"
_DECLARABLE_CAPABILITIES = (
    CAPABILITY_NETWORK,
    CAPABILITY_CREDENTIALS,
    CAPABILITY_EXECUTABLES,
    CAPABILITY_PUBLISH_BRANCH,
    CAPABILITY_FETCH_ORIGIN,
    CAPABILITY_REPOSITORIES,
    CAPABILITY_RUN_EXERCISES,
)
_PUBLISH_BRANCH_KEYS = ("branch", "force")

# Host commands a node may ask the engine to resolve on its behalf. Enumerated
# for the same reason the credentials are: the node states a name and the
# platform decides which binary that name resolves to. Granting one binds the
# engine's chosen binary ahead of anything else the sandbox's baseline PATH
# offers, so the grant settles *which* `git` or `gh` runs -- it does not, by
# itself, make an otherwise-absent command available.
#: ``artalized-engine`` is here for the same reason: REQ-PLATFORM-052's
#: pipeline-improver measures and validates its *target* pipeline by
#: running the engine's own CLI (``artalized-engine run``/``review``) as a
#: subprocess from inside its own ``script`` nodes. A script node's baseline
#: posture is "no host environment" (see ``runner.py::execute_script_node``),
#: so without this grant the engine binary it needs is simply absent from
#: its sandboxed PATH -- there is no lesser-privileged way to drive another
#: pipeline run headlessly than to invoke the same CLI a human operator
#: would.
#:
#: ``artalized`` (the public CLI) is here because the supervision pipeline (REQ-CLI-035) reads
#: and steers runs only through the CLI's JSON verbs, the same public surface an add-on has,
#: and never through a state database. The CLI reaches only a localhost server.
NODE_EXECUTABLE_ALLOWLIST: tuple[str, ...] = (
    "gh",
    "git",
    "artalized-engine",
    "artalized",
)

NODE_CAPABILITY_NETWORK_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_NETWORK"
NODE_CAPABILITY_CREDENTIALS_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_CREDENTIALS"
NODE_CAPABILITY_EXECUTABLES_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_EXECUTABLES"
# One variable narrows both ``publish_branch`` and ``fetch_origin``; the second
# narrows only the force form of ``publish_branch``.
NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH"
NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE"
NODE_CAPABILITY_RUN_EXERCISES_ENV_VAR = "ARTALIZED_NODE_CAPABILITY_RUN_EXERCISES"

# A branch declaration is either a literal branch name or exactly one
# ``${...}`` reference the engine resolves at dispatch.
_REFERENCE_PATTERN = re.compile(r"^\$\{[^${}\s]+\}$")
_BRANCH_WILDCARD_CHARACTERS = "*?["
_BRANCH_FORBIDDEN_PATTERN = re.compile(r"[\x00-\x20\x7f~^:\\]")

_POLICY_ALLOW = "allow"
_POLICY_DENY = "deny"
_POLICY_MODES = (_POLICY_ALLOW, _POLICY_DENY)


class CapabilityDeclarationError(ValueError):
    """Raised when a node's ``capabilities:`` block is malformed or disallowed.

    Carries the node id so the fail-fast report names the offending node rather
    than only the offending value.
    """


@dataclass(frozen=True)
class PublishBranchRequest:
    """One branch a node asks the engine to publish, and whether it may force.

    Attributes:
        branch: A literal branch name or one ``${...}`` reference the engine
            resolves at dispatch. Never a ref path, a pattern or a refspec.
        force: Whether a non-fast-forward update of that branch is requested
            (a force-with-lease after a history rewrite).
        fallbacks: Further ``${...}`` references, in precedence order after
            ``branch``, for a node that receives the branch from alternative
            producers (a re-chosen tag after a collision). The engine resolves
            them in order and keeps the first non-empty value; the node still
            publishes exactly one branch. Empty once resolved.
    """

    branch: str
    force: bool = False
    fallbacks: tuple[str, ...] = ()


@dataclass(frozen=True)
class NodeCapabilities:
    """What one node's execution asks the platform for.

    Declarable on ``script`` nodes (all kinds) and on ``agent`` nodes
    (``credentials`` only). A request, never a grant. The fields mirror the two capability kinds the
    sandbox can convey today; a kind absent from this type cannot be requested
    at all, which is why the parser rejects unknown keys rather than ignoring
    them.

    Attributes:
        network: Whether the execution asks for network egress. Conveying it
            joins the host network namespace, so it reaches loopback-bound
            services as well as external ones.
        credentials: Host environment variable names the execution asks to have
            injected, each drawn from :data:`NODE_CREDENTIAL_ALLOWLIST`. Order
            is the declared order with duplicates removed, so the rendered
            declaration round-trips.
        executables: Command names the execution asks the engine to resolve,
            each drawn from :data:`NODE_EXECUTABLE_ALLOWLIST`.
        publish_branch: The one branch the execution asks the engine to publish
            to the workspace origin (REQ-SECURITY-012), script nodes only.
        fetch_origin: Whether the execution asks to run ``git ls-remote`` and
            ``git fetch`` against the workspace origin through the engine
            (REQ-SECURITY-012), script nodes only.
        repositories: Names of other repositories of the project the execution
            asks to reach, each declared in the project's ``repositories.json``
            (REQ-PIPELINE-153). Filesystem reach only: no credential, network
            access or executable is conveyed with it.
        run_exercises: Whether the execution asks the engine, outside the sandbox, to run
            exercises of the project's pipelines, script nodes of the included packs only.
    """

    network: bool = False
    credentials: tuple[str, ...] = ()
    executables: tuple[str, ...] = ()
    publish_branch: "PublishBranchRequest | None" = None
    fetch_origin: bool = False
    repositories: tuple[str, ...] = ()
    run_exercises: bool = False

    def __bool__(self) -> bool:
        """Whether this request asks for anything at all."""
        return bool(
            self.network
            or self.credentials
            or self.executables
            or self.publish_branch is not None
            or self.fetch_origin
            or self.repositories
            or self.run_exercises
        )


@dataclass(frozen=True)
class CapabilityPolicy:
    """The operator's answer to what nodes may request.

    Narrowing only. The default permits every validly-declared capability --
    a declaration has already passed allowlist validation by the time policy
    sees it, so the default posture is "the platform stands behind its own
    allowlist". An operator tightens from there; nothing here can widen a
    request the node did not make.

    Attributes:
        allow_network: Whether a declared network grant is conveyed.
        allowed_credentials: The credential names this deployment will convey.
            Always a subset of :data:`NODE_CREDENTIAL_ALLOWLIST`.
        allowed_executables: The command names this deployment will resolve.
            Always a subset of :data:`NODE_EXECUTABLE_ALLOWLIST`.
        allow_publish: Whether declared ``publish_branch`` and ``fetch_origin``
            grants are conveyed.
        allow_publish_force: Whether the force form of a conveyed
            ``publish_branch`` is kept.
        allow_run_exercises: Whether a declared ``run_exercises`` is conveyed.
    """

    allow_network: bool = True
    allowed_credentials: frozenset[str] = field(
        default_factory=lambda: frozenset(NODE_CREDENTIAL_ALLOWLIST)
    )
    allowed_executables: frozenset[str] = field(
        default_factory=lambda: frozenset(NODE_EXECUTABLE_ALLOWLIST)
    )
    allow_publish: bool = True
    allow_publish_force: bool = True
    allow_run_exercises: bool = True


@dataclass(frozen=True)
class ConveyedCapabilities:
    """What the platform actually hands one execution.

    The output of :func:`convey`, and the only thing the runner reads when it
    builds a sandbox policy. ``withheld`` records what the node asked for and
    did not receive so the run log can say so; it is reporting, not state the
    execution can act on.

    Attributes:
        network: Whether egress is conveyed.
        credentials: Resolved ``name -> value`` pairs to inject. A declared
            name absent from the engine's own environment is simply absent
            here -- an unset credential is not an error, matching how the agent
            grant treats one.
        executables: Resolved ``name -> path`` pairs to bind. A declared name
            the host does not provide is absent here rather than an error, for
            the same reason.
        publish_branch: The branch publication conveyed, with ``force`` already
            narrowed by operator policy; ``None`` when none is conveyed.
        fetch_origin: Whether the read-only origin access was declared and
            conveyed.
        repositories: The declared repositories granted to the execution
            (REQ-PIPELINE-153); filesystem reach only.
        owner_links: The links the owner made into the project (REQ-PIPELINE-154); filesystem reach only.
        run_exercises: Whether the engine runs exercises on the execution's behalf.
        publish_force_withheld: Whether a declared force was dropped by policy.
        withheld: Declared capability descriptions policy or the environment
            did not satisfy, for logging.
    """

    network: bool = False
    credentials: Mapping[str, str] = field(default_factory=dict)
    executables: Mapping[str, Path] = field(default_factory=dict)
    publish_branch: PublishBranchRequest | None = None
    fetch_origin: bool = False
    repositories: tuple[RepositoryGrant, ...] = ()
    owner_links: tuple[OwnerLink, ...] = ()
    run_exercises: bool = False
    publish_force_withheld: bool = False
    withheld: tuple[str, ...] = ()

    @property
    def reads_origin(self) -> bool:
        """Whether this execution may list and fetch the workspace origin."""
        return self.publish_branch is not None or self.fetch_origin


def parse_node_capabilities(
    node_id: str, raw: Any, extra_executables: frozenset[str] = frozenset()
) -> NodeCapabilities | None:
    """Parse a node's ``capabilities:`` YAML block into a request.

    Returns ``None`` when the node declares nothing, which is the common case
    and the one that must keep today's confinement exactly.

    Validation is fail-fast and total: an unknown capability key, a wrongly
    typed value, or a credential name outside
    :data:`NODE_CREDENTIAL_ALLOWLIST` raises rather than being dropped. A
    silently ignored declaration is the worst outcome available here -- the
    author believes the node is granted something it is not, and discovers
    otherwise at runtime.

    Args:
        node_id: Short id of the declaring node, for the error message.
        raw: The raw value of the node's ``capabilities`` key.
        extra_executables: Executable names, beyond the platform allowlist, the
            node may declare: those the generating extension declares when the
            node belongs to a generated pack, empty for every other pipeline.

    Returns:
        The parsed request, or ``None`` when nothing was declared.

    Raises:
        CapabilityDeclarationError: If the block is malformed or names a
            credential outside the platform allowlist.
    """
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise CapabilityDeclarationError(
            f"Node '{node_id}': capabilities must be a mapping with keys "
            f"{', '.join(_DECLARABLE_CAPABILITIES)}; got {type(raw).__name__}"
        )

    unknown = sorted(set(raw) - set(_DECLARABLE_CAPABILITIES))
    if unknown:
        raise CapabilityDeclarationError(
            f"Node '{node_id}': unknown capability {', '.join(repr(k) for k in unknown)}; "
            f"declarable capabilities are {', '.join(_DECLARABLE_CAPABILITIES)}"
        )

    network = _parse_network(node_id, raw.get(CAPABILITY_NETWORK, False))
    credentials = _parse_names(
        node_id,
        raw.get(CAPABILITY_CREDENTIALS, ()),
        CAPABILITY_CREDENTIALS,
        "credential",
        NODE_CREDENTIAL_ALLOWLIST,
    )
    executables = _parse_names(
        node_id,
        raw.get(CAPABILITY_EXECUTABLES, ()),
        CAPABILITY_EXECUTABLES,
        "executable",
        (*NODE_EXECUTABLE_ALLOWLIST, *sorted(extra_executables - set(NODE_EXECUTABLE_ALLOWLIST))),
    )

    publish_branch = _parse_publish_branch(node_id, raw.get(CAPABILITY_PUBLISH_BRANCH))
    fetch_origin = _parse_flag(
        node_id, raw.get(CAPABILITY_FETCH_ORIGIN, False), CAPABILITY_FETCH_ORIGIN
    )
    repositories = _parse_names(
        node_id, raw.get(CAPABILITY_REPOSITORIES, ()), CAPABILITY_REPOSITORIES, "repository"
    )

    capabilities = NodeCapabilities(
        network=network,
        credentials=credentials,
        executables=executables,
        publish_branch=publish_branch,
        fetch_origin=fetch_origin,
        repositories=repositories,
        run_exercises=_parse_flag(
            node_id, raw.get(CAPABILITY_RUN_EXERCISES, False), CAPABILITY_RUN_EXERCISES
        ),
    )
    if not capabilities:
        raise CapabilityDeclarationError(
            f"Node '{node_id}': capabilities block declares nothing; omit it "
            f"rather than declaring an empty request"
        )
    return capabilities


def _parse_network(node_id: str, raw: Any) -> bool:
    """Validate the ``network`` entry as a strict boolean."""
    return _parse_flag(node_id, raw, CAPABILITY_NETWORK)


def _parse_flag(node_id: str, raw: Any, key: str) -> bool:
    """Validate a boolean capability entry strictly."""
    if not isinstance(raw, bool):
        raise CapabilityDeclarationError(
            f"Node '{node_id}': capabilities.{key} must be a boolean; got {raw!r}"
        )
    return raw


_BRANCH_REFERENCE_MARKER = "${"


def is_branch_reference(branch: str) -> bool:
    """Return whether a declared ``publish_branch`` branch is a ``${...}`` reference, not a literal.

    The one place that knows the reference syntax: the engine resolves a reference at
    dispatch and the origin-access assembly refuses one that is still unresolved.
    """
    return _BRANCH_REFERENCE_MARKER in branch


def resolved_branch_problem(branch: str) -> str | None:
    """Return why ``branch``, after dispatch, cannot be the one published branch, or ``None``."""
    if is_branch_reference(branch):
        return "the branch reference did not resolve to a value"
    return branch_name_problem(branch)


def branch_name_problem(name: str) -> str | None:
    """Return why ``name`` cannot be a single declared branch, or ``None`` when it can.

    A syntactic screen for the cases that matter to the publish grant (a ref
    path, a wildcard, an option-looking value) plus the common
    ``git check-ref-format`` rules. The runner re-checks the resolved value with
    host ``git check-ref-format --branch``, which stays authoritative.
    """
    problem: str | None = None
    if not name:
        problem = "the branch name is empty"
    elif name.startswith("refs/"):
        problem = "a 'refs/' prefix names a ref path, not a branch"
    elif any(character in name for character in _BRANCH_WILDCARD_CHARACTERS):
        problem = "a wildcard cannot name a single branch"
    elif name.startswith("-"):
        problem = "a branch name cannot start with '-'"
    elif (
        _BRANCH_FORBIDDEN_PATTERN.search(name)
        or ".." in name
        or "@{" in name
        or "//" in name
        or name in ("@", ".")
        or name.startswith(("/", "."))
        or name.endswith(("/", ".", ".lock"))
        or "/." in name
        or ".lock/" in name
    ):
        problem = f"{name!r} is not a valid branch name"
    return problem


def _parse_publish_branch(node_id: str, raw: Any) -> PublishBranchRequest | None:
    """Validate the ``publish_branch`` mapping.

    The branch is either a literal that passes :func:`branch_name_problem` or a
    single ``${...}`` reference; anything mixing the two is refused so the
    engine never has to guess which part of a value is the branch.
    """
    if raw is None:
        return None
    prefix = f"Node '{node_id}': capabilities.publish_branch"
    if not isinstance(raw, dict):
        raise CapabilityDeclarationError(
            f"{prefix} must be a mapping with keys {', '.join(_PUBLISH_BRANCH_KEYS)}; "
            f"got {type(raw).__name__}"
        )
    unknown = sorted(set(raw) - set(_PUBLISH_BRANCH_KEYS))
    if unknown:
        raise CapabilityDeclarationError(
            f"{prefix} has unknown key {', '.join(repr(key) for key in unknown)}; "
            f"allowed keys are {', '.join(_PUBLISH_BRANCH_KEYS)}"
        )
    if "branch" not in raw:
        raise CapabilityDeclarationError(f"{prefix} requires a 'branch'")
    declared = raw["branch"]
    if isinstance(declared, list):
        entries = [_parse_branch_entry(prefix, entry) for entry in declared]
        if not entries or any(not entry.startswith("${") for entry in entries):
            raise CapabilityDeclarationError(
                f"{prefix}.branch as a list must hold one or more single references "
                f"such as ${{nodes.<id>.<OUTPUT>}}; got {declared!r}"
            )
        branch, fallbacks = entries[0], tuple(entries[1:])
    else:
        branch, fallbacks = _parse_branch_entry(prefix, declared), ()
    force = _parse_flag(node_id, raw.get("force", False), "publish_branch.force")
    return PublishBranchRequest(branch=branch, force=force, fallbacks=fallbacks)


def _parse_branch_entry(prefix: str, entry: Any) -> str:
    """Validate one declared branch: a literal branch name or a single ``${...}`` reference."""
    if not isinstance(entry, str) or not entry.strip():
        raise CapabilityDeclarationError(
            f"{prefix}.branch must be a non-empty string; got {entry!r}"
        )
    branch = entry.strip()
    if is_branch_reference(branch):
        if not _REFERENCE_PATTERN.match(branch):
            raise CapabilityDeclarationError(
                f"{prefix}.branch must be a literal branch name or a single reference "
                f"such as ${{nodes.<id>.<OUTPUT>}}; got {branch!r}"
            )
    else:
        problem = branch_name_problem(branch)
        if problem is not None:
            raise CapabilityDeclarationError(f"{prefix}.branch {branch!r}: {problem}")
    return branch


def _parse_names(
    node_id: str,
    raw: Any,
    key: str,
    noun: str,
    allowlist: tuple[str, ...] | None = None,
) -> tuple[str, ...]:
    """Return the stripped, de-duplicated names a ``capabilities.<key>`` entry declares.

    Each candidate is checked in declaration order, so the first bad one is the one
    reported. Credentials and executables pass the platform ``allowlist``: a node
    states a name, the platform decides whether that name is nameable at all, and
    anything outside the enumeration is refused before a run starts. Repositories
    pass none, because a repository name is the project's own label for an entry
    in ``repositories.json``; whether it is declared there is checked at startup,
    where that file is read (REQ-PIPELINE-153).
    """
    if not isinstance(raw, (list, tuple)):
        raise CapabilityDeclarationError(
            f"Node '{node_id}': capabilities.{key} must be a list (a YAML sequence of "
            f"{noun} names), not {type(raw).__name__} {raw!r}"
        )

    def _checked(candidate: Any) -> str:
        stripped = candidate.strip() if isinstance(candidate, str) else ""
        if not stripped:
            raise CapabilityDeclarationError(
                f"Node '{node_id}': capabilities.{key} entries must be "
                f"non-empty strings; got {candidate!r}"
            )
        if allowlist is not None and stripped not in allowlist:
            raise CapabilityDeclarationError(
                f"Node '{node_id}': {noun} {stripped!r} is not on the platform "
                f"allowlist ({', '.join(allowlist)})"
            )
        return stripped

    # dict.fromkeys keeps the first occurrence of each name in declaration order.
    return tuple(dict.fromkeys(_checked(candidate) for candidate in raw))


def _narrowed_allowlist(
    env_var: str, platform_allowlist: tuple[str, ...], noun: str
) -> frozenset[str]:
    """Resolve one operator-narrowable allowlist from the environment.

    An unset variable means no narrowing: the full platform allowlist stands.
    A set variable REPLACES it with the named subset, which is how an operator
    tightens a deployment below the platform default. A name outside the
    platform allowlist raises rather than being dropped, so a typo cannot be
    read as a silent narrowing of something else.

    Shared by the credentials and executables settings. The executables one
    did not exist at all before, which left ``allowed_executables`` always at
    the full allowlist and made ``convey``'s "withheld by operator policy"
    branch for executables unreachable -- the module promised a
    deny-by-default posture an operator could tighten, and delivered it for
    one of the two lists.
    """
    raw = os.environ.get(env_var)
    if raw is None:
        return frozenset(platform_allowlist)
    requested = {part.strip() for part in raw.split(",") if part.strip()}
    outside = sorted(requested - set(platform_allowlist))
    if outside:
        raise ValueError(
            f"{env_var} names {noun} outside the platform allowlist: {', '.join(outside)}"
        )
    return frozenset(requested)


def _allow_mode(env_var: str) -> bool:
    """Parse one ``allow``/``deny`` operator variable; unset or empty means allow."""
    mode = os.environ.get(env_var, "").strip().lower() or _POLICY_ALLOW
    if mode not in _POLICY_MODES:
        raise ValueError(f"{env_var} must be one of {', '.join(_POLICY_MODES)}; got {mode!r}")
    return mode == _POLICY_ALLOW


def load_capability_policy() -> CapabilityPolicy:
    """Resolve the deployment's capability policy from operator environment.

    Follows the same rules as the other operator settings: an unrecognised
    value raises rather than falling back, so a typo cannot be read as a
    silent widening. An empty value is treated as unset, since it most often
    comes from an unset shell expansion.

    Returns:
        The resolved policy.

    Raises:
        ValueError: If an override is not one of the accepted values, or names
            a credential outside :data:`NODE_CREDENTIAL_ALLOWLIST`.
    """
    raw_network = os.environ.get(NODE_CAPABILITY_NETWORK_ENV_VAR, "").strip().lower()
    mode = raw_network or _POLICY_ALLOW
    if mode not in _POLICY_MODES:
        raise ValueError(
            f"{NODE_CAPABILITY_NETWORK_ENV_VAR} must be one of "
            f"{', '.join(_POLICY_MODES)}; got {mode!r}"
        )

    return CapabilityPolicy(
        allow_network=mode == _POLICY_ALLOW,
        allow_publish=_allow_mode(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR),
        allow_publish_force=_allow_mode(NODE_CAPABILITY_PUBLISH_FORCE_ENV_VAR),
        allow_run_exercises=_allow_mode(NODE_CAPABILITY_RUN_EXERCISES_ENV_VAR),
        allowed_credentials=_narrowed_allowlist(
            NODE_CAPABILITY_CREDENTIALS_ENV_VAR,
            NODE_CREDENTIAL_ALLOWLIST,
            "credentials",
        ),
        allowed_executables=_narrowed_allowlist(
            NODE_CAPABILITY_EXECUTABLES_ENV_VAR,
            NODE_EXECUTABLE_ALLOWLIST,
            "executables",
        ),
    )


class HostCredentialResolution(Protocol):
    """What a host credential resolver returns: a value, or why there is none."""

    value: str | None

    def explanation(self) -> str:
        """Text for the withheld report; never contains the credential value."""
        ...


HostCredentialResolver = Callable[[], HostCredentialResolution]


def _repository_outcome(
    capabilities: NodeCapabilities | None, repository_access: RepositoryAccess | None
) -> tuple[tuple[RepositoryGrant, ...], list[str]]:
    """What the node receives of its repositories, and a notice for each one it asked for and did not get.

    The grant is read from the resolved access alone, so only resolution decides what is conveyed. A request
    with no resolved access is reported as withheld rather than dropped, since the node named it.
    """
    if repository_access is not None:
        return repository_access.granted, list(repository_access.withheld)
    if capabilities is None:
        return (), []
    return (), [
        f"repository {name} (not resolved for this execution)" for name in capabilities.repositories
    ]


def convey(
    capabilities: NodeCapabilities | None,
    policy: CapabilityPolicy,
    environ: Mapping[str, str] | None = None,
    host_credentials: Mapping[str, HostCredentialResolver] | None = None,
    workspace_root: Path | None = None,
    repository_access: RepositoryAccess | None = None,
) -> ConveyedCapabilities:
    """Intersect what a node requested with what policy permits.

    The one place a declaration becomes a grant. Both inputs must agree: a
    capability the node did not declare is never conveyed however permissive
    policy is, and a capability policy withholds is dropped however the node
    declared it.

    Args:
        capabilities: The node's request, or ``None`` when it declared nothing.
        policy: The deployment's answer.
        environ: Environment to resolve credential values from. Defaults to the
            engine process environment.
        host_credentials: Resolvers, keyed by credential name, consulted only for
            a declared, policy-allowed credential the environment does not hold.
        workspace_root: The run's workspace. When given, credential values from the
            project's ``credentials.env`` files override the environment's.
        repository_access: The node's resolved repository grants (REQ-PIPELINE-153),
            resolved at startup from its declared names and the pack's grant.

    Returns:
        Exactly what this execution receives, plus what it asked for and did
        not get.
    """
    if capabilities is None and repository_access is None:
        return ConveyedCapabilities()

    source = os.environ if environ is None else environ
    if workspace_root is not None:
        # Imported here: project_credentials reads NODE_CREDENTIAL_ALLOWLIST from this module.
        from .project_credentials import load_project_credentials

        source = {**source, **load_project_credentials(workspace_root)}
    repositories, withheld = _repository_outcome(capabilities, repository_access)
    owner_links = repository_access.owner_links if repository_access is not None else ()
    if capabilities is None:
        return ConveyedCapabilities(
            repositories=repositories, owner_links=owner_links, withheld=tuple(withheld)
        )

    network = capabilities.network and policy.allow_network
    if capabilities.network and not network:
        withheld.append("network (withheld by operator policy)")

    credentials: dict[str, str] = {}
    for name in capabilities.credentials:
        if name not in policy.allowed_credentials:
            withheld.append(f"credential {name} (withheld by operator policy)")
            continue
        if name in source:
            credentials[name] = source[name]
            continue
        resolver = (host_credentials or {}).get(name)
        if resolver is None:
            withheld.append(f"credential {name} (unset in the engine environment)")
            continue
        resolution = resolver()
        if resolution.value is None:
            withheld.append(f"credential {name} ({resolution.explanation()})")
            continue
        credentials[name] = resolution.value

    executables: dict[str, Path] = {}
    for name in capabilities.executables:
        if name not in policy.allowed_executables:
            withheld.append(f"executable {name} (withheld by operator policy)")
            continue
        resolved = shutil.which(name, path=source.get("PATH", os.defpath))
        if resolved is None:
            withheld.append(f"executable {name} (not found on the engine's PATH)")
            continue
        executables[name] = Path(resolved)

    publish_branch: PublishBranchRequest | None = None
    publish_force_withheld = False
    request = capabilities.publish_branch
    if request is not None:
        if policy.allow_publish:
            force = request.force and policy.allow_publish_force
            publish_force_withheld = request.force and not force
            if publish_force_withheld:
                withheld.append("publish_branch force (withheld by operator policy)")
            publish_branch = PublishBranchRequest(branch=request.branch, force=force)
        else:
            withheld.append(f"publish_branch {request.branch} (withheld by operator policy)")

    fetch_origin = capabilities.fetch_origin and policy.allow_publish
    if capabilities.fetch_origin and not fetch_origin:
        withheld.append("fetch_origin (withheld by operator policy)")

    run_exercises = capabilities.run_exercises and policy.allow_run_exercises
    if capabilities.run_exercises and not run_exercises:
        withheld.append("run_exercises (withheld by operator policy)")

    return ConveyedCapabilities(
        network=network,
        credentials=credentials,
        executables=executables,
        publish_branch=publish_branch,
        fetch_origin=fetch_origin,
        repositories=repositories,
        owner_links=owner_links,
        run_exercises=run_exercises,
        publish_force_withheld=publish_force_withheld,
        withheld=tuple(withheld),
    )


_UNDECLARED_BRANCH_TEXT = "none declared"


def publish_refusal_message(
    node_id: str, remote: str, reason: str, branch: str | None = None
) -> str:
    """Compose the refusal a node sees: its id, the branch, the remote and why."""
    branch_text = branch if branch else _UNDECLARED_BRANCH_TEXT
    return (
        f"artalized: node '{node_id}' may not use remote {remote} (branch: {branch_text}): {reason}"
    )


def origin_access_refusal(
    node_id: str,
    remote: str,
    capabilities: NodeCapabilities | None,
    conveyed: ConveyedCapabilities,
    branch: str | None = None,
) -> str | None:
    """Return the refusal for a node that holds no origin access, else ``None``.

    Two causes are distinguished because the remedy differs: the node never
    declared either capability (fix the pipeline), or it declared one and
    operator policy withheld it (fix the deployment).
    """
    if conveyed.reads_origin:
        return None
    declared_branch = (
        capabilities.publish_branch.branch
        if capabilities is not None and capabilities.publish_branch is not None
        else None
    )
    declared = capabilities is not None and (
        capabilities.publish_branch is not None or capabilities.fetch_origin
    )
    if declared:
        reason = (
            "operator policy withholds the declaration "
            f"({NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR}=deny)"
        )
    else:
        reason = (
            "the node declared neither capabilities.publish_branch nor capabilities.fetch_origin"
        )
    return publish_refusal_message(node_id, remote, reason, branch or declared_branch)

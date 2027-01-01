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

import argparse
import sys
from pathlib import Path

from artalized_pipeline.platform_version import installed_platform_version

from .addon import GLOBAL_SCOPE
from .commands.entry_plan_options import add_entry_plan_arguments
from .config import Config, NoServerEndpointResolvedError, UserConfigError, load_config

# AC-005: banner identifies the binary as the local admin tool.
# Wording explicitly states "local admin" and avoids "UI client", "TUI",
# or "Flutter UI alternative" phrasing per the requirement.
BANNER = (
    "Artalized -- local admin tool for the workspace owner "
    "(localhost only; the Flutter UI is the canonical supervision surface)."
)


def _distribution_version() -> str:
    """The installed platform version, read from installed package metadata (REQ-PLATFORM-041
    AC-004) so `--version` never drifts from the version scripts/release.py stamps. A release
    install carries it on the `artalized` distribution, a development checkout on
    `artalized-cli`; with neither it is "0.0.0+unknown".
    """
    return installed_platform_version("artalized-cli")


def _build_commit() -> str:
    """The short commit this build came from, embedded at build time by cli/hatch_build.py
    (REQ-PLATFORM-056 AC-005). An editable/dev install has no generated module, so it
    reports the explicit marker `unknown` -- never an empty string.
    """
    try:
        from artalized_cli._build_info import BUILD_COMMIT
    except ImportError:
        return "unknown"
    return BUILD_COMMIT.strip() or "unknown"


_VERSION = _distribution_version()
_BUILD_COMMIT = _build_commit()

# Release stage printed beside the version (REQ-PLATFORM-066): Artalized is a public beta,
# see doc/beta.md. Display-only -- `_VERSION` stays the bare version doctor compares against
# a workspace's `.artalized/VERSION`.
RELEASE_STAGE = "beta"


def _add_server_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``server`` admin verb into the top-level parser.

    ``artalized server restart`` is nested under the ``server`` verb so future
    lifecycle actions attach here without polluting the top-level namespace.
    ``install``/``uninstall``/``status``/``logs`` (REQ-PLATFORM-044) register the server as an
    always-on user service (systemd user unit / launchd LaunchAgent / Windows Task Scheduler
    task, chosen automatically for the running platform) -- unlike ``restart``, these do not
    require a running server to succeed.
    """
    server_parser = subparsers.add_parser(
        "server",
        help="Server lifecycle controls (restart, install, uninstall, status, logs)",
    )
    action_subparsers = server_parser.add_subparsers(
        dest="action",
        required=True,
        # Written out so that the help leaves out the internal actions.
        metavar="{info,restart,install,uninstall,status,logs}",
    )

    p_info = action_subparsers.add_parser(
        "info",
        help="Print the connected server's public API version (--json: the whole server.info)",
    )
    p_info.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's server.info message verbatim",
    )

    p_restart = action_subparsers.add_parser(
        "restart",
        help=(
            "Restart the server process (interrupts running pipelines), or start the registered "
            "service when it is stopped"
        ),
    )
    p_restart.add_argument(
        "--yes",
        dest="yes",
        action="store_true",
        help=(
            "Skip the running-pipeline confirmation prompt. "
            "Required in non-interactive contexts when pipelines are running."
        ),
    )

    p_install = action_subparsers.add_parser(
        "install",
        help=(
            "Register the server as an always-on user service that starts at login/boot and "
            "restarts after a crash (systemd user unit / launchd / Task Scheduler, chosen "
            "automatically). Optional -- `artalized-server` keeps working unregistered."
        ),
    )
    p_install.add_argument(
        "--workspace",
        dest="workspace",
        metavar="PATH",
        default=None,
        help=(
            "Pin the service to this git workspace root: the server starts with "
            "--config-dir PATH and reads its port and state database only from "
            "PATH/.artalized/dev.json. Reinstalling with a different PATH replaces the "
            "old one; without the flag the service is unpinned."
        ),
    )
    p_install.add_argument(
        "--credential",
        dest="credentials",
        metavar="NAME",
        action="append",
        default=[],
        help=(
            "Hand the environment variable NAME, read from this shell, to the registered "
            "server through a per-user file (~/.artalized/service.env, readable only by you), "
            "never through the service definition. Repeat for several. Credentials named on an "
            "earlier install stay in the file."
        ),
    )

    action_subparsers.add_parser(
        "uninstall",
        help="Remove the registered user service (reverses `artalized server install`)",
    )

    action_subparsers.add_parser(
        "status",
        help=(
            "Show whether the user service is installed and running, whether a newer server "
            "version is available, and how the last server upgrade ended"
        ),
    )

    # Internal: the server, which does not import this package, asks it whether it is the
    # registered service. No help text, so argparse does not list it.
    p_registered = action_subparsers.add_parser("registered-service")
    p_registered.add_argument("--pid", dest="pid", type=int, required=True)

    # Internal: the server has it start the supervisor of an upgrade it has marked.
    p_start_upgrade = action_subparsers.add_parser("start-upgrade")
    p_start_upgrade.add_argument("--attempt-id", dest="attempt_id", required=True)
    p_start_upgrade.add_argument("--target-version", dest="target_version", required=True)

    p_logs = action_subparsers.add_parser(
        "logs",
        help="Show recent log output from the registered user service",
    )
    p_logs.add_argument(
        "--lines",
        dest="lines",
        type=int,
        default=50,
        help="Number of recent log lines to show (default: 50)",
    )


def _add_addon_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``addon`` admin verb into the top-level parser.

    Admitting an add-on and scoping what it may do are two separate steps on
    purpose: a freshly registered identity holds no capabilities at all, so it
    can connect and do nothing until an owner grants it something. ``revoke``
    with no ``--capability``/``--scope`` is the kill switch.
    """
    addon_parser = subparsers.add_parser(
        "addon",
        help="Manage governed add-on identities and their capability grants",
    )
    action_subparsers = addon_parser.add_subparsers(dest="action", required=True)

    p_register = action_subparsers.add_parser(
        "register",
        help="Admit an add-on identity (idempotent; grants no capabilities)",
    )
    p_register.add_argument("identity", help="Add-on identity to admit")
    p_register.add_argument("--label", dest="label", help="Operator-facing name for the add-on")
    p_register.add_argument(
        "--manifest",
        dest="manifest",
        help=(
            "Path to the add-on's manifest JSON declaring the capabilities it "
            "requires (stored as a request; grants nothing)"
        ),
    )
    p_register.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help=(
            "Emit the connection profile as JSON on stdout instead of the "
            "human-readable lines: the credential, the endpoint it was issued "
            "from, and the server's public API version, ready to hand to the "
            "add-on"
        ),
    )

    p_install = action_subparsers.add_parser(
        "install",
        help=(
            "Register an add-on, present its manifest's requested capabilities "
            "for confirmation, and on confirmation grant them and write the "
            "connection profile to a file -- the combined, reviewed pairing "
            "operation"
        ),
    )
    p_install.add_argument("identity", help="Add-on identity to pair")
    p_install.add_argument(
        "--manifest",
        dest="manifest",
        required=True,
        help="Path to the add-on's manifest JSON declaring the capabilities it requests",
    )
    p_install.add_argument(
        "--output",
        dest="output",
        required=True,
        help="Path to write the connection profile to on confirmation",
    )
    p_install.add_argument("--label", dest="label", help="Operator-facing name for the add-on")
    p_install.add_argument(
        "--endpoint",
        dest="endpoint",
        help=(
            "External endpoint the add-on will connect to when it does not run "
            "on the server host (e.g. wss://artalized.example:8443); omit for "
            "the loopback default used when the add-on runs on the server host"
        ),
    )
    p_install.add_argument(
        "--yes",
        dest="yes",
        action="store_true",
        help=(
            "Skip the grant confirmation prompt and default the endpoint to "
            "loopback. Required in non-interactive contexts."
        ),
    )

    p_credential_revoke = action_subparsers.add_parser(
        "credential-revoke",
        help=(
            "Revoke the add-on's registration-issued credential without touching "
            "its registration or grants; re-register to issue a fresh one"
        ),
    )
    p_credential_revoke.add_argument("identity", help="Add-on identity whose credential to revoke")

    p_unregister = action_subparsers.add_parser(
        "unregister",
        help=(
            "Withdraw an add-on identity: revoke every grant, terminate its live "
            "sessions, and stop it connecting at all until it is re-registered "
            "or released"
        ),
    )
    p_unregister.add_argument("identity", help="Add-on identity to withdraw")

    p_release = action_subparsers.add_parser(
        "release",
        help=(
            "Release a withdrawn identity back to ordinary first-party use "
            "(refused while it is still an active add-on)"
        ),
    )
    p_release.add_argument("identity", help="Withdrawn identity to release")

    p_list = action_subparsers.add_parser(
        "list",
        help="List registered add-on identities (default: table; --json for JSON)",
    )
    p_list.add_argument(
        "--json", dest="json", action="store_true", help="Emit JSON instead of a table"
    )

    p_grant = action_subparsers.add_parser("grant", help="Grant a capability to an add-on identity")
    p_grant.add_argument("identity", help="Add-on identity to grant to")
    p_grant.add_argument(
        "--capability",
        dest="capability",
        required=True,
        help="Capability to grant: read, trigger, or write",
    )
    p_grant.add_argument(
        "--scope",
        dest="scope",
        default=GLOBAL_SCOPE,
        help=f"Project id to scope the grant to, or {GLOBAL_SCOPE} for every workspace",
    )
    p_grant.add_argument(
        "--pack",
        dest="pack",
        default=None,
        help=(
            "Qualify the grant to one pack's provenance: it then covers only a "
            "pipeline installed from that pack, and (for pack.query/subscribe/"
            "unsubscribe) only that pack's own capabilities. Omit for an "
            "unqualified grant (today's meaning, unchanged)"
        ),
    )

    p_revoke = action_subparsers.add_parser(
        "revoke",
        help="Revoke one grant, or every grant when neither option is given",
    )
    p_revoke.add_argument("identity", help="Add-on identity to revoke from")
    p_revoke.add_argument("--capability", dest="capability", help="Capability to revoke")
    p_revoke.add_argument("--scope", dest="scope", help="Scope to revoke it on")
    p_revoke.add_argument(
        "--pack",
        dest="pack",
        default=None,
        help="Pack qualifier the grant was created with (omit to revoke the unqualified grant)",
    )

    p_grants = action_subparsers.add_parser(
        "grants",
        help="List an add-on's grants (default: table; --json for JSON)",
    )
    p_grants.add_argument("identity", help="Add-on identity to inspect")
    p_grants.add_argument(
        "--json", dest="json", action="store_true", help="Emit JSON instead of a table"
    )

    p_pack_dependencies = action_subparsers.add_parser(
        "pack-dependencies",
        help=(
            "Re-check which of the add-on's declared pack dependencies are served "
            "by the packs installed in the workspaces it is scoped to"
        ),
    )
    p_pack_dependencies.add_argument(
        "identity", help="Add-on identity whose declared pack dependencies to check"
    )
    p_pack_dependencies.add_argument(
        "--json", dest="json", action="store_true", help="Emit JSON instead of lines"
    )


def _add_pack_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``pack`` admin verb into the top-level parser.

    Grants a sandbox capability to a pack (REQ-SECURITY-004): ``oauth_session``,
    the per-pack narrowing of the REQ-SECURITY-003 OAuth-session credential
    grant, ``git_signing`` (REQ-SECURITY-011) and ``repositories``, which lets a
    pack's nodes be granted the project's declared repositories (REQ-PIPELINE-153).
    A different grant subject than ``addon``:
    the principal is the pack itself, not a connected add-on identity, so
    there is no ``identity``/``scope`` argument.
    """
    from .pack import PACK_CAPABILITIES

    pack_parser = subparsers.add_parser(
        "pack",
        help="Add packs from the catalog and manage per-pack sandbox capability grants",
    )
    action_subparsers = pack_parser.add_subparsers(dest="action", required=True)

    p_grant = action_subparsers.add_parser("grant", help="Grant a sandbox capability to a pack")
    p_grant.add_argument(
        "--capability",
        dest="capability",
        required=True,
        help=f"Capability to grant: {', '.join(PACK_CAPABILITIES)}",
    )
    p_grant.add_argument(
        "--pack",
        dest="pack",
        default=None,
        help=(
            "Qualify the grant to one named pack: it then covers only that "
            "pack's own nodes. Omit for an unqualified grant, which "
            "covers every pack including a workspace-local (no-pack) pipeline"
        ),
    )

    p_revoke = action_subparsers.add_parser(
        "revoke", help="Revoke a sandbox capability grant from a pack"
    )
    p_revoke.add_argument(
        "--capability",
        dest="capability",
        required=True,
        help="Capability to revoke",
    )
    p_revoke.add_argument(
        "--pack",
        dest="pack",
        default=None,
        help="Pack qualifier the grant was created with (omit to revoke the unqualified grant)",
    )

    p_grants = action_subparsers.add_parser(
        "grants",
        help="List pack sandbox capability grants (default: table; --json for JSON)",
    )
    p_grants.add_argument(
        "--pack",
        dest="pack",
        default=None,
        help="Filter to one pack's grants (omit to list every grant)",
    )
    p_grants.add_argument(
        "--json", dest="json", action="store_true", help="Emit JSON instead of a table"
    )

    p_add = action_subparsers.add_parser(
        "add",
        help=(
            "Add a published pack to this workspace, by the declaration of its release or by "
            "name from the catalog: pin its origin and digest in '.artalized/dependencies.json' "
            "and install it"
        ),
    )
    p_add.add_argument(
        "pack_spec",
        metavar="DECLARATION|NAME[@VERSION]",
        help=(
            "Pack to add: the https:// address or path of a release's .declaration.json, or a "
            "catalog name. Without @VERSION the newest catalogued version whose supported "
            "platform range includes the running platform is chosen"
        ),
    )

    p_register = action_subparsers.add_parser(
        "register",
        help=(
            "Register a resolvable pack's pipelines headlessly, without a UI "
            "session (e.g. a first-party pack declared in "
            "'.artalized/dependencies.json' whose pipelines never got "
            "registered)"
        ),
    )
    p_register.add_argument(
        "--project",
        dest="project",
        default=None,
        help="Project to register the pack's pipelines into",
    )
    p_register.add_argument(
        "--pack",
        dest="pack",
        action="append",
        default=None,
        help="Pack to register; repeat --pack for more than one",
    )
    p_register.add_argument(
        "--ref",
        dest="ref",
        default=None,
        help=(
            "Commit the pack's git checkout is expected to be at: registration is refused, "
            "with the git command that fixes it, when the checkout's HEAD differs. It asserts; "
            "it never moves the checkout (use 'pack deploy' for that)"
        ),
    )
    p_register.add_argument(
        "--no-wait",
        dest="no_wait",
        action="store_true",
        help=(
            "Exit right after the server acknowledges the registration instead of following "
            "it; read it later with 'pack status <registration id>'"
        ),
    )

    p_deploy = action_subparsers.add_parser(
        "deploy",
        help=(
            "Update a pack declared from a git checkout in one command: move the checkout to "
            "--ref (detached), register the pack and pin the new commit. Refused while a run "
            "of the project is active. Commits and pushes nothing in the workspace repository"
        ),
    )
    p_deploy.add_argument("--project", dest="project", default=None, help="Project id")
    p_deploy.add_argument("--pack", dest="pack", required=True, help="Pack to deploy")
    p_deploy.add_argument(
        "--ref", dest="ref", required=True, help="Commit to move the pack's checkout to"
    )
    p_deploy.add_argument(
        "--no-wait",
        dest="no_wait",
        action="store_true",
        help="Exit right after the server acknowledges instead of following the registration",
    )

    p_status = action_subparsers.add_parser(
        "status", help="Show the progress and outcome of a pack registration by its id"
    )
    p_status.add_argument("registration_id", help="Registration id printed by register or deploy")


def _add_allowlist_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``allowlist`` admin verb into the top-level parser.

    The three actions (add, remove, list) use a nested subparser so each
    has its own positional / option set without leaking into the others.
    ``--project`` is intentionally NOT marked required at the argparse
    level: ``commands.allowlist._orchestrate`` validates it explicitly and
    emits a structured ``error[missing_project]: ...`` envelope (AC-005)
    that matches the rest of the CLI's error wire format.
    """
    allowlist_parser = subparsers.add_parser(
        "allowlist",
        help="Manage a project's participant visibility allowlist",
    )
    action_subparsers = allowlist_parser.add_subparsers(
        dest="action",
        required=True,
    )

    p_add = action_subparsers.add_parser(
        "add", help="Add a participant to the project allowlist (idempotent)"
    )
    p_add.add_argument("email", help="Participant email to add")
    p_add.add_argument(
        "--project",
        dest="project",
        help="Project id whose allowlist is being edited",
    )

    p_remove = action_subparsers.add_parser(
        "remove",
        help="Remove a participant from the project allowlist (idempotent)",
    )
    p_remove.add_argument("email", help="Participant email to remove")
    p_remove.add_argument(
        "--project",
        dest="project",
        help="Project id whose allowlist is being edited",
    )

    p_list = action_subparsers.add_parser(
        "list",
        help="List the project's allowlist (default: table; --json for JSON)",
    )
    p_list.add_argument(
        "--project",
        dest="project",
        help="Project id whose allowlist is being read",
    )
    p_list.add_argument(
        "--json",
        action="store_true",
        help="Emit a machine-readable JSON array instead of a table",
    )

    p_set_access = action_subparsers.add_parser(
        "set-access",
        help="Set a participant's access level (read-only | read-write)",
    )
    p_set_access.add_argument("email", help="Participant email whose access is set")
    p_set_access.add_argument(
        "--project",
        dest="project",
        help="Project id whose allowlist is being edited",
    )
    p_set_access.add_argument(
        "--access",
        dest="access",
        required=True,
        choices=("read-only", "read-write"),
        help="Access level to assign to the participant",
    )


def _add_people_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``people`` admin verb: who may sign in to this server, and who is connected."""
    people_parser = subparsers.add_parser(
        "people",
        help="See and manage who may sign in to this server",
    )
    action_subparsers = people_parser.add_subparsers(dest="action", required=True)
    p_list = action_subparsers.add_parser(
        "list", help="List who may sign in, who is signed in and who is connected now"
    )
    p_list.add_argument(
        "--json", action="store_true", help="Emit a JSON array, which also names Google subjects"
    )
    p_add = action_subparsers.add_parser(
        "add", help="Let a Google account sign in, from now on and without a restart"
    )
    p_add.add_argument("email", help="Email address of the Google account")
    p_remove = action_subparsers.add_parser(
        "remove", help="Refuse an account from now on, and disconnect it at once"
    )
    p_remove.add_argument("email", help="Email address of the Google account")
    p_sign_out = action_subparsers.add_parser(
        "sign-out",
        help="End every sign-in of an account, such as on a lost phone; it may sign in again",
    )
    p_sign_out.add_argument("email", help="Email address of the Google account")
    p_ignore = action_subparsers.add_parser(
        "ignore", help="Take a request to sign in off the list; the account stays refused"
    )
    p_ignore.add_argument("email", help="Email address of the Google account")


def _add_workspace_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``workspace`` admin verb into the top-level parser.

    The server-instance-wide multi-user-write toggle lives under
    ``workspace multi-user-write <enable|disable|status>``; the action dest is
    shared with the other admin subcommands so the orchestrator reads it the
    same way.
    """
    workspace_parser = subparsers.add_parser(
        "workspace",
        help="Workspace-wide settings (multi-user-write toggle)",
    )
    group_subparsers = workspace_parser.add_subparsers(
        dest="group",
        required=True,
    )
    muw_parser = group_subparsers.add_parser(
        "multi-user-write",
        help="Control the server-instance-wide multi-user-write toggle",
    )
    action_subparsers = muw_parser.add_subparsers(
        dest="action",
        required=True,
    )
    action_subparsers.add_parser(
        "enable", help="Enable multi-user write (consulted only in api-key mode)"
    )
    action_subparsers.add_parser("disable", help="Disable multi-user write")
    action_subparsers.add_parser(
        "status", help="Report the toggle value, active mode, and effective state"
    )


def _add_config_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``config`` admin verb (read-only server configuration).

    ``artalized config show`` prints the active auth mode, bind address, registration
    policy, and per-project allowlist counts. ``--json`` emits the machine-
    readable equivalent (AC-007).
    """
    config_parser = subparsers.add_parser(
        "config",
        help="Inspect read-only server configuration",
    )
    action_subparsers = config_parser.add_subparsers(
        dest="action",
        required=True,
    )
    p_show = action_subparsers.add_parser(
        "show",
        help="Print the active server configuration (default: text; --json for JSON)",
    )
    p_show.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON instead of the text summary",
    )


def _add_audit_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``audit`` admin verb (read-only audit-trail inspection).

    ``artalized audit list`` is a point-in-time query with optional ``--since``
    (backfill lower bound) and ``--type`` (event-type filter) options; there is
    no live tail (OQ-001). ``artalized audit show <event-id>`` prints the full payload
    of one event. ``--json`` on either command emits the machine-readable form
    (AC-007). All actions are read-only (AC-004).
    """
    audit_parser = subparsers.add_parser(
        "audit",
        help="Inspect the read-only audit trail",
    )
    action_subparsers = audit_parser.add_subparsers(
        dest="action",
        required=True,
    )
    p_list = action_subparsers.add_parser(
        "list",
        help="List audit events (default: table; --json for JSON)",
    )
    p_list.add_argument(
        "--since",
        dest="since",
        help="Only list events at or after this ISO-8601 timestamp (backfill bound)",
    )
    p_list.add_argument(
        "--type",
        dest="type",
        help="Only list events of this exact event type",
    )
    p_list.add_argument(
        "--json",
        action="store_true",
        help="Emit a machine-readable JSON array instead of a table",
    )
    p_show = action_subparsers.add_parser(
        "show",
        help="Show the full payload of a single audit event",
    )
    p_show.add_argument("event_id", help="Id of the audit event to show")
    p_show.add_argument(
        "--json",
        action="store_true",
        help="Emit the event as machine-readable JSON instead of text",
    )


def _add_run_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``run`` verb that triggers a pipeline by name.

    ``artalized run <name>`` (and its ``ai <name>`` sugar) resolves the typed
    token through the three-tier contract in
    ``artalized_cli.pipeline_reference`` (REQ-CLI-020): a project alias, a
    user-owned pipeline name, or a pack-supplied one — bare when unique, and
    always as ``<pack>:<pipeline>``. Trailing free-text is forwarded to the
    pipeline's declared external text input, so ``ai commit "extra wording"``
    passes ``extra wording`` as the commit-message wording (REQ-CLI-018
    AC-005).

    ``--detach`` / ``-d`` submits the run and returns immediately; ``--attach``
    forces the blocking mode when the configured default is detached. The two
    are mutually exclusive, and either overrides both config layers.

    Because the free-text is a greedy variable-length positional, any text token
    beginning with a dash would otherwise be parsed as an option. ``--``
    terminates flag parsing so such text passes through verbatim; the documented
    form places flags before the free-text.
    """
    run_parser = subparsers.add_parser(
        "run",
        # Worded to avoid the bare tokens ``pipeline`` / ``project``: the help
        # output is asserted not to advertise the subcommand surfaces removed
        # under REQ-CLI-008 (tests/test_banner.py).
        help="Trigger a pipeline-name, '<pack>:<name>' reference, or alias",
        epilog=(
            "Flags precede the free-text. Use `--` to terminate flag parsing "
            "when the free-text itself begins with a dash: "
            "artalized run commit -d -- --no-verify wording"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    run_parser.add_argument(
        "name",
        help=(
            "Pipeline to trigger: a bare name, a qualified '<pack>:<name>' "
            "reference, or a project-configured alias"
        ),
    )
    mode_group = run_parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "-d",
        "--detach",
        dest="detach",
        action="store_true",
        help=(
            "Submit the run, print its id, and exit without waiting for it to "
            "finish. The run continues server-side."
        ),
    )
    mode_group.add_argument(
        "--attach",
        dest="attach",
        action="store_true",
        help=(
            "Block until the run reaches a terminal state, overriding a "
            "configured detached default."
        ),
    )
    run_parser.add_argument(
        "--input",
        dest="named_inputs",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help=(
            "Pass a declared pipeline input by name (repeatable). An input the "
            "pipeline does not declare is refused before the run is triggered."
        ),
    )
    add_entry_plan_arguments(run_parser)
    run_parser.add_argument(
        "--enter",
        dest="enter",
        action="store_true",
        help=(
            "Start from work that already exists: the pipeline's state probe or the "
            "entry-plan options decide where the run starts"
        ),
    )
    run_parser.add_argument(
        "--fresh",
        dest="fresh",
        action="store_true",
        help="Start at the first node although the state probe reports existing work",
    )
    run_parser.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help="Print where the work stands and the entry plan (implies --enter); create no run",
    )
    run_parser.add_argument(
        "--no-retry",
        dest="no_retry",
        action="store_true",
        help=(
            "Run exactly once: a failed run is not retried automatically, so it "
            "never produces a second run."
        ),
    )
    run_parser.add_argument(
        "--non-interactive",
        dest="non_interactive",
        action="store_true",
        help=(
            "Run with no human: a gate that declares a non-interactive outcome "
            "takes it instead of asking. Any other gate still waits for an answer."
        ),
    )
    run_parser.add_argument(
        "--binding-profile",
        dest="binding_profile",
        default=None,
        metavar="NAME",
        help=(
            "Run with this binding profile (for example mock) instead of the "
            "pipeline's declared default."
        ),
    )
    run_parser.add_argument(
        "--timeout",
        dest="timeout_seconds",
        type=int,
        default=None,
        metavar="SECONDS",
        help=(
            "Compute-time limit for the whole run, in seconds; without it the "
            "run has none. Time spent waiting on a human does not count."
        ),
    )
    run_parser.add_argument(
        "--register",
        dest="register",
        action="store_true",
        help=(
            "Register an unregistered git repository without prompting (for "
            "scripts and CI), installing the pack the pipeline reference names"
        ),
    )
    run_parser.add_argument(
        "text",
        nargs="*",
        help=(
            "Optional free-text forwarded to the pipeline's external text "
            "input (e.g. the commit-message wording for the commit "
            "pipeline)"
        ),
    )


def _add_runs_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``runs`` verb that re-attaches to, or inspects, an existing run.

    The verb mirrors the server's ``runs.*`` message namespace. ``runs list``,
    ``runs answer``, ``runs review``, ``runs cancel`` and ``runs output`` let a
    non-interactive shell supervise a run end to end (REQ-CLI-031). Grouping under one verb is also what keeps
    ``attach`` and ``status`` — the two short names a user is most likely to
    want as pipeline aliases — out of the reserved-token set.
    """
    runs_parser = subparsers.add_parser(
        "runs",
        help="Re-attach to, or inspect, an already-running pipeline run",
    )
    action_subparsers = runs_parser.add_subparsers(
        dest="action",
        required=True,
    )

    p_attach = action_subparsers.add_parser(
        "attach",
        help="Block on a running run until it reaches a terminal state",
    )
    p_attach.add_argument("run_id", help="Id of the run to attach to")
    p_attach.add_argument(
        "--quiet",
        dest="quiet",
        action="store_true",
        help="Suppress per-node progress output while still blocking",
    )

    p_status = action_subparsers.add_parser(
        "status",
        help="Print a run's current state without blocking",
    )
    p_status.add_argument("run_id", help="Id of the run to report on")
    p_status.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Emit machine-readable JSON instead of the text summary",
    )

    p_list = action_subparsers.add_parser(
        "list",
        help="List the project's runs (newest first) with id, pipeline and state",
    )
    p_list.add_argument(
        "--pipeline",
        dest="pipeline",
        default=None,
        help="Only the runs of this pipeline",
    )
    p_list.add_argument(
        "--status",
        dest="status",
        default=None,
        help="Only runs in this state (for example running, completed, failed)",
    )
    p_list.add_argument(
        "--limit",
        dest="limit",
        type=int,
        default=20,
        help="Show at most this many runs (default 20)",
    )
    p_list.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Emit the runs as machine-readable JSON",
    )

    p_answer = action_subparsers.add_parser(
        "answer",
        help="Answer a waiting dialogue or choice gate without a terminal",
    )
    p_answer.add_argument("run_id", help="Id of the run the gate belongs to")
    p_answer.add_argument(
        "node",
        help="Node id, short id, name or node run id of the waiting gate (see runs status --json)",
    )
    p_answer.add_argument(
        "--message",
        dest="message",
        action=_ExclusiveWithRecommended,
        default=None,
        help="Reply text; on its own the gate stays open for further turns",
    )
    p_answer.add_argument(
        "--accept",
        dest="accept",
        action="store_true",
        help="Finalise the gate so the run resumes",
    )
    p_answer.add_argument(
        "--choice",
        dest="choice",
        action=_ExclusiveWithRecommended,
        default=None,
        help="Pick this option of a choice gate and finalise it",
    )
    p_answer.add_argument(
        "--recommended",
        dest="recommended",
        action=_RecommendedFlag,
        nargs=0,
        default=False,
        help="Answer with the gate's recommended default and finalise it "
        "(not combinable with --choice or --message)",
    )

    p_review = action_subparsers.add_parser(
        "review",
        help="Approve or reject a waiting review gate without a terminal",
    )
    p_review.add_argument("run_id", help="Id of the run the gate belongs to")
    p_review.add_argument(
        "node",
        help="Node id, short id, name or node run id of the review gate",
    )
    decision = p_review.add_mutually_exclusive_group(required=True)
    decision.add_argument(
        "--approve", dest="approve", action="store_true", help="Approve the reviewed output"
    )
    decision.add_argument(
        "--reject",
        dest="reject",
        action="store_true",
        help="Reject the reviewed output; requires --feedback",
    )
    p_review.add_argument(
        "--feedback",
        dest="feedback",
        default=None,
        help="Feedback for the reviewed node; required with --reject",
    )

    p_cancel = action_subparsers.add_parser(
        "cancel",
        help="Cancel a running run (a run that already ended is left unchanged)",
    )
    p_cancel.add_argument("run_id", help="Id of the run to cancel")

    p_continue = action_subparsers.add_parser(
        "continue",
        help=(
            "Continue a run that ended failed, cancelled or incomplete as a new run that reuses the "
            "recorded results of its still-valid nodes"
        ),
    )
    p_continue.add_argument(
        "run_id", help="Id of the failed, cancelled or incomplete run to continue"
    )
    p_continue.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help="Print the reuse plan and the workspace comparison; create no run",
    )
    p_continue.add_argument(
        "--rerun",
        dest="rerun",
        action="append",
        default=[],
        metavar="NODE",
        help="Run this node again even if its recorded result is valid (repeatable)",
    )
    p_continue.add_argument(
        "--accept-workspace-changes",
        dest="accept_workspace_changes",
        action="store_true",
        help="Continue although the workspace differs from how the run left it; recorded",
    )
    add_entry_plan_arguments(p_continue)
    p_continue.add_argument(
        "--detach",
        dest="detach",
        action="store_true",
        help="Print the continuation's run id and return instead of attaching to it",
    )
    p_continue.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's runs.continue_ok message as JSON",
    )

    p_fix = action_subparsers.add_parser(
        "fix",
        help=(
            "Hand a failed run to an AI helper that explains the failure and proposes one fix "
            "you approve before anything changes"
        ),
    )
    p_fix.add_argument("run_id", help="Id of the failed run to fix")
    p_fix.add_argument(
        "--node",
        dest="node",
        default=None,
        help="Id of the failed node; needed when the run has more than one failed node",
    )
    p_fix.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the helper's proposal as JSON, leave the review gate undecided and cancel the helper run",
    )

    p_output = action_subparsers.add_parser(
        "output",
        help="Print a finished run's final output",
    )
    p_output.add_argument("run_id", help="Id of the run whose output to print")
    p_output.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Emit the output as JSON with the run id and state",
    )

    p_dag = action_subparsers.add_parser(
        "dag",
        help="List a run's nodes (or a sub-pipeline's nodes via --scope) with their states",
    )
    p_dag.add_argument("run_id", help="Id of the run to report on")
    p_dag.add_argument(
        "--scope",
        dest="scope",
        default=None,
        help="Sub-run scope path (<run_id>/<invocation_key>/...) of the sub-pipeline to list",
    )
    p_dag.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's runs.dag message verbatim",
    )

    p_repair = action_subparsers.add_parser(
        "repair",
        help=(
            "List a node's Agent Watchdog repair runs, or show one repair run's node states, "
            "output and usage via --attempt"
        ),
    )
    p_repair.add_argument("run_id", help="Id of the run to report on")
    p_repair.add_argument("node", help="Id of the failed node whose repair runs to list")
    p_repair.add_argument(
        "--attempt",
        dest="attempt",
        type=int,
        default=None,
        help="Show the repair run of this attempt number instead of listing them",
    )
    p_repair.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the repair runs (or the selected repair run's DAG and node runs) as JSON",
    )

    p_incidents = action_subparsers.add_parser(
        "incidents",
        help="List a run's incidents with the Agent Watchdog's attempts and budget consumed",
    )
    p_incidents.add_argument("run_id", help="Id of the run to report on")
    p_incidents.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's incidents.list message verbatim",
    )

    p_usage = action_subparsers.add_parser(
        "usage",
        help="Print a run's per-invocation token ledger (tokens only, no cost)",
    )
    p_usage.add_argument("run_id", help="Id of the run to report on")
    p_usage.add_argument(
        "--node",
        dest="node",
        action="append",
        help="Only invocations of this node id (repeatable)",
    )
    p_usage.add_argument(
        "--model",
        dest="model",
        action="append",
        help="Only invocations served by this model (repeatable)",
    )
    p_usage.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's runs.usage message verbatim (the export)",
    )

    p_audit = action_subparsers.add_parser(
        "audit",
        help="List the audit verdicts recorded for a run",
    )
    p_audit.add_argument("run_id", help="Id of the audited run")
    p_audit.add_argument(
        "--scope",
        dest="scope",
        action="append",
        help="Only verdicts of this scope (repeatable)",
    )
    p_audit.add_argument(
        "--node",
        dest="node",
        action="append",
        help="Only verdicts of this node id or short id (repeatable)",
    )
    p_audit.add_argument(
        "--verdict",
        dest="verdict",
        action="append",
        help="Only verdicts of this kind: pass, finding, unauditable, cached (repeatable)",
    )
    p_audit.add_argument(
        "--all",
        dest="all_verdicts",
        action="store_true",
        help="Include pass and cached verdicts (default: findings and unauditable only)",
    )
    p_audit.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the run's raw audit block as JSON",
    )

    p_interactions = action_subparsers.add_parser(
        "interactions",
        help="Print the per-turn timeline of one node invocation",
    )
    p_interactions.add_argument("run_id", help="Id of the run to report on")
    p_interactions.add_argument("node_id", help="Id of the agent node")
    p_interactions.add_argument(
        "--attempt",
        dest="attempt",
        type=int,
        default=None,
        help="Attempt number (default: the node's latest attempt)",
    )
    p_interactions.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's runs.interactions message verbatim",
    )


def _add_worktrees_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``worktrees`` verb that lists worktrees held by an active run."""
    worktrees_parser = subparsers.add_parser(
        "worktrees",
        help="List the git worktrees currently held by an Artalized run",
    )
    worktrees_parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's worktrees.list message verbatim",
    )


def _add_project_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``project`` verb: ``add``, ``root``, ``pipelines``, ``list`` and ``tools``."""
    project_parser = subparsers.add_parser(
        "project",
        help="Register a git repository as an Artalized project, find its config root, or list them all",
    )
    project_actions = project_parser.add_subparsers(dest="project_action", required=True)
    add_parser = project_actions.add_parser(
        "add",
        help="Register the git repository containing PATH, leaving it untouched",
    )
    add_parser.add_argument(
        "path",
        nargs="?",
        default=".",
        help="Any path inside the repository to register (default: current directory)",
    )
    root_parser = project_actions.add_parser(
        "root",
        help="Print the config root of the registered project containing PATH",
    )
    root_parser.add_argument(
        "path",
        nargs="?",
        default=".",
        help="Any path inside the project's repository (default: current directory)",
    )
    root_parser.add_argument(
        "--json",
        action="store_true",
        help="Print one JSON object with config_root, workspace and source",
    )
    pipelines_parser = project_actions.add_parser(
        "pipelines",
        help="List the registrations of the project containing PATH with their registration state",
    )
    pipelines_parser.add_argument(
        "path",
        nargs="?",
        default=".",
        help="Any path inside the project's repository (default: current directory)",
    )
    pipelines_parser.add_argument(
        "--json",
        action="store_true",
        help="Print one JSON array of objects with name, pipeline_config, status and registration",
    )
    list_parser = project_actions.add_parser(
        "list",
        help="Print the name, id and workspace of every registered project",
    )
    list_parser.add_argument(
        "--json",
        action="store_true",
        help="Print one JSON array of objects with id, name and workspace",
    )
    _add_project_tools_subparser(project_actions)


def _add_project_tools_subparser(project_actions: argparse._SubParsersAction) -> None:
    """Wire ``project tools``: ``approve``, ``revoke`` and ``list`` of tool folders."""
    tools_parser = project_actions.add_parser(
        "tools",
        help="Approve tool folders in the home folder that the project's sandboxed steps can read and run",
    )
    tools_actions = tools_parser.add_subparsers(dest="tools_action", required=True)
    approve_parser = tools_actions.add_parser(
        "approve",
        help="Let every step of the project read these folders and run the tools in them",
    )
    revoke_parser = tools_actions.add_parser(
        "revoke",
        help="Withdraw approved folders, from the next step on; a folder may be gone from disk",
    )
    list_parser = tools_actions.add_parser(
        "list",
        help="Print the approved folders and mark each one that steps no longer get",
    )
    for folders_parser in (approve_parser, revoke_parser):
        folders_parser.add_argument("folders", nargs="+", metavar="FOLDER", help="A tool folder")
    for action_parser in (approve_parser, revoke_parser, list_parser):
        action_parser.add_argument(
            "--project",
            metavar="PATH",
            default=None,
            help="The project's workspace (default: the main checkout of the current directory)",
        )


def _add_skill_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``skill`` verb that generates the project's assistant skill (REQ-CLI-032)."""
    skill_parser = subparsers.add_parser(
        "skill",
        help="Generate the assistant skill that runs and steers this project's pipelines",
    )
    skill_actions = skill_parser.add_subparsers(dest="skill_action", required=True)
    generate_parser = skill_actions.add_parser(
        "generate",
        help="Write .claude/skills/artalized/SKILL.md from the project's pipeline catalog",
    )
    generate_parser.add_argument(
        "path",
        nargs="?",
        default=".",
        help="Any path inside the project's repository (default: current directory)",
    )


def _add_lines_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``lines`` verb that lists the project's lines of work."""
    lines_parser = subparsers.add_parser(
        "lines",
        help="List the project's lines of work with stage and state",
    )
    lines_parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's lines.list message verbatim",
    )


def _add_node_history_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``node-history`` verb (REQ-SERVER-039): executions of one node identity."""
    parser = subparsers.add_parser(
        "node-history",
        help=(
            "List every execution of a node identity, 'show <node_run_id>' for one, "
            "or --stats / --compare for aggregates over the filtered set"
        ),
    )
    parser.add_argument(
        "target",
        nargs="+",
        metavar="IDENTITY|show NODE_RUN_ID",
        help="Node identity <pack>:<pipeline>/<node_id>, or 'show <node_run_id>'",
    )
    parser.add_argument("--status", help="Only executions with this status")
    parser.add_argument("--since", help="Only executions started at or after this timestamp")
    parser.add_argument("--until", help="Only executions started at or before this timestamp")
    parser.add_argument("--definition-hash", dest="definition_hash", help="Node definition hash")
    parser.add_argument("--pack-revision", dest="pack_revision", help="Pack revision")
    parser.add_argument("--model", help="Served model")
    parser.add_argument("--binding-profile", dest="binding_profile", help="Binding profile")
    parser.add_argument("--run", help="Only executions of this run id")
    parser.add_argument("--depth", type=int, help="Sub-run depth")
    parser.add_argument("--min-duration", dest="min_duration", type=float, help="Seconds")
    parser.add_argument("--max-duration", dest="max_duration", type=float, help="Seconds")
    parser.add_argument("--min-tokens", dest="min_tokens", type=int, help="Total tokens")
    parser.add_argument("--max-tokens", dest="max_tokens", type=int, help="Total tokens")
    parser.add_argument("--limit", type=int, help="Page size (server default 50, max 200)")
    parser.add_argument("--cursor", help="Resume from a previous page's next cursor")
    parser.add_argument(
        "--include-replays",
        dest="include_replays",
        action="store_const",
        const=True,
        default=None,
        help="Include replay runs (REQ-PIPELINE-108), which the listing and analytics leave out",
    )
    parser.add_argument(
        "--stats",
        action="store_true",
        help="Print aggregates (failure rate, duration, tokens, cost) over the filtered set",
    )
    parser.add_argument(
        "--compare",
        nargs=2,
        metavar=("HASH_A", "HASH_B"),
        help="Compare two definition hashes (full or prefix) side by side",
    )
    parser.add_argument(
        "--min-sample",
        dest="min_sample",
        type=int,
        help="Minimum executions per side before --compare reports a delta",
    )
    parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's message verbatim",
    )


def _add_replay_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``replay`` verb (REQ-PIPELINE-108): replay one recorded node execution."""
    parser = subparsers.add_parser(
        "replay",
        help=(
            "Replay a recorded node execution against the installed definition and an optional "
            "patch, or 'show <comparison_id>' for a stored comparison"
        ),
    )
    parser.add_argument(
        "target",
        nargs="+",
        metavar="NODE_RUN_ID|show COMPARISON_ID",
        help="The node_run_id to replay, or 'show <comparison_id>'",
    )
    parser.add_argument(
        "--samples",
        type=int,
        help="Samples per side (the server applies its default and rejects values above its maximum)",
    )
    parser.add_argument(
        "--patch-prompt",
        dest="patch_prompt",
        metavar="FILE",
        help="Replace the node's inline prompt with the contents of FILE (side B)",
    )
    parser.add_argument(
        "--patch-asset",
        dest="patch_asset",
        action="append",
        metavar="PATH=FILE",
        help="Replace the pack-relative asset PATH with the contents of FILE (repeatable)",
    )
    parser.add_argument(
        "--wait",
        action="store_true",
        help="Block until the replay run ends, then print the comparison",
    )
    parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's message verbatim",
    )


def _add_pipeline_audit_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``pipeline-audit`` verb (REQ-PIPELINE-151): one audit of a pipeline's recent runs."""
    parser = subparsers.add_parser(
        "pipeline-audit",
        help="Audit the recent runs of one definition: trends, inconsistencies, suspects",
    )
    parser.add_argument("pipeline", help="Pipeline name, alias or <pack>:<pipeline> reference")
    parser.add_argument(
        "--last",
        dest="last",
        type=int,
        help="Audit the newest N terminal runs (default 20 unless --since/--until is given)",
    )
    parser.add_argument("--since", help="Only runs started at or after this timestamp")
    parser.add_argument("--until", help="Only runs started at or before this timestamp")
    parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        help="Print the server's message verbatim",
    )


def _add_deep_audit_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``deep-audit`` verb (REQ-PIPELINE-152): plan, approve and show a deep audit."""
    parser = subparsers.add_parser(
        "deep-audit",
        help="Have an auditor model judge chosen nodes of a pipeline, after you approve the plan",
    )
    actions = parser.add_subparsers(dest="deep_audit_action", required=True)

    plan = actions.add_parser(
        "plan", help="Build a plan from recorded history (no model is called) and print it"
    )
    plan.add_argument("pipeline", help="Pipeline name, alias or <pack>:<pipeline> reference")
    plan.add_argument(
        "--node",
        action="append",
        metavar="ID",
        help="Node identity to judge (repeatable); or use --suspects",
    )
    plan.add_argument(
        "--suspects",
        action="store_true",
        help="Judge the ranked suspects of the pipeline audit",
    )
    plan.add_argument(
        "--rejudge",
        action="append",
        metavar="ID",
        help="Plan a node again whose current definition already has a verdict (repeatable)",
    )
    plan.add_argument(
        "--last-runs",
        dest="last_runs",
        type=int,
        help="Consider the newest N terminal runs",
    )
    plan.add_argument(
        "--json", dest="json", action="store_true", help="Print the server's message verbatim"
    )

    approve = actions.add_parser("approve", help="Approve a stored plan; this spends tokens")
    approve.add_argument("plan_id", help="Plan id printed by 'deep-audit plan'")
    approve.add_argument(
        "--drop", action="append", metavar="ID", help="Node identity to leave out (repeatable)"
    )
    approve.add_argument(
        "--cap",
        type=int,
        metavar="TOKENS",
        help="Spending cap in measured tokens; can only lower the plan's estimate",
    )

    show = actions.add_parser("show", help="Show a stored plan, its costs and verdicts")
    show.add_argument("plan_id", help="Plan id printed by 'deep-audit plan'")
    show.add_argument(
        "--json", dest="json", action="store_true", help="Print the server's message verbatim"
    )


def _add_audit_patch_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``audit-patch`` verb (REQ-PIPELINE-109): patch deep-audit findings and prove them."""
    parser = subparsers.add_parser(
        "audit-patch",
        help="Patch findings of a deep audit and prove each patch by replay, after you approve",
    )
    actions = parser.add_subparsers(dest="audit_patch_action", required=True)

    plan = actions.add_parser(
        "plan", help="Build a patch plan for chosen findings (no model is called) and print it"
    )
    plan.add_argument("deep_audit_id", help="Plan id printed by 'deep-audit plan'")
    plan.add_argument(
        "--finding",
        action="append",
        required=True,
        metavar="ID",
        help="Verdict id printed by 'deep-audit show' (repeatable)",
    )

    approve = actions.add_parser("approve", help="Approve a stored plan; this spends tokens")
    approve.add_argument("plan_id", help="Plan id printed by 'audit-patch plan'")
    approve.add_argument(
        "--drop", action="append", metavar="ID", help="Verdict id to leave out (repeatable)"
    )
    approve.add_argument(
        "--cap",
        type=int,
        metavar="TOKENS",
        help="Spending cap in tokens; can only lower the plan's estimate",
    )

    show = actions.add_parser("show", help="Show a stored plan, its patches and what they cost")
    show.add_argument("plan_id", help="Plan id printed by 'audit-patch plan'")

    listing = actions.add_parser(
        "list", help="List patches with their replay evidence, metrics and merge commit"
    )
    source = listing.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--deep-audit", dest="deep_audit", metavar="ID", help="The patches of one deep audit"
    )
    source.add_argument(
        "--run", dest="run", metavar="ID", help="The patches of findings that rest on this run"
    )

    for action in (plan, show, listing):
        action.add_argument(
            "--json", dest="json", action="store_true", help="Print the server's message verbatim"
        )


def _add_doctor_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``doctor`` admin verb into the top-level parser.

    ``artalized doctor`` runs a fixed set of diagnostic checks (server reachability,
    resolved-URL-vs-actual-port match, ``.artalized`` deployment state, declared-vs-
    installed packs, platform pack-source resolution, anonymous-project ignore state) and
    takes two optional flags: ``--artalized-root``, naming the explicit pack-source layer,
    and ``--fix``, which repairs only the ``project-ignore-mode`` exclude entry — human-readable text
    output only; ``--json`` is explicitly out of scope. Registered as a top-level sibling of
    ``server``/``workspace``/``config``/``audit`` (not nested under any of them) since
    the check spans concerns none of those groups individually own.
    """
    doctor_parser = subparsers.add_parser(
        "doctor",
        help="Diagnose the dev environment: server, deployment, and pack state",
    )
    doctor_parser.add_argument(
        "--artalized-root",
        type=Path,
        default=None,
        help="Artalized checkout to use as the explicit pack-source layer",
    )
    doctor_parser.add_argument(
        "--fix",
        action="store_true",
        help="Repair the project-ignore-mode check only: restore a missing "
        ".artalized/ exclude entry for local-exclude projects",
    )


def _add_pair_subparser(subparsers: argparse._SubParsersAction) -> None:
    """Wire the ``pair`` verb: render a QR of the server address for a phone."""
    pair_parser = subparsers.add_parser(
        "pair",
        help=(
            "Render a QR code of the server address for pairing a phone "
            "(address only, no credentials)"
        ),
    )
    pair_parser.add_argument(
        "--url",
        default=None,
        metavar="URL",
        help="Address to encode instead of the resolved server URL (LAN or tunnel)",
    )


_RECOMMENDED_CONFLICT = "--recommended cannot be combined with --choice or --message"


class _ExclusiveWithRecommended(argparse.Action):
    """Store the value of ``--choice``/``--message``, refusing it once ``--recommended`` is given."""

    def __call__(self, parser, namespace, values, option_string=None):  # noqa: ANN001
        if getattr(namespace, "recommended", False):
            parser.error(_RECOMMENDED_CONFLICT)
        setattr(namespace, self.dest, values)


class _RecommendedFlag(argparse.Action):
    """Set ``--recommended``, refusing it when ``--choice`` or ``--message`` was already given."""

    def __call__(self, parser, namespace, values, option_string=None):  # noqa: ANN001
        if getattr(namespace, "choice", None) is not None or (
            getattr(namespace, "message", None) is not None
        ):
            parser.error(_RECOMMENDED_CONFLICT)
        setattr(namespace, self.dest, True)


def build_arg_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser.

    The banner is placed in ``description`` so it appears at the top of
    ``--help`` output (AC-005). The ``allowlist``, ``server``, and ``run``
    admin subcommands are wired here; future admin verbs attach the same way.
    No project, brainstorm, or HITL-review subcommands are defined here.
    """
    parser = argparse.ArgumentParser(
        prog="artalized",
        description=BANNER,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {_VERSION} {RELEASE_STAGE} ({_BUILD_COMMIT})",
    )
    parser.add_argument(
        "--registered",
        action="store_true",
        help=(
            "Address the registered background service (REQ-PLATFORM-044) instead of "
            "a workspace's own development server, even when one is discovered via "
            ".artalized/dev.json. Reads the registered service's published endpoint "
            "from ~/.artalized/registered-service.json."
        ),
    )
    parser.add_argument(
        "--workspace",
        dest="resolve_workspace",
        metavar="PATH",
        default=None,
        help=(
            "Resolve the server for this workspace instead of the current directory "
            "(explicit override; ARTALIZED_SERVER_URL still outranks it)."
        ),
    )
    subparsers = parser.add_subparsers(
        dest="command",
        title="commands",
    )
    _add_addon_subparser(subparsers)
    _add_pack_subparser(subparsers)
    _add_allowlist_subparser(subparsers)
    _add_people_subparser(subparsers)
    _add_workspace_subparser(subparsers)
    _add_server_subparser(subparsers)
    _add_config_subparser(subparsers)
    _add_audit_subparser(subparsers)
    _add_run_subparser(subparsers)
    _add_runs_subparser(subparsers)
    _add_worktrees_subparser(subparsers)
    _add_project_subparser(subparsers)
    _add_skill_subparser(subparsers)
    _add_lines_subparser(subparsers)
    _add_node_history_subparser(subparsers)
    _add_replay_subparser(subparsers)
    _add_pipeline_audit_subparser(subparsers)
    _add_deep_audit_subparser(subparsers)
    _add_audit_patch_subparser(subparsers)
    _add_doctor_subparser(subparsers)
    _add_pair_subparser(subparsers)
    return parser


def _is_service_registration_action(args: argparse.Namespace) -> bool:
    return getattr(args, "command", None) == "server" and getattr(args, "action", None) in {
        "install",
        "uninstall",
        "status",
        "logs",
        "registered-service",
        "start-upgrade",
    }


def _runs_without_server_endpoint(args: argparse.Namespace) -> bool:
    """Whether the command must run, and report, when no server endpoint resolves.

    ``artalized doctor`` diagnoses a machine that may have no server at all, so it reports
    the unreachable server as one failed check instead of refusing to start.
    """
    return _is_service_registration_action(args) or getattr(args, "command", None) == "doctor"


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0
    if getattr(args, "command", None) == "pair" and args.url:
        # An explicit address needs no workspace or server endpoint.
        from .commands import pair as pair_command

        return pair_command.run(args, None)
    if args.command == "project" and args.project_action == "tools":
        # Approvals are a file on this machine; a configured server may be on another one.
        from .commands import project_tools as project_tools_command

        return project_tools_command.run(args)
    try:
        explicit_workspace = getattr(args, "resolve_workspace", None)
        resolution_options: dict = {"force_registered": bool(getattr(args, "registered", False))}
        if explicit_workspace:
            resolution_options["start"] = Path(explicit_workspace).expanduser()
        config = load_config(**resolution_options)
    except NoServerEndpointResolvedError as exc:
        if getattr(args, "command", None) == "project" and args.project_action in {
            "root",
            "list",
            "pipelines",
        }:
            from .commands import project as project_command

            return project_command.report_without_endpoint(args, str(exc), stderr=sys.stderr)
        if args.command == "server" and args.action == "restart":
            from .commands import server as server_command

            exit_code = server_command.restart_without_endpoint()
            if exit_code is not None:
                return exit_code
        # Registering, removing or inspecting the OS service never connects to a server,
        # and installing happens before any server has ever started. Doctor reports the
        # missing server as a failed check next to the checks that need none.
        if not _runs_without_server_endpoint(args):
            print(f"error[{exc.code}]: {exc}", file=sys.stderr)
            return 2
        config = Config()
    except UserConfigError as exc:
        print(
            f"error[{exc.code}]: {exc}",
            file=sys.stderr,
        )
        return 2

    command = getattr(args, "command", None)
    if command == "addon":
        # Imported here so the other commands and ``--help`` do not pay the
        # cost of loading the asyncio-based subcommand handler.
        from .commands import addon as addon_command

        return addon_command.run(args, config)

    if command == "pack":
        # Imported here so the other commands and ``--help`` do not pay the
        # cost of loading the asyncio-based subcommand handler.
        from .commands import pack as pack_command

        return pack_command.run(args, config)

    if command == "allowlist":
        # Imported here so the other commands and ``--help`` do not pay the
        # cost of loading the asyncio-based subcommand handler.
        from .commands import allowlist as allowlist_command

        return allowlist_command.run(args, config)

    if command == "people":
        from .commands import people as people_command

        return people_command.run(args, config)

    if command == "workspace":
        from .commands import workspace as workspace_command

        return workspace_command.run(args, config)

    if command == "server":
        from .commands import server as server_command

        return server_command.run(args, config)

    if command == "config":
        from .commands import config as config_command

        return config_command.run(args, config)

    if command == "audit":
        from .commands import audit as audit_command

        return audit_command.run(args, config)

    if command == "run":
        from .commands import run as run_command

        return run_command.run(args, config)

    if command == "runs":
        from .commands import runs as runs_command

        return runs_command.run(args, config)

    if command == "worktrees":
        from .commands import worktrees as worktrees_command

        return worktrees_command.run(args, config)

    if command == "project":
        from .commands import project as project_command

        return project_command.run(args, config)

    if command == "skill":
        from .commands import skill as skill_command

        return skill_command.run(args, config)

    if command == "lines":
        from .commands import lines as lines_command

        return lines_command.run(args, config)

    if command == "node-history":
        from .commands import node_history as node_history_command

        return node_history_command.run(args, config)

    if command == "replay":
        from .commands import replay as replay_command

        return replay_command.run(args, config)

    if command == "pipeline-audit":
        from .commands import pipeline_audit as pipeline_audit_command

        return pipeline_audit_command.run(args, config)

    if command == "deep-audit":
        from .commands import deep_audit as deep_audit_command

        return deep_audit_command.run(args, config)

    if command == "audit-patch":
        from .commands import audit_patch as audit_patch_command

        return audit_patch_command.run(args, config)

    if command == "doctor":
        from .commands import doctor as doctor_command

        return doctor_command.run(args, config)

    if command == "pair":
        from .commands import pair as pair_command

        return pair_command.run(args, config)

    # Reached only when a subparser is registered without a handler above.
    print(f"error[unhandled_command]: no handler for command {command!r}", file=sys.stderr)
    return 2


def ai_main(argv: list[str] | None = None) -> int:
    """Entry point for the ``ai`` console-script — sugar for ``artalized run``.

    ``ai`` is the canonical terminal entrypoint (REQ-CLI-018 AC-001). It is a
    proper installed console-script, not a shell alias, so it is available in
    non-interactive shells, scripts, and CI. It prepends the ``run`` subcommand
    and delegates to the same dispatcher, so ``ai commit "extra wording"``
    triggers the ``commit`` pipeline/alias and forwards ``extra wording`` as its
    free-text input.
    """
    args = list(sys.argv[1:] if argv is None else argv)
    # `ai --version` reports the platform version like the other three commands instead of
    # reaching `run` as a pipeline name (REQ-PLATFORM-071 AC-002).
    if args == ["--version"]:
        return main(args)
    return main(["run", *args])


if __name__ == "__main__":
    sys.exit(main())

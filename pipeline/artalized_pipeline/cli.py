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
import json
import os
import shlex
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from artalized_pipeline.capability_invoke import (
    DEFAULT_HANDLER_TIMEOUT_SECONDS,
    CapabilityInvocationError,
    invoke_capability,
)
from artalized_pipeline.config_root import bind_config_root, config_root, register_workspace
from artalized_pipeline.deploy import (
    ARTALIZED_VERSION,
    BREAKING_UPDATE_OPT_IN_FLAG,
    DeploymentError,
    DeploymentOutcome,
    FirstPartyPruneReport,
    deploy_selected,
    parse_pack_version,
    prune_first_party_installs,
    read_pack_version,
)
from artalized_pipeline.efficiency_check import (
    EfficiencyCheckError,
    check_pipeline_file,
    has_error,
    render_json,
    render_json_line,
    render_text,
)
from artalized_pipeline.ended_agent_calls import (
    engine_signal_cause,
    record_usage_of_live_agent_calls,
)
from artalized_pipeline.engine import (
    PipelineStartupError,
    issues_of,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.generated_pack_refusal import generated_pack_refusal
from artalized_pipeline.generated_pack_runs import GeneratedPackRunError, generated_packs_run_scope
from artalized_pipeline.generation_key import generation_key_scope
from artalized_pipeline.identity import (
    EntityNotFound,
    IdentityStore,
    InvalidStateTransition,
    RunFailureKind,
    RunStatus,
)
from artalized_pipeline.invocation_context import InvocationContext
from artalized_pipeline.memory_limit_verdict import check_memory_limit
from artalized_pipeline.pack_cache import clear_pack_cache, pack_cache_root
from artalized_pipeline.pack_capabilities import (
    DEFAULT_CAPABILITY_BINDING_PROFILE,
    CapabilityDeclarationError,
)
from artalized_pipeline.pack_contract_diff import ContractDiff
from artalized_pipeline.pack_dependencies import (
    DeclaredPack,
    DeclaredPackStatus,
    PackDeclarationState,
    PackDependencyError,
    classify_declared_packs,
    read_declared_packs,
)
from artalized_pipeline.pack_installs import (
    PackInstallIndexError,
    PackInstallRecord,
    install_index_path,
    read_pack_installs,
    write_pack_installs,
)
from artalized_pipeline.pack_resolution import (
    PackResolutionError,
    authored_pack_root,
    declared_pipeline_pack,
    describe_pipeline_reference_search,
    refuse_stale_pack_namespace,
    resolve_pack_address,
    resolve_pipeline_reference,
)
from artalized_pipeline.pack_sources import (
    ArtifactOrigin,
    PackFetchError,
    PackOriginError,
    declared_pack_statement,
    fetch_declared_packs,
    parse_origin,
    verify_declared_packs,
)
from artalized_pipeline.pack_vendoring import (
    PackVendoringError,
    diff_vendored_pack,
    reconcile_vendored_pack,
    vendor_pack,
)
from artalized_pipeline.platform_root import (
    PlatformRootError,
    resolve_platform_root,
    validate_pack_source,
)
from artalized_pipeline.publisher_signing import (
    PublisherVerificationError,
    TrustPolicy,
    TrustPolicyError,
    addon_statement,
    generate_keypair,
    load_trust_policy,
    pack_statement,
    sign_statement,
    verify,
)
from artalized_pipeline.python_prerequisite import check_python_prerequisite
from artalized_pipeline.review import render_human_readable, review_pipeline_tree
from artalized_pipeline.run_continuation import preserve_unfinished_run, run_ended_incomplete
from artalized_pipeline.run_launcher import RunLaunchError, create_test_run
from artalized_pipeline.runner import cleanup_run_home_dirs, run_scratch_root
from artalized_pipeline.sandbox import end_extension_processes_on_sigterm
from artalized_pipeline.sandbox_prerequisite import check_sandbox_prerequisite
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.stub_coverage import generate_and_write
from artalized_pipeline.stub_run import run_stubbed
from artalized_pipeline.workspace import deploy_workspace

_DEFAULT_STATE_DB = Path.home() / ".artalized" / "state.db"
# REQ-SERVER-016: identity-model writes (runs / node_runs / branches) target
# the same SQLite file the server reads from, so a CLI-driven run is visible
# to the server's run-state poll loop and to a future subprocess-invoked
# engine. The previous identity.db default kept the two halves disjoint.
_DEFAULT_IDENTITY_DB = _DEFAULT_STATE_DB


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="artalized-engine",
        description="Artalized pipeline execution engine",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"artalized-engine {ARTALIZED_VERSION}",
    )
    parser.add_argument(
        "--config-root",
        default=None,
        metavar="PATH",
        help="Project configuration root for the target workspace (default: <workspace>/.artalized)",
    )
    subparsers = parser.add_subparsers(dest="command", metavar="<command>")

    deploy_parser = subparsers.add_parser(
        "deploy",
        help="Initialize or update the .artalized/ folder in a target workspace",
    )
    deploy_parser.add_argument(
        "target",
        metavar="<target>",
        help="Path to the target workspace directory",
    )

    install_parser = subparsers.add_parser(
        "install-packs",
        help="Install one or more workflowpacks into an existing .artalized/ workspace",
    )
    install_parser.add_argument(
        "target",
        metavar="<target>",
        help="Path to the target workspace directory (must already contain .artalized/)",
    )
    install_parser.add_argument(
        "--artalized-root",
        required=False,
        default=None,
        help=(
            "Path to the Artalized repository root (contains packs/), naming "
            "the platform pack source this command resolves first-party packs "
            "against. Optional: when omitted, it is derived from the running "
            "engine installation. Pass it to treat a different checkout's packs "
            "as the platform's."
        ),
    )
    install_parser.add_argument(
        "--packs",
        required=False,
        default=None,
        help=(
            "Comma-separated list of third-party pack names to install, each "
            "declaring an origin in .artalized/dependencies.json. Naming a "
            "first-party pack is an error -- it resolves from the platform and "
            "needs no install. Naming a pack is also what applies an upgrade or "
            "a downgrade to it. When omitted, every declared pack that is not "
            "installed at all is installed, and every pack whose declaration "
            "pins different bytes than the workspace holds is reported rather "
            "than changed."
        ),
    )
    install_parser.add_argument(
        BREAKING_UPDATE_OPT_IN_FLAG,
        action="store_true",
        help=(
            "Install a pack whose update changes node contracts the workspace's "
            "pipelines resolve against -- a removed node, a removed or newly "
            "required output field, a narrowed output type, a changed input "
            "declaration, or a contract that changed into something unreadable. "
            "Without it such an update is refused before any byte is written. "
            "The opt-in applies only to the packs this invocation installs; "
            "every other pack in the workspace keeps the guard."
        ),
    )

    vendor_parser = subparsers.add_parser(
        "vendor-pack",
        help="Convert a fetched pack into a workspace-authored one (REQ-PLATFORM-037)",
    )
    vendor_parser.add_argument(
        "target",
        metavar="<target>",
        help="Path to the target workspace directory (must already contain .artalized/)",
    )
    vendor_parser.add_argument(
        "pack",
        metavar="<pack>",
        help=(
            "Name of the currently-fetched third-party pack to vendor. The pack "
            "moves from .artalized/packs-fetched/<pack>/ to .artalized/packs/<pack>/, "
            "its origin pin is dropped, and no later install touches it again."
        ),
    )

    diff_parser = subparsers.add_parser(
        "pack-diff",
        help="Show a vendored pack's divergence from its pristine fork point (REQ-PLATFORM-037)",
    )
    diff_parser.add_argument(
        "target",
        metavar="<target>",
        help="Path to the target workspace directory",
    )
    diff_parser.add_argument(
        "pack",
        metavar="<pack>",
        help="Name of the vendored pack to diff.",
    )

    update_parser = subparsers.add_parser(
        "pack-vendor-update",
        help=("Reconcile a vendored pack against a refreshed origin fetch (REQ-PLATFORM-037)"),
    )
    update_parser.add_argument(
        "target",
        metavar="<target>",
        help="Path to the target workspace directory",
    )
    update_parser.add_argument(
        "pack",
        metavar="<pack>",
        help=(
            "Name of the vendored pack to reconcile. Its current origin is read "
            "from .artalized/dependencies.json -- declare the pack there with the "
            "refreshed origin/sha256 or git/ref before running this."
        ),
    )

    subparsers.add_parser(
        "pack-cache-path",
        help=("Print the shared pack fetch cache's resolved location (REQ-PLATFORM-040)"),
    )

    subparsers.add_parser(
        "pack-cache-clear",
        help=(
            "Delete the entire shared pack fetch cache -- safe at any time, "
            "every workspace keeps its own installed copy of every pack it "
            "uses (REQ-PLATFORM-040)"
        ),
    )

    check_sandbox_parser = subparsers.add_parser(
        "check-sandbox",
        help=(
            "Check that the extension sandbox (bubblewrap + user namespaces) is usable on "
            "this host and print the distribution-specific remedy when it is not"
        ),
    )
    check_sandbox_parser.add_argument(
        "--warn-only",
        action="store_true",
        help="Report an unusable sandbox as a warning and exit 0",
    )

    keygen_parser = subparsers.add_parser(
        "publisher-keygen",
        help=(
            "Generate an Ed25519 publisher keypair for signing pack declarations "
            "and add-on manifests (REQ-SECURITY-005)"
        ),
    )
    keygen_parser.add_argument(
        "--out",
        required=True,
        metavar="<path>",
        help="Path to write the new private key (base64, mode 0600). Refused if it already exists.",
    )

    sign_pack_parser = subparsers.add_parser(
        "sign-pack",
        help="Sign a pack declaration with a publisher private key (REQ-SECURITY-005)",
    )
    sign_pack_parser.add_argument(
        "--key",
        required=True,
        metavar="<path>",
        help="Path to the publisher's private key file, as written by publisher-keygen.",
    )
    sign_pack_parser.add_argument(
        "--publisher",
        required=True,
        metavar="<id>",
        help="Publisher id the signature is attributed to.",
    )
    sign_pack_parser.add_argument(
        "--name",
        required=True,
        metavar="<pack>",
        help="Declared pack name.",
    )
    sign_pack_parser.add_argument(
        "--workspace",
        default=".",
        metavar="<dir>",
        help=(
            "Workspace whose generating extensions are checked: a pack an extension generates "
            "is refused, since its permanent home is the generator input (default: .)."
        ),
    )
    sign_pack_parser.add_argument("--origin", metavar="<url>", help="Artifact origin URL.")
    sign_pack_parser.add_argument("--sha256", metavar="<hex>", help="Artifact digest.")
    sign_pack_parser.add_argument("--git", metavar="<url>", help="Git origin repository URL.")
    sign_pack_parser.add_argument("--ref", metavar="<sha>", help="Git origin commit SHA.")

    sign_addon_parser = subparsers.add_parser(
        "sign-addon",
        help="Sign an add-on manifest with a publisher private key (REQ-SECURITY-005)",
    )
    sign_addon_parser.add_argument(
        "--key",
        required=True,
        metavar="<path>",
        help="Path to the publisher's private key file, as written by publisher-keygen.",
    )
    sign_addon_parser.add_argument(
        "--publisher",
        required=True,
        metavar="<id>",
        help="Publisher id the signature is attributed to.",
    )
    sign_addon_parser.add_argument(
        "--manifest",
        required=True,
        metavar="<in.json>",
        help="Path to the add-on manifest to sign.",
    )
    sign_addon_parser.add_argument(
        "--out",
        metavar="<out.json>",
        help="Path to write the signed manifest. Prints to stdout when omitted.",
    )

    run_parser = subparsers.add_parser(
        "run",
        # No `help=`: argparse lists a subparser in the command table only when
        # `help` is passed (even argparse.SUPPRESS prints "==SUPPRESS==").
        description=(
            "The server's internal worker (REQ-CLI-027): executes the DAG of a run whose "
            "row the server already created, so --run-id is required. Start pipelines "
            "with `artalized run <pipeline>` or from the Artalized UI."
        ),
    )
    run_parser.add_argument(
        "pipeline",
        metavar="<pipeline>",
        help="Path to the pipeline YAML config file",
    )
    run_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        help=(
            "Path to the workspace root (default: directory containing the pipeline YAML). "
            "Must contain an initialised .artalized/ folder."
        ),
    )
    run_parser.add_argument(
        "--db",
        metavar="<db>",
        help=f"Path to the identity SQLite database (default: {_DEFAULT_IDENTITY_DB})",
    )
    run_parser.add_argument(
        "--run-id",
        metavar="<run-id>",
        default=None,
        help=(
            "Run id of the run the server created for this worker (required). The run "
            "row must already exist in the identity DB and be in `running` status."
        ),
    )
    run_parser.add_argument(
        "--binding-profile",
        metavar="<profile>",
        default=None,
        help=(
            "Override the pipeline-level binding_profile for this run. "
            "Selects which binding YAML resolves executables for agent/workflow nodes."
        ),
    )
    run_parser.add_argument(
        "--exec-cwd",
        metavar="<dir>",
        default=None,
        help=(
            "Directory each node executes in (the caller's invocation worktree). "
            "The pipeline definition still resolves from --workspace; only the "
            "node subprocess CWD is overridden. Defaults to --workspace. On a "
            "resumed run (--run-id) it is read back from the run's persisted "
            "invocation context when omitted."
        ),
    )
    run_parser.add_argument(
        "--input",
        metavar="<name>=<value>",
        action="append",
        default=None,
        dest="inputs",
        help=(
            "A pipeline input override as name=value; repeatable. Passed through "
            "as run_pipeline's initial_inputs, so it resolves ${pipeline.<name>} "
            "for a headless run regardless of the --run-id/direct-activation path."
        ),
    )
    run_parser.add_argument(
        "--config",
        metavar="<setting>=<value>",
        action="append",
        default=None,
        dest="config_overrides",
        help=(
            "A trigger-time configuration override as setting=value; repeatable. "
            "Passed through as run_pipeline's config_overrides, so it shadows the "
            "pipeline's <pipeline>.config.json default for ${config.<setting>} and "
            "config-gated nodes; a setting the pipeline does not declare is refused."
        ),
    )

    run_parser.add_argument(
        "--pack",
        metavar="<pack>",
        default=None,
        help=(
            "Run the pipeline file under this pack's identity when the file sits outside "
            "the pack (an improver variant): the pack's binding profiles, contracts and "
            "$ARTALIZED_PACK_ROOT resolve for it. Bare pack directory name."
        ),
    )
    run_parser.add_argument(
        "--pack-pipeline-id",
        metavar="<id>",
        default=None,
        help=(
            "With --pack: the pipeline id the pack ships that this file stands in for, when "
            "its own pipeline.id differs (an improver harness). Default: the file's pipeline.id."
        ),
    )

    replay_parser = subparsers.add_parser(
        "replay",
        # No `help=`: the server spawns this worker, so it stays out of the command table.
        description=(
            "The server's internal replay worker (REQ-PIPELINE-108): re-runs one recorded node "
            "execution, original or patched, for a replay run and comparison the server already "
            "created. The engine never runs a pipeline without the server. Start a replay with "
            "`artalized replay` or from the Artalized UI."
        ),
    )
    replay_parser.add_argument("--pipeline", required=True, metavar="<pipeline>")
    replay_parser.add_argument("--workspace", required=True, metavar="<workspace>")
    replay_parser.add_argument("--db", required=True, metavar="<db>")
    replay_parser.add_argument("--replay-run-id", required=True, metavar="<run-id>")
    replay_parser.add_argument("--source-node-run-id", required=True, metavar="<node-run-id>")
    replay_parser.add_argument("--samples", required=True, type=int, metavar="<n>")
    replay_parser.add_argument("--patch-blob", default=None, metavar="<ref>")
    replay_parser.add_argument("--definition-hash-b", default=None, metavar="<hash>")
    replay_parser.add_argument("--pack", default=None, metavar="<pack>")

    create_test_run_parser = subparsers.add_parser(
        "create-test-run",
        # No `help=`: omitted so the subparser stays out of the command table.
        description=(
            "Internal test tooling (REQ-CLI-027): create a run row for a pipeline "
            "and print its run id, for stdlib-only callers that cannot import "
            "artalized_pipeline. Real runs go through `artalized run` or the UI."
        ),
    )
    create_test_run_parser.add_argument("pipeline", metavar="<pipeline>")
    create_test_run_parser.add_argument("--workspace", metavar="<workspace>", default=None)
    create_test_run_parser.add_argument("--db", metavar="<db>", default=None)
    create_test_run_parser.add_argument(
        "--input", metavar="<name>=<value>", action="append", default=None, dest="inputs"
    )
    create_test_run_parser.add_argument(
        "--config",
        metavar="<setting>=<value>",
        action="append",
        default=None,
        dest="config_overrides",
    )
    create_test_run_parser.add_argument(
        "--binding-profile",
        metavar="<profile>",
        default=None,
        dest="binding_profile",
        help="Binding profile the run's worker will use; startup validation applies it.",
    )

    review_parser = subparsers.add_parser(
        "review",
        help="Run on-demand validation of a pipeline tree (REQ-PIPELINE-013)",
    )
    review_parser.add_argument(
        "pipeline",
        metavar="<pipeline>",
        help="Path to the pipeline YAML config file",
    )
    review_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        help=(
            "Path to the workspace root (default: directory containing the pipeline YAML). "
            "Must contain an initialised .artalized/ folder."
        ),
    )
    review_parser.add_argument(
        "--format",
        metavar="<format>",
        choices=("human", "json"),
        default="human",
        help="Report rendering format (default: human; use 'json' for canonical structured output)",
    )

    resolve_parser = subparsers.add_parser(
        "resolve-pipeline",
        help=(
            "Print the YAML path a pipeline reference resolves to across every "
            "pack layer, exiting non-zero when it resolves nowhere"
        ),
    )
    resolve_parser.add_argument(
        "reference",
        metavar="<reference>",
        help="Bare (<id>) or pack-qualified (<pack>:<id>) pipeline reference",
    )
    resolve_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        default=".",
        help="Path to the workspace root (default: current directory)",
    )

    stub_run_parser = subparsers.add_parser(
        "stub-run",
        help=(
            "Drive a stubbed run: real node dispatch with every node body "
            "replaced by its declared outputs, once per enumerated path "
            "(REQ-PIPELINE-071)"
        ),
    )
    stub_run_parser.add_argument(
        "pipeline",
        metavar="<pipeline>",
        help="Path to the pipeline YAML config file",
    )
    stub_run_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        help=(
            "Path to the workspace root (default: directory containing the pipeline YAML). "
            "Must contain an initialised .artalized/ folder."
        ),
    )
    stub_run_parser.add_argument(
        "--binding-profile",
        metavar="<profile>",
        default=None,
        help=(
            "Structural binding profile for this stubbed run (independent of "
            "which profile a real run would use). Agent nodes still resolve "
            'against the pipeline\'s own "mock" profile when one exists, '
            "regardless of this value."
        ),
    )
    stub_run_parser.add_argument(
        "--format",
        metavar="<format>",
        choices=("human", "json"),
        default="human",
        help="Report rendering format (default: human; use 'json' for canonical structured output)",
    )

    exercise_parser = subparsers.add_parser(
        "exercise",
        help="List or run a pipeline's named exercises (REQ-PLATFORM-060)",
    )
    exercise_subparsers = exercise_parser.add_subparsers(dest="exercise_command")
    for exercise_verb, verb_help in (
        ("list", "List the exercises a pipeline declares"),
        ("run", "Run one exercise (or --all) and assert its branch and checks"),
    ):
        verb_parser = exercise_subparsers.add_parser(exercise_verb, help=verb_help)
        verb_parser.add_argument("pipeline", metavar="<pipeline>", help="Pipeline YAML path")
        if exercise_verb == "run":
            verb_parser.add_argument(
                "name", metavar="<name>", nargs="?", default=None, help="Exercise name"
            )
            verb_parser.add_argument("--all", action="store_true", help="Run every exercise")
            verb_parser.add_argument(
                "--binding-profile",
                metavar="<profile>",
                default=None,
                choices=("mock", "default"),
                help="Binding profile (default: the pipeline's own declared profile)",
            )
            verb_parser.add_argument(
                "--keep-workspace",
                action="store_true",
                help="Keep the scratch workspace after a passing run",
            )
            verb_parser.add_argument(
                "--scratch-root",
                metavar="<dir>",
                default=None,
                help="Directory to create the run's scratch workspace in "
                "(default: <workspace>/.temp/exercises)",
            )
            verb_parser.add_argument(
                "--no-assert",
                action="store_true",
                help="Run the exercise and report its outcome without asserting its "
                "branch or checks (measurement callers evaluate the run themselves)",
            )
            verb_parser.add_argument(
                "--overlay",
                metavar="<dir>",
                action="append",
                default=[],
                help="Copy <dir> into the scratch workspace root under its own name (repeatable)",
            )
            verb_parser.add_argument(
                "--unsigned-commits",
                action="store_true",
                help="Turn commit signing off in the scratch working repo",
            )
            verb_parser.add_argument(
                "--prepare",
                metavar="<command>",
                action="append",
                default=[],
                help="Run <command> (an executable and optional arguments) once with the scratch "
                "working repo path appended as its last argument, after the snapshot, overlays "
                "and installed content are in place and before the baseline is taken; the "
                "exercise name and pipeline path are exported as ARTALIZED_EXERCISE and "
                "ARTALIZED_EXERCISE_PIPELINE; a non-zero exit fails the run (repeatable, in order)",
            )
        verb_parser.add_argument(
            "--pack",
            metavar="<pack>",
            default=None,
            help="Run the pipeline file under this pack's identity when the file sits "
            "outside the pack (an improver variant); bare pack directory name",
        )
        verb_parser.add_argument(
            "--pack-pipeline-id",
            metavar="<id>",
            default=None,
            help="With --pack: the pipeline id the pack ships that this file stands in for, "
            "when its own pipeline.id differs (an improver harness)",
        )
        verb_parser.add_argument(
            "--workspace", metavar="<workspace>", help="Workspace root (default: pipeline dir)"
        )
        verb_parser.add_argument(
            "--format", metavar="<format>", choices=("text", "json"), default="text"
        )

    stub_coverage_parser = subparsers.add_parser(
        "stub-coverage-generate",
        help=(
            "Generate or reconcile a pipeline's <pipeline>.stub-coverage.json "
            "artifact from the pipeline alone (no execution) (REQ-PIPELINE-071)"
        ),
    )
    stub_coverage_parser.add_argument(
        "pipeline",
        metavar="<pipeline>",
        help="Path to the pipeline YAML config file",
    )
    stub_coverage_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        help=(
            "Path to the workspace root (default: directory containing the pipeline YAML). "
            "Must contain an initialised .artalized/ folder."
        ),
    )
    stub_coverage_parser.add_argument(
        "--binding-profile",
        metavar="<profile>",
        default=None,
        help="Structural binding profile the path set is derived under.",
    )
    stub_coverage_parser.add_argument(
        "--format",
        metavar="<format>",
        choices=("human", "json"),
        default="human",
        help="Report rendering format (default: human; use 'json' for canonical structured output)",
    )
    stub_coverage_parser.add_argument(
        "--output",
        metavar="<path>",
        default=None,
        help=(
            "Path to write the coverage artifact to (default: beside the "
            "pipeline YAML, as <pipeline>.stub-coverage.json)"
        ),
    )

    efficiency_parser = subparsers.add_parser(
        "check-efficiency",
        help=(
            "Check a pipeline definition against the computable rules of the pipeline "
            "authoring handbook, with no AI call (REQ-PIPELINE-114)"
        ),
    )
    efficiency_parser.add_argument(
        "pipeline",
        metavar="<pipeline>",
        help="Path to the pipeline YAML config file",
    )
    efficiency_parser.add_argument(
        "--contracts-root",
        metavar="<path>",
        default=None,
        help=(
            "Directory holding contracts/<name>.json or nodes/<name>/contract.json "
            "(default: the pack directory the pipeline sits in)"
        ),
    )
    efficiency_parser.add_argument(
        "--format",
        metavar="<format>",
        choices=("text", "json", "json-line"),
        default="text",
        help=(
            "Output format (default: text; 'json' is the indented machine form, "
            "'json-line' the same list on one line for a script node's stdout channel)"
        ),
    )

    capability_parser = subparsers.add_parser(
        "capability-invoke",
        help="Invoke a pack-declared client-facing capability handler out of band",
    )
    capability_parser.add_argument(
        "pack",
        metavar="<pack>",
        help="Name of the installed pack declaring the capability",
    )
    capability_parser.add_argument(
        "capability",
        metavar="<capability>",
        help="Name of the capability to invoke",
    )
    capability_parser.add_argument(
        "--workspace",
        metavar="<workspace>",
        required=True,
        help="Path to the workspace root the pack is installed in",
    )
    capability_parser.add_argument(
        "--params",
        metavar="<json>",
        help=(
            "Request parameters as a JSON object, delivered to the handler on stdin "
            "(default: an empty object)"
        ),
    )
    capability_parser.add_argument(
        "--binding-profile",
        metavar="<profile>",
        default=DEFAULT_CAPABILITY_BINDING_PROFILE,
        help=(
            "Binding profile an agent-backed handler resolves under "
            f"(default: {DEFAULT_CAPABILITY_BINDING_PROFILE})"
        ),
    )
    capability_parser.add_argument(
        "--timeout",
        metavar="<seconds>",
        type=int,
        default=DEFAULT_HANDLER_TIMEOUT_SECONDS,
        help=(
            "Wall-clock budget for one handler invocation "
            f"(default: {DEFAULT_HANDLER_TIMEOUT_SECONDS})"
        ),
    )
    incidents_parser = subparsers.add_parser(
        "incidents",
        help="List recorded incidents and their resolved state",
    )
    incidents_parser.add_argument(
        "--db",
        metavar="<db>",
        help=f"Path to the state SQLite database (default: {_DEFAULT_STATE_DB})",
    )
    incidents_parser.add_argument(
        "--run-id",
        metavar="<run-id>",
        default=None,
        help="Only incidents recorded for this run",
    )
    incidents_parser.add_argument(
        "--pipeline-id",
        metavar="<pipeline-id>",
        default=None,
        help="Only incidents recorded for this pipeline",
    )
    resolved_group = incidents_parser.add_mutually_exclusive_group()
    resolved_group.add_argument(
        "--resolved",
        action="store_true",
        help="Only incidents already marked resolved",
    )
    resolved_group.add_argument(
        "--unresolved",
        action="store_true",
        help="Only incidents not yet resolved",
    )
    incidents_parser.add_argument(
        "--format",
        metavar="<format>",
        choices=("human", "json"),
        default="human",
        help="Output format (default: human; use 'json' for structured output)",
    )

    return parser


def _command_workspace(args: argparse.Namespace) -> Path | None:
    workspace = getattr(args, "target", None) or getattr(args, "workspace", None)
    return Path(workspace).resolve() if workspace else None


def _register_command_workspace(args: argparse.Namespace) -> None:
    """Register the subcommand's workspace so a linked worktree of it resolves to its root.

    The registration holds whether the root is bound or the default.
    """
    workspace = _command_workspace(args)
    if workspace is not None:
        register_workspace(workspace)


def _bind_global_config_root(args: argparse.Namespace) -> None:
    """Bind --config-root against the subcommand's workspace before dispatch."""
    workspace = _command_workspace(args)
    if workspace is not None and args.config_root:
        bind_config_root(workspace, args.config_root)


def main() -> None:
    parser = _build_parser()
    args = parser.parse_args()
    _register_command_workspace(args)
    _bind_global_config_root(args)

    if args.command == "deploy":
        target = Path(args.target).resolve()
        if not target.is_dir():
            print(f"artalized-engine deploy: target directory not found: {target}", file=sys.stderr)
            sys.exit(1)
        deploy_workspace(workspace_root=target, artalized_version=ARTALIZED_VERSION)
        print(f"Deployed .artalized/ to {target} (version {ARTALIZED_VERSION})")
    elif args.command == "install-packs":
        _install_packs(args)
    elif args.command == "vendor-pack":
        _vendor_pack_command(args)
    elif args.command == "pack-diff":
        _pack_diff_command(args)
    elif args.command == "pack-vendor-update":
        _pack_vendor_update_command(args)
    elif args.command == "pack-cache-path":
        print(pack_cache_root())
    elif args.command == "pack-cache-clear":
        clear_pack_cache()
        print(f"Cleared the shared pack fetch cache at {pack_cache_root()}")
    elif args.command == "check-sandbox":
        sys.exit(_check_sandbox_command(args))
    elif args.command == "publisher-keygen":
        _publisher_keygen_command(args)
    elif args.command == "sign-pack":
        _sign_pack_command(args)
    elif args.command == "sign-addon":
        _sign_addon_command(args)
    elif args.command == "run":
        _run_pipeline(args)
    elif args.command == "replay":
        _replay_command(args)
    elif args.command == "create-test-run":
        _create_test_run_command(args)
    elif args.command == "review":
        _review_pipeline_command(args)
    elif args.command == "resolve-pipeline":
        _resolve_pipeline_command(args)
    elif args.command == "stub-run":
        _stub_run_command(args)
    elif args.command == "exercise":
        _exercise_command(args, parser)
    elif args.command == "stub-coverage-generate":
        _stub_coverage_generate_command(args)
    elif args.command == "check-efficiency":
        _check_efficiency_command(args)
    elif args.command == "capability-invoke":
        _capability_invoke_command(args)
    elif args.command == "incidents":
        _list_incidents_command(args)
    else:
        parser.print_help()
        sys.exit(1)


def _check_sandbox_command(args: argparse.Namespace) -> int:
    """Report the extension sandbox prerequisite; return the process exit code.

    A missing system `python3` only stops the steps that are written in Python, so it is
    reported as a warning and never changes the exit code.
    """
    prerequisite = check_sandbox_prerequisite()
    exit_code = 0
    if prerequisite.usable:
        print("ok: extension sandbox is usable (bubblewrap + user namespaces)")
        print(check_memory_limit().describe())
    else:
        label = "WARNING" if args.warn_only else "ERROR"
        print(f"{label}: {prerequisite.hint}", file=sys.stderr)
        exit_code = 0 if args.warn_only else 1
    python = check_python_prerequisite()
    if python.path is None:
        print(f"WARNING: {python.hint}", file=sys.stderr)
    return exit_code


def _install_packs(args: argparse.Namespace) -> None:
    target = Path(args.target).resolve()
    if not target.is_dir():
        print(
            f"artalized-engine install-packs: target directory not found: {target}",
            file=sys.stderr,
        )
        sys.exit(1)

    # Refused before anything is read or written: a workspace on a retired
    # pack layout resolves nothing, and this is the command its remedy names.
    try:
        refuse_stale_pack_namespace(target)
    except PackResolutionError as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)

    # An explicit --artalized-root wins; otherwise the pack source comes from the
    # running installation. Both roots then pass the same validation, so a located
    # root without a usable pack directory is refused before the workspace is touched.
    try:
        if args.artalized_root is not None:
            artalized_root = Path(args.artalized_root).resolve()
        else:
            artalized_root = resolve_platform_root()
        validate_pack_source(artalized_root)
    except PlatformRootError as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)

    # The declaration is read on both paths: it is where a pack's origin lives, so
    # `--packs branch-ops` has to consult it to know that branch-ops comes from a
    # third-party origin rather than the platform's bundled packs.
    try:
        declared = read_declared_packs(target)
    except PackDependencyError as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)

    # Loaded before anything is read from the network: a malformed trust file
    # fails closed here, the same way an unusable declaration or platform root
    # does, rather than mid-fetch.
    try:
        trust_policy = load_trust_policy(config_root(target))
    except TrustPolicyError as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)

    selection = _select_packs_to_install(args, declared, target, artalized_root)
    selected = selection.selected
    statuses = selection.statuses
    moved = selection.moved
    unrecorded = selection.unrecorded
    vendored = selection.vendored
    satisfied = selection.satisfied
    referenced = selection.referenced

    # Publisher verification runs over exactly the declarations this run acts
    # on or reports as current: the packs it is about to fetch, plus the
    # already-installed (SATISFIED) ones it re-verifies for their report line
    # -- for `--packs`, only the named SATISFIED pack(s). A signature swapped
    # to a bad one, a publisher dropped from the trust file, or
    # `require_signatures` turned on after the pack was installed unsigned
    # must all be caught here, before any fetch, the same way a fresh install
    # would be (REQ-SECURITY-005 bug-001). This also picks up a
    # previously-unsigned already-installed pack that gained a valid
    # signature, so its recorded publisher can be refreshed below. It
    # deliberately excludes vendored declarations (never fetched or installed,
    # REQ-PLATFORM-037 AC-001) and, on the declaration-driven path,
    # report-only moved declarations -- those are left to
    # `_inspect_moved_declarations`'s existing non-fatal check, so an
    # unrelated or non-installable declaration can never refuse the packs
    # this run actually installs (REQ-SECURITY-005 bug-003).
    verify_scope = list(selected) + [status.declared for status in satisfied]
    try:
        verification = verify_declared_packs(verify_scope, trust_policy)
    except PublisherVerificationError as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)

    # Printed here (once), for either selection path -- not just `--packs` --
    # since a satisfied pack's fresh publisher verdict (REQ-SECURITY-005
    # bug-001) is worth reporting whether or not it was named explicitly.
    _print_satisfied_packs(satisfied, verification)

    # Every third-party origin is fetched and verified into a temporary staging
    # directory before the first byte is written into the workspace, so an
    # unreachable origin or a digest mismatch leaves already-installed packs
    # exactly as they were.
    with tempfile.TemporaryDirectory(prefix="artalized-pack-fetch-") as staging:
        try:
            staged_sources = fetch_declared_packs(
                selected, Path(staging), trust_policy=trust_policy
            )
        except PackFetchError as exc:
            print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
            sys.exit(1)

        moved_report = _inspect_moved_declarations(moved, Path(staging), trust_policy)

        try:
            outcome = deploy_selected(
                artalized_root=artalized_root,
                workspace_root=target,
                include=[entry.name for entry in selected],
                artalized_version=ARTALIZED_VERSION,
                sources=staged_sources,
                declared_third_party=[
                    entry.name for entry in (declared or []) if entry.origin is not None
                ],
                # Printed the moment the prune happens rather than from the
                # returned outcome: the prune deletes directories before the
                # first install runs, so a later install failure must not be
                # what decides whether the operator hears about it.
                on_prune=_print_prune_report,
                allow_breaking_update=args.allow_breaking_update,
            )
        # CapabilityDeclarationError is caught alongside DeploymentError rather
        # than subclassing it: `pack_capabilities` is mirrored verbatim into
        # the server package and stays dependency-free, so it cannot reach
        # into `deploy` for a base class.
        # OSError joins them because `deploy_selected` now prunes stale
        # first-party installs before it deploys, and that prune rmtree's
        # directories: a read-only `.artalized/` or a busy file is a filesystem
        # failure, and it reports in the same form here as on the
        # no-declaration path above rather than as a traceback.
        except (DeploymentError, CapabilityDeclarationError, OSError) as exc:
            print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
            sys.exit(1)

    _record_installed_revisions(target, selected, outcome, verification, satisfied)

    if outcome.deployed:
        print(f"Installed packs into {target}: {', '.join(outcome.deployed)}")
        _print_installed_revisions(selected, _statuses_by_name(statuses), outcome, verification)
        _print_applied_breaking_updates(outcome.breaking_updates)

    _print_moved_declarations(target, moved_report, unrecorded)
    # The `--packs` path already reported its own vendored entries inline
    # (`_select_named_packs`), the same way it reports satisfied ones; the
    # declaration-driven path reports satisfied packs too (above), but still
    # needs its vendored declarations surfaced here -- it explains why a
    # declared third-party pack was silently not installed.
    if args.packs is None:
        _print_vendored_declarations(vendored)
        _print_referenced_declarations(referenced)

    if (
        not outcome.deployed
        and not moved_report
        and not unrecorded
        and not vendored
        and not referenced
    ):
        print("No pack needed installing; nothing to do.")


def _vendor_pack_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine vendor-pack` (REQ-PLATFORM-037 AC-001)."""
    target = Path(args.target).resolve()
    if not target.is_dir():
        print(
            f"artalized-engine vendor-pack: target directory not found: {target}",
            file=sys.stderr,
        )
        sys.exit(1)
    try:
        record = vendor_pack(target, args.pack)
    except PackVendoringError as exc:
        print(f"artalized-engine vendor-pack: {exc}", file=sys.stderr)
        sys.exit(1)
    print(
        f"Vendored '{args.pack}' into {authored_pack_root(target, args.pack)}/ "
        f"(pristine fork point: {record.source}). It is now workspace-authored: "
        "no future install-packs run will fetch, delete, or overwrite it."
    )


def _publisher_keygen_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine publisher-keygen` (REQ-SECURITY-005)."""
    out_path = Path(args.out).resolve()
    if out_path.exists():
        print(
            f"artalized-engine publisher-keygen: {out_path} already exists; "
            "refusing to overwrite a private key.",
            file=sys.stderr,
        )
        sys.exit(1)

    private_key_b64, public_key_str = generate_keypair()
    out_path.write_text(private_key_b64, encoding="utf-8")
    out_path.chmod(0o600)

    print(f"Wrote private key to {out_path} (mode 0600).")
    print(f"Public key: {public_key_str}")
    print()
    print("Paste this into the workspace's .artalized/trusted-publishers.json 'publishers':")
    print(
        json.dumps(
            {"<publisher-id>": {"name": "<display name>", "public_key": public_key_str}},
            indent=2,
        )
    )


def _read_private_key(key_path_str: str) -> str:
    """Read a private key file as written by `publisher-keygen`."""
    key_path = Path(key_path_str).resolve()
    if not key_path.is_file():
        print(
            f"artalized-engine: private key not found: {key_path}",
            file=sys.stderr,
        )
        sys.exit(1)
    return key_path.read_text(encoding="utf-8").strip()


def _sign_pack_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine sign-pack` (REQ-SECURITY-005)."""
    generated_refusal = generated_pack_refusal(
        Path(args.workspace).resolve(), args.name, f"sign '{args.name}'"
    )
    if generated_refusal is not None:
        print(f"artalized-engine sign-pack: {generated_refusal}", file=sys.stderr)
        sys.exit(1)
    entry: dict = {"name": args.name}
    if args.origin is not None or args.sha256 is not None:
        entry["origin"] = args.origin
        entry["sha256"] = args.sha256
    if args.git is not None or args.ref is not None:
        entry["git"] = args.git
        entry["ref"] = args.ref

    try:
        origin = parse_origin(entry)
    except PackOriginError as exc:
        print(f"artalized-engine sign-pack: {exc}", file=sys.stderr)
        sys.exit(1)

    private_key_b64 = _read_private_key(args.key)

    origin_location = origin.url if isinstance(origin, ArtifactOrigin) else origin.repository
    statement = pack_statement(args.publisher, args.name, origin_location, origin.identity())
    signature = sign_statement(private_key_b64, statement)

    entry["publisher"] = args.publisher
    entry["signature"] = signature
    print(json.dumps(entry, indent=2))


def _sign_addon_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine sign-addon` (REQ-SECURITY-005)."""
    manifest_path = Path(args.manifest).resolve()
    if not manifest_path.is_file():
        print(
            f"artalized-engine sign-addon: manifest not found: {manifest_path}",
            file=sys.stderr,
        )
        sys.exit(1)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    private_key_b64 = _read_private_key(args.key)

    statement = addon_statement(args.publisher, manifest.get("addon"), manifest)
    signature = sign_statement(private_key_b64, statement)

    manifest["publisher_signature"] = {"publisher": args.publisher, "signature": signature}
    signed_text = json.dumps(manifest, indent=2)

    if args.out is not None:
        Path(args.out).resolve().write_text(signed_text + "\n", encoding="utf-8")
        print(f"Wrote signed manifest to {Path(args.out).resolve()}")
    else:
        print(signed_text)


def _pack_diff_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine pack-diff` (REQ-PLATFORM-037 AC-002)."""
    target = Path(args.target).resolve()
    if not target.is_dir():
        print(
            f"artalized-engine pack-diff: target directory not found: {target}",
            file=sys.stderr,
        )
        sys.exit(1)
    try:
        diff = diff_vendored_pack(target, args.pack)
    except PackVendoringError as exc:
        print(f"artalized-engine pack-diff: {exc}", file=sys.stderr)
        sys.exit(1)
    if not diff:
        print(f"'{args.pack}': no divergence from the pristine fork point.")
        return
    print(diff, end="")


def _pack_vendor_update_command(args: argparse.Namespace) -> None:
    """Handle `artalized-engine pack-vendor-update` (REQ-PLATFORM-037 AC-003)."""
    target = Path(args.target).resolve()
    if not target.is_dir():
        print(
            f"artalized-engine pack-vendor-update: target directory not found: {target}",
            file=sys.stderr,
        )
        sys.exit(1)

    try:
        declared = read_declared_packs(target)
    except PackDependencyError as exc:
        print(f"artalized-engine pack-vendor-update: {exc}", file=sys.stderr)
        sys.exit(1)

    entry = next((p for p in declared or [] if p.name == args.pack), None)
    if entry is not None and entry.reference is not None:
        print(
            f"artalized-engine pack-vendor-update: '{args.pack}' is a referenced pack, read "
            f"in place from its checkout {entry.reference.checkout}; it is never vendored "
            "or updated from an origin. Change it in its own repository.",
            file=sys.stderr,
        )
        sys.exit(1)
    if entry is None or entry.origin is None:
        print(
            f"artalized-engine pack-vendor-update: '{args.pack}' has no origin "
            "declared in .artalized/dependencies.json. Reconciling needs the "
            "refreshed origin/sha256 or git/ref to fetch from -- declare it "
            "there (the same object form a third-party install uses) before "
            "running this again.",
            file=sys.stderr,
        )
        sys.exit(1)

    try:
        trust_policy = load_trust_policy(config_root(target))
    except TrustPolicyError as exc:
        print(f"artalized-engine pack-vendor-update: {exc}", file=sys.stderr)
        sys.exit(1)

    try:
        verify(
            "pack",
            entry.name,
            entry.signature,
            lambda: declared_pack_statement(entry),
            trust_policy,
        )
    except PublisherVerificationError as exc:
        print(f"artalized-engine pack-vendor-update: {exc.message}", file=sys.stderr)
        sys.exit(1)

    with tempfile.TemporaryDirectory(prefix="artalized-pack-reconcile-") as staging:
        try:
            outcome = reconcile_vendored_pack(target, args.pack, entry.origin, Path(staging))
        except (PackVendoringError, PackFetchError) as exc:
            print(f"artalized-engine pack-vendor-update: {exc}", file=sys.stderr)
            sys.exit(1)

    if outcome.updated:
        print(f"Updated: {', '.join(sorted(outcome.updated))}")
    if outcome.added:
        print(f"Added: {', '.join(sorted(outcome.added))}")
    if outcome.deleted:
        print(f"Deleted: {', '.join(sorted(outcome.deleted))}")
    if outcome.conflicts:
        print(f"Conflicts (resolve by hand): {', '.join(sorted(outcome.conflicts))}")
        sys.exit(1)
    if not (outcome.updated or outcome.added or outcome.deleted):
        print(f"'{args.pack}': no change from the refreshed origin.")


@dataclass(frozen=True)
class _InstallSelection:
    """What one `install-packs` invocation will install, and what it will report.

    `selected` is fetched and installed. `moved`, `unrecorded` and `vendored`
    are reported and left alone -- a declaration that has moved on is an
    upgrade or a downgrade, and neither happens without the operator naming
    the pack; a vendored declaration is never fetched or installed at all
    (REQ-PLATFORM-037 AC-001), it is workspace-authored now. Both stay
    empty on the `--packs` path, which applies instead of reporting -- except
    `vendored`, which the `--packs` path also populates (for its own named
    entries) so a request naming a vendored pack is reported the same way.
    `satisfied` is the subset of `statuses` this run reports on: for
    `--packs`, only the named packs already at their declared revision; for
    the declaration-driven path, every satisfied declaration.
    `statuses` is the full classification, kept so the install report can say
    which revision each installed pack moved from.
    """

    selected: list[DeclaredPack]
    statuses: list[DeclaredPackStatus]
    moved: list[DeclaredPackStatus] = field(default_factory=list)
    unrecorded: list[DeclaredPackStatus] = field(default_factory=list)
    vendored: list[DeclaredPackStatus] = field(default_factory=list)
    satisfied: list[DeclaredPackStatus] = field(default_factory=list)
    referenced: list[DeclaredPackStatus] = field(default_factory=list)


def _select_packs_to_install(
    args: argparse.Namespace,
    declared: list[DeclaredPack] | None,
    target: Path,
    artalized_root: Path,
) -> _InstallSelection:
    """Decide which declared packs this invocation installs, and which it reports.

    Exits the process on any condition that makes the selection unanswerable --
    an unusable declaration, an unreadable install index, or an empty `--packs`
    list -- in the same message form the rest of this command uses.

    Args:
        args: Parsed `install-packs` arguments.
        declared: The workspace's declared packs, or None when it declares none.
        target: Root of the target workspace (contains `.artalized/`).
        artalized_root: Root naming the platform pack source.

    Returns:
        The packs to install plus the classification behind that decision.
    """
    if args.packs is not None:
        return _select_named_packs(args.packs, declared, target, artalized_root)
    return _select_declared_packs(declared, target, artalized_root)


def _select_named_packs(
    packs_argument: str,
    declared: list[DeclaredPack] | None,
    target: Path,
    artalized_root: Path,
) -> _InstallSelection:
    """Select the packs an explicit `--packs` list asks for.

    Pack order is preserved as given on the command line, and empty entries
    from trailing or repeated commas are stripped so `--packs a,,b` is
    `["a", "b"]`.

    A pack already installed from exactly the bytes its declaration pins is
    dropped from the selection however its version has moved: the digest is
    what says whether the installed code differs, and a self-asserted version
    bump over identical bytes is not a reason to reinstall.
    """
    pack_names = [name.strip() for name in packs_argument.split(",") if name.strip()]
    if not pack_names:
        print(
            "artalized-engine install-packs: --packs must list at least one pack",
            file=sys.stderr,
        )
        sys.exit(1)

    declared_by_name = {entry.name: entry for entry in declared or []}
    requested = [declared_by_name.get(name, DeclaredPack(name)) for name in pack_names]
    statuses = _classify_or_exit(declared or [], target, artalized_root)
    status_by_name = _statuses_by_name(statuses)

    vendored = [
        status_by_name[entry.name]
        for entry in requested
        if _status_state(status_by_name, entry.name) is PackDeclarationState.VENDORED
    ]
    _print_vendored_declarations(vendored)

    referenced = [
        status_by_name[entry.name]
        for entry in requested
        if _status_state(status_by_name, entry.name) is PackDeclarationState.REFERENCED
    ]
    _print_referenced_declarations(referenced)

    satisfied = [
        status_by_name[entry.name]
        for entry in requested
        if _status_state(status_by_name, entry.name) is PackDeclarationState.SATISFIED
    ]

    skipped_states = (
        PackDeclarationState.SATISFIED,
        PackDeclarationState.VENDORED,
        PackDeclarationState.REFERENCED,
    )
    selected = [
        entry
        for entry in requested
        if _status_state(status_by_name, entry.name) not in skipped_states
    ]
    return _InstallSelection(
        selected=selected,
        statuses=statuses,
        vendored=vendored,
        satisfied=satisfied,
        referenced=referenced,
    )


def _select_declared_packs(
    declared: list[DeclaredPack] | None,
    target: Path,
    artalized_root: Path,
) -> _InstallSelection:
    """Select from the declaration alone, with no `--packs` list to narrow it.

    Installs what `.artalized/dependencies.json` declares and the workspace
    does not hold at all, and marks for reporting -- never for applying --
    every declared pack whose pinned bytes differ from what it holds. A
    declared first-party pack is in neither set: it resolves from the platform.
    """
    if declared is None:
        # A workspace with no declaration has nothing to install, but it may
        # still hold a first-party copy an older install left behind. Prune
        # it before refusing, so "pruned on the next install-packs" holds
        # for this workspace too (REQ-PLATFORM-031 AC-006).
        try:
            _print_prune_report(prune_first_party_installs(target, artalized_root))
        # The prune deletes directories, so it fails the same ways an install
        # does. It reports them the same way too: a traceback is not the
        # failure form this command uses anywhere else.
        except (DeploymentError, OSError) as exc:
            print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
            sys.exit(1)
        print(
            "artalized-engine install-packs: no .artalized/dependencies.json found "
            "and --packs was not provided; nothing to install",
            file=sys.stderr,
        )
        sys.exit(1)

    statuses = _classify_or_exit(declared, target, artalized_root)
    return _InstallSelection(
        selected=[
            status.declared for status in statuses if status.state is PackDeclarationState.MISSING
        ],
        statuses=statuses,
        moved=[status for status in statuses if status.state is PackDeclarationState.MOVED],
        unrecorded=[
            status for status in statuses if status.state is PackDeclarationState.UNRECORDED
        ],
        vendored=[status for status in statuses if status.state is PackDeclarationState.VENDORED],
        satisfied=[status for status in statuses if status.state is PackDeclarationState.SATISFIED],
        referenced=[
            status for status in statuses if status.state is PackDeclarationState.REFERENCED
        ],
    )


def _classify_or_exit(
    declared: list[DeclaredPack], target: Path, artalized_root: Path
) -> list[DeclaredPackStatus]:
    """Classify declared packs, reporting an unanswerable declaration and exiting."""
    try:
        return classify_declared_packs(declared, target, artalized_root)
    except (PackDependencyError, PackInstallIndexError) as exc:
        print(f"artalized-engine install-packs: {exc}", file=sys.stderr)
        sys.exit(1)


def _statuses_by_name(
    statuses: list[DeclaredPackStatus],
) -> dict[str, DeclaredPackStatus]:
    """Index declaration statuses by pack name."""
    return {status.declared.name: status for status in statuses}


def _inspect_moved_declarations(
    moved: list[DeclaredPackStatus], staging: Path, trust_policy: TrustPolicy
) -> list[tuple[DeclaredPackStatus, str | None]]:
    """Pair each moved declaration with the version the bytes it pins declare.

    Saying whether a moved declaration is an upgrade or a downgrade means
    reading the version out of those bytes, which no local state can answer, so
    each one is fetched into the staging directory and only read -- nothing is
    installed from it. The ordinary case fetches nothing at all: a workspace
    whose declarations are all satisfied has no moved entry here.

    A fetch that fails is not fatal. This is the report path, and an origin
    that is unreachable right now must not stop an install of the packs that
    *are* reachable, nor turn a status pass into a failure. The pack is
    reported with its version unknown instead.

    Args:
        moved: Declarations whose pinned bytes differ from what is installed.
        staging: Temporary directory the fetch stages into.

    Returns:
        One `(status, declared_version_or_None)` pair per moved declaration.
    """
    report: list[tuple[DeclaredPackStatus, str | None]] = []
    for status in moved:
        try:
            staged = fetch_declared_packs([status.declared], staging, trust_policy=trust_policy)
        except PackFetchError as exc:
            print(
                f"  could not read the declared revision of '{status.declared.name}': {exc}",
                file=sys.stderr,
            )
            staged = {}
        report.append((status, _staged_pack_version(staged, status.declared.name)))
    return report


def _status_state(
    status_by_name: dict[str, DeclaredPackStatus], pack_name: str
) -> PackDeclarationState | None:
    """Return the classified state of `pack_name`, or None when it has none.

    A pack named on `--packs` that the declaration does not carry has no
    status: it is refused further down, by the install, with the message that
    explains why a pack with no origin cannot be installed.
    """
    status = status_by_name.get(pack_name)
    return None if status is None else status.state


def _staged_pack_version(staged_sources: dict[str, Path], pack_name: str) -> str | None:
    """Return the version a fetched pack declares, or None when it declares none.

    Read rather than enforced: this is the *report* path, and a pack whose
    manifest is unusable is described as such instead of aborting a command
    that is not installing it.
    """
    staged = staged_sources.get(pack_name)
    if staged is None:
        return None
    try:
        return read_pack_version(staged, pack_name)
    except DeploymentError:
        return None


def _compare_versions(installed: str | None, declared: str | None) -> str:
    """Return how a declared version stands against the installed one.

    One of `ahead`, `behind`, `same` or `unknown`. `unknown` covers a version
    that is absent or unparseable on either side -- the bytes still differ, and
    saying so without a direction is better than guessing at one.
    """
    if installed is None or declared is None:
        return "unknown"
    try:
        installed_ordinal = parse_pack_version(installed)
        declared_ordinal = parse_pack_version(declared)
    except DeploymentError:
        return "unknown"
    if declared_ordinal > installed_ordinal:
        return "ahead"
    if declared_ordinal < installed_ordinal:
        return "behind"
    return "same"


def _print_satisfied_packs(
    satisfied: list[DeclaredPackStatus], verification: dict | None = None
) -> None:
    """Report the named packs that were already at the declared revision.

    The publisher line is printed from `verification`, which is re-computed
    every run even for a satisfied pack (REQ-SECURITY-005 bug-001) -- so
    "already installed; not reinstalled" never implies the publisher status
    shown alongside it is stale.
    """
    for status in satisfied:
        version = status.installed_version or "unknown version"
        if verification is not None:
            _print_publisher_line(status.declared.name, verification)
        print(
            f"  {status.declared.name}: already installed at the declared "
            f"revision ({version}); not reinstalled."
        )


def _print_vendored_declarations(vendored: list[DeclaredPackStatus]) -> None:
    """Report a declared pack that was vendored: workspace-authored now (REQ-PLATFORM-037).

    A vendored pack is never fetched or installed again -- AC-001 requires
    that no later install deletes or overwrites the workspace's own copy --
    so this replaces what would otherwise be a hard `PackIdentityConflictError`
    with an accurate, non-error report of why nothing happened.
    """
    for status in vendored:
        name = status.declared.name
        print(
            f"  {name}: vendored into .artalized/packs/{name}/ (workspace-authored); "
            "not installed from its declared origin. Use "
            f"'artalized-engine pack-vendor-update <target> {name}' to reconcile "
            "a newer origin revision into it instead."
        )


def _print_referenced_declarations(referenced: list[DeclaredPackStatus]) -> None:
    """Report a declared pack that is referenced from a local checkout (REQ-PLATFORM-070).

    A referenced pack is read from its checkout and is never fetched, copied
    into the workspace, or pruned, so there is nothing for an install to do; the
    report says where it is read from instead of staying silent.
    """
    for status in referenced:
        reference = status.declared.reference
        if reference is None:
            continue
        print(
            f"  {reference.name}: referenced from checkout {reference.checkout} "
            "(read in place); not installed."
        )


def _print_installed_revisions(
    selected: list[DeclaredPack],
    status_by_name: dict[str, DeclaredPackStatus],
    outcome: DeploymentOutcome,
    verification: dict,
) -> None:
    """Report what each install did to the revision the workspace holds.

    An upgrade and a downgrade are both applied here -- naming the pack is the
    deliberate act AC gates them on -- but they are never reported as the same
    event, so an operator who rolled a declaration back by accident sees it.
    """
    for entry in selected:
        if entry.name not in outcome.deployed:
            continue
        _print_publisher_line(entry.name, verification)
        declared_version = outcome.versions.get(entry.name)
        status = status_by_name.get(entry.name)
        installed_version = None if status is None else status.installed_version
        if installed_version is None:
            print(f"  {entry.name}: installed at {declared_version}")
            continue
        direction = _compare_versions(installed_version, declared_version)
        if direction == "ahead":
            print(f"  {entry.name}: upgraded {installed_version} -> {declared_version}")
        elif direction == "behind":
            print(f"  {entry.name}: downgraded {installed_version} -> {declared_version}")
        elif direction == "unknown":
            print(
                f"  {entry.name}: reinstalled at {declared_version} "
                "(prior revision could not be compared)"
            )
        else:
            print(
                f"  {entry.name}: reinstalled at {declared_version} "
                "(the declaration pins different bytes)"
            )


def _print_publisher_line(pack_name: str, verification: dict) -> None:
    """Report a third-party pack's publisher verdict -- never a checkmark for unsigned.

    A bundled pack (no origin, so no verification outcome recorded) prints
    nothing here; only third-party packs carry a publisher claim to report.
    """
    outcome = verification.get(pack_name)
    if outcome is None:
        return
    if outcome.status == "verified":
        print(
            f"  {pack_name}: publisher: {outcome.publisher_name} "
            f"({outcome.publisher_id}), signature verified"
        )
    else:
        print(f"  {pack_name}: publisher: unsigned (no signature)")


def _print_applied_breaking_updates(breaking_updates: list[ContractDiff]) -> None:
    """Report the contract-breaking updates the opt-in flag let through.

    The refusal carries the same summary in its message, so the operator reads
    the identical account of what changed whether the install was stopped or
    waved through -- the only difference being whether it already happened.

    It goes to stderr for the reason every other unrequested consequence does:
    the flag was a decision about *this* install, not a request to be told
    nothing, and the server runs this CLI as a subprocess whose stderr it logs
    even on a zero exit. Sending it to stdout would make a server-driven install
    the only one that silently rewrites contracts.

    Args:
        breaking_updates: Applied updates from the deploy outcome.
    """
    for diff in breaking_updates:
        print(
            f"  {diff.pack} was updated {diff.installed_version} -> "
            f"{diff.incoming_version} with contract-breaking changes, because "
            f"{BREAKING_UPDATE_OPT_IN_FLAG} was given:",
            file=sys.stderr,
        )
        print(diff.summary(), file=sys.stderr)
        print(
            f"  Pipelines resolving against these nodes may no longer start. "
            f"Re-check every pipeline that uses {diff.pack}.",
            file=sys.stderr,
        )


def _print_moved_declarations(
    target: Path,
    moved_report: list[tuple[DeclaredPackStatus, str | None]],
    unrecorded: list[DeclaredPackStatus],
) -> None:
    """Report every declaration that has moved away from what is installed.

    This is the answer that used to be "nothing to do". Nothing here is
    applied: an upgrade and a downgrade are both changes to code that executes
    on the host, so both wait for the operator to name the pack.
    """
    if not moved_report and not unrecorded:
        return
    print("Declared revisions differ from what is installed:")
    for status, declared_version in moved_report:
        name = status.declared.name
        installed = status.installed_version or "unknown version"
        declared = declared_version or "unknown version"
        direction = _compare_versions(status.installed_version, declared_version)
        if direction == "ahead":
            change = f"upgrade available {installed} -> {declared}"
        elif direction == "behind":
            change = f"downgrade declared {installed} -> {declared}"
        elif direction == "unknown":
            change = f"revision changed at {declared} (version could not be compared)"
        else:
            change = f"revision changed at {declared} (same version, different bytes)"
        print(
            f"  {name}: {change}. Apply with: artalized-engine install-packs "
            f"{target} --packs {name}"
        )
    for status in unrecorded:
        name = status.declared.name
        installed = status.installed_version or "unknown version"
        print(
            f"  {name}: installed revision not recorded (installed {installed}); "
            "nothing can be compared. Reinstall from the declaration with: "
            f"artalized-engine install-packs {target} --packs {name}"
        )


def _record_installed_revisions(
    target: Path,
    selected: list[DeclaredPack],
    outcome: DeploymentOutcome,
    verification: dict,
    satisfied: list[DeclaredPackStatus] | None = None,
) -> None:
    """Record the version and pinned bytes of every pack this install wrote.

    The record is what lets the *next* install tell an upgrade from an
    already-satisfied dependency, so it is written from the same origins the
    install resolved rather than re-derived afterwards. The `publisher` object
    is written only for a verified install -- an unsigned one carries no claim
    to record.

    A `satisfied` pack is never fetched or deployed -- its bytes are already
    what the declaration pins -- but its declaration's signature was still
    re-verified this run (REQ-SECURITY-005 bug-001), and the recorded
    publisher must track that fresh verdict rather than the one from whenever
    it was first installed: a signature that stopped verifying, or one that
    newly started to, both have to reach `pack-installs.json`.

    Args:
        target: Root of the target workspace (contains `.artalized/`).
        selected: The declared packs this run set out to install.
        outcome: What the install actually deployed, and at which versions.
        verification: Per-pack verification outcomes from `verify_declared_packs`.
        satisfied: Declared packs already at the declared revision, whose
            publisher record is refreshed in place.
    """
    installed_records = read_pack_installs(target)
    new_records = {}
    for entry in selected:
        if (
            entry.name not in outcome.deployed
            or entry.origin is None
            or entry.name not in outcome.versions
        ):
            continue
        result = verification.get(entry.name)
        publisher_id = result.publisher_id if result is not None else None
        publisher_name = result.publisher_name if result is not None else None
        new_records[entry.name] = PackInstallRecord(
            version=outcome.versions[entry.name],
            source=entry.origin.identity(),
            publisher_id=publisher_id,
            publisher_name=publisher_name,
        )
    for status in satisfied or []:
        entry = status.declared
        existing = installed_records.get(entry.name)
        if existing is None:
            continue
        result = verification.get(entry.name)
        publisher_id = result.publisher_id if result is not None else None
        publisher_name = result.publisher_name if result is not None else None
        if existing.publisher_id == publisher_id and existing.publisher_name == publisher_name:
            continue
        new_records[entry.name] = PackInstallRecord(
            version=existing.version,
            source=existing.source,
            publisher_id=publisher_id,
            publisher_name=publisher_name,
        )
    # Rewritten even when nothing was installed if the index already exists, so
    # a run whose only effect was pruning a pack drops the record with it.
    if new_records or install_index_path(target).exists():
        write_pack_installs(target, {**installed_records, **new_records})


def _print_prune_report(report: FirstPartyPruneReport) -> None:
    """Report the stale first-party pack copies an install removed from the workspace.

    A pack directory disappearing from a workspace is a change the operator did
    not ask for on this run, so it is never silent. It goes to stderr for the
    reason every other unrequested decision does: the server runs this CLI as a
    subprocess and reads stderr for "something you should know about".
    """
    if not report.pruned:
        return
    print(
        f"  removed stale first-party pack copies: {', '.join(report.pruned)}. "
        "These packs resolve from the running platform, so the workspace copy "
        "could only drift from it.",
        file=sys.stderr,
    )


def _record_startup_failure(
    identity_store: IdentityStore, run_id: str, error: PipelineStartupError
) -> None:
    """Stamp a server-created run row with a startup-validation failure.

    Best-effort by design: the process is already exiting non-zero with the
    validation message on stderr, and the server's runner stamps a terminal
    status of its own when it observes the exit. Recording here is what makes
    the classification available; failing to record must not mask the original
    validation error.

    The joined message goes to `failure_reason` for existing consumers; the
    structured issues (reason plus remedy) go to `validation_errors` so a
    consumer never has to parse the prose (REQ-PLATFORM-075).

    Only the two *expected* conditions are swallowed -- the run row does not
    exist (`EntityNotFound`) or it already reached a terminal status
    (`InvalidStateTransition`). Anything else is a real defect (a bad
    classification value, a signature drift, a corrupted store) and propagates,
    because silencing it would make the classification stop being recorded with
    no signal anywhere.
    """
    try:
        identity_store.transition_run(
            run_id,
            RunStatus.FAILED,
            failure_reason=str(error),
            failure_kind=RunFailureKind.CONFIGURATION_ERROR,
            validation_errors=[
                {"reason": issue.reason, "remedy": issue.remedy} for issue in issues_of(error)
            ],
        )
    except (EntityNotFound, InvalidStateTransition):
        pass


def _resolve_pipeline_file(pipeline_argument: str, workspace_argument: str | None) -> Path | None:
    """Resolve the pipeline argument to the YAML file that answers it, or None.

    A pack pipeline may be named by its pack address (`<pack>:pipelines/<id>.yaml`)
    or by an actual workspace-relative path to where it currently sits, whichever
    layer holds it -- authored, fetched, or the platform for a first-party pack.
    A first-party pack's pipeline is addressed exactly as an authored or fetched
    one is and resolves from the platform when the workspace has no copy. Callers
    that pass a plain path see no behaviour change: an existing file is used as
    given.
    """
    candidate = Path(pipeline_argument)
    if candidate.is_file():
        return candidate.resolve()
    if workspace_argument is None:
        return None
    workspace_root = Path(workspace_argument).resolve()
    address = candidate.resolve()
    try:
        relative = address.relative_to(workspace_root)
    except ValueError:
        relative = candidate
    resolved = resolve_pack_address(workspace_root, str(relative))
    if resolved is None or not resolved.is_file():
        return None
    return resolved.resolve()


def _parse_assignments(entries: list[str] | None, flag: str, shape: str) -> dict[str, str] | None:
    """Parse repeated ``<name>=<value>`` flags as text; exit naming ``flag`` on a malformed entry.

    The one parser for ``--input`` and ``--config``: an exercise's ``config`` reaches a run as
    ``--config`` text too, so its overrides are read by the same rule.
    """
    if not entries:
        return None
    parsed: dict[str, str] = {}
    for entry in entries:
        if "=" not in entry:
            print(f"artalized-engine run: {flag} must be {shape}, got {entry!r}", file=sys.stderr)
            sys.exit(1)
        name, _, value = entry.partition("=")
        parsed[name] = value
    return parsed


def _create_test_run_command(args: argparse.Namespace) -> None:
    """Create a run row for test tooling and print its run id (nothing else) on stdout.

    Mirrors the server's trigger handler: ``create_test_run`` checks the supplied
    inputs against the pipeline's declared ``inputs:`` before a row exists, so a
    misnamed or missing input fails here instead of mid-run.
    """
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(
            f"artalized-engine create-test-run: pipeline file not found: "
            f"{Path(args.pipeline).resolve()}",
            file=sys.stderr,
        )
        sys.exit(1)
    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    db_path = Path(args.db).resolve() if args.db else _DEFAULT_IDENTITY_DB
    inputs = _parse_assignments(args.inputs, "--input", "name=value")
    config_overrides = _parse_assignments(args.config_overrides, "--config", "setting=value")
    try:
        run_id = create_test_run(
            pipeline_path,
            workspace_root,
            db_path,
            inputs,
            config_overrides,
            binding_profile=args.binding_profile,
        )
    except (PipelineStartupError, RunLaunchError) as exc:
        print(f"artalized-engine create-test-run: {exc}", file=sys.stderr)
        sys.exit(1)
    print(run_id)


def _preserve_unfinished_run(unfinished_run: dict[str, object]) -> None:
    """Record the workspace and keep the session stores of a run that did not finish cleanly."""
    if unfinished_run:
        preserve_unfinished_run(
            unfinished_run["identity_store"],
            str(unfinished_run["run_id"]),
            workspace_root=unfinished_run["workspace_root"],
            execution_root=unfinished_run["execution_root"],
            scratch_root=run_scratch_root(),
        )


def _record_usage_of_ended_agent_calls(unfinished_run: dict[str, object]) -> None:
    """Record the partial usage of every agent call the SIGTERM just ended (REQ-BUG-034).

    The awaiting stream of each call never resumes once the engine dies, so this is the
    only place the usage its agent reported up to the end can still be written.
    """
    if unfinished_run:
        record_usage_of_live_agent_calls(
            engine_signal_cause(unfinished_run["identity_store"], str(unfinished_run["run_id"]))
        )


def engine_exit_hook(unfinished_run: dict[str, object]) -> Callable[[], None]:
    """Return the hook the engine worker runs after a SIGTERM ended its agent processes.

    The ended calls record their usage first, the run keeps its session stores and workspace
    record next, and its scratch homes are removed last, as `_run_pipeline` does for a run that
    ends by itself. Each is best effort, so one failing never keeps the others from it.
    """

    def settle_ended_run() -> None:
        try:
            _record_usage_of_ended_agent_calls(unfinished_run)
        finally:
            try:
                _preserve_unfinished_run(unfinished_run)
            finally:
                if unfinished_run:
                    cleanup_run_home_dirs(str(unfinished_run["run_id"]))

    return settle_ended_run


def _run_pipeline(args: argparse.Namespace) -> None:
    if args.run_id is None:
        print(
            "artalized-engine run: the engine does not create runs; it is the server's "
            "internal worker and requires --run-id. Start a pipeline with "
            "`artalized run <pipeline>` or from the Artalized UI.",
            file=sys.stderr,
        )
        sys.exit(2)

    # The server ends a cancelled or timed-out run with SIGTERM; the agent and script
    # processes sit in their own sessions, so the engine must end them itself. A run
    # ended that way is `cancelled` (or timed out) and, like a failed one, keeps its
    # session stores and records its workspace for `runs.continue` (REQ-PIPELINE-134).
    unfinished_run: dict[str, object] = {}
    end_extension_processes_on_sigterm(before_exit=engine_exit_hook(unfinished_run))

    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(
            f"artalized-engine run: pipeline file not found: {Path(args.pipeline).resolve()}",
            file=sys.stderr,
        )
        sys.exit(1)

    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    if not workspace_root.is_dir():
        print(
            f"artalized-engine run: workspace directory not found: {workspace_root}",
            file=sys.stderr,
        )
        sys.exit(1)

    db_path = Path(args.db).resolve() if args.db else _DEFAULT_IDENTITY_DB

    exec_root = Path(args.exec_cwd).resolve() if args.exec_cwd else None

    initial_inputs = _parse_assignments(getattr(args, "inputs", None), "--input", "name=value")
    config_overrides = _parse_assignments(
        getattr(args, "config_overrides", None), "--config", "setting=value"
    )

    identity_store = IdentityStore(db_path)
    state_store = SQLiteStateStore(db_path)

    external_run_id = args.run_id
    unfinished_run.update(
        identity_store=identity_store,
        run_id=external_run_id,
        workspace_root=workspace_root,
        execution_root=exec_root or workspace_root,
    )
    run_finished_cleanly = False
    run_is_waiting_for_batch = False

    try:
        with (
            declared_pipeline_pack(workspace_root, pipeline_path, args.pack, args.pack_pipeline_id),
            generated_packs_run_scope(
                workspace_root, pipeline_path, state_store, external_run_id, exec_root
            ),
        ):
            try:
                config = validate_pipeline_startup(workspace_root, pipeline_path)
            except PipelineStartupError as exc:
                # REQ-PIPELINE-056 AC-003: the run already has its `runs` row, so the
                # validation message is recorded there under the
                # `configuration_error` classification instead of being left to the
                # server's generic subprocess-death fallback, which could only report
                # the wrapped stderr with no way to tell a config error from a runtime
                # node failure.
                _record_startup_failure(identity_store, external_run_id, exc)
                print(f"artalized-engine run: {exc}", file=sys.stderr)
                sys.exit(1)

            # REQ-SERVER-016: the server's trigger handler has already created
            # the runs row and transitioned it to `running` (so the broadcast
            # loop observed the state immediately); just execute the DAG against
            # the supplied run_id. The server's runner
            # owns the terminal transition — the CLI must NOT transition the
            # run itself or the server would race against itself.
            existing_run = identity_store.get_run(external_run_id)
            if existing_run is None:
                print(
                    f"artalized-engine run: --run-id {external_run_id!r} not found in identity DB",
                    file=sys.stderr,
                )
                sys.exit(1)
            # Resume re-supply: when no explicit --exec-cwd was passed, read the
            # execution cwd back from the run's persisted invocation context so a
            # resumed run lands in the same worktree it was first launched from.
            if exec_root is None:
                resumed_ctx = InvocationContext.from_json(existing_run.get("invocation_context"))
                if resumed_ctx is not None and resumed_ctx.exec_cwd:
                    exec_root = Path(resumed_ctx.exec_cwd)
            unfinished_run["execution_root"] = exec_root or workspace_root
            try:
                run_pipeline(
                    config.id,
                    pipeline_path,
                    workspace_root,
                    state_store,
                    run_id=external_run_id,
                    identity_store=identity_store,
                    hitl_db_path=db_path,
                    binding_profile=args.binding_profile,
                    exec_root=exec_root,
                    initial_inputs=initial_inputs,
                    config_overrides=config_overrides,
                )
                # A declared `halted` ending or a failing delivery verdict leaves the
                # engine cleanly but settles as `incomplete`, which is continued like a
                # failed run, so it keeps the same record (REQ-PIPELINE-136 AC-001).
                # A run parked at a batch job (REQ-PIPELINE-131) is `waiting`: the engine
                # leaves cleanly, the server writes the terminal state once the job answers
                # and resumes the run, so its session stores stay.
                run_is_waiting_for_batch = (identity_store.get_run(external_run_id) or {}).get(
                    "status"
                ) == "waiting"
                run_finished_cleanly = not run_is_waiting_for_batch and not run_ended_incomplete(
                    identity_store, external_run_id
                )
            except Exception as exc:
                # The server's runner observes the subprocess exit code and
                # stamps the runs row terminal; CLI just reports the error. A run
                # refused before its first step is a configuration error, like
                # one that validation refuses above.
                if isinstance(exc, PipelineStartupError) and not identity_store.list_node_runs(
                    external_run_id
                ):
                    _record_startup_failure(identity_store, external_run_id, exc)
                print(f"artalized-engine run: pipeline failed: {exc}", file=sys.stderr)
                sys.exit(1)
            finally:
                # The run-scoped home directories (runner._run_home_dir and the
                # Claude directories) are shared by every node this invocation
                # executes, so they are torn down once here, after the whole
                # DAG has finished -- success or failure alike -- rather than
                # after each individual node. A run that did not finish cleanly
                # first keeps its session stores for a continuation.
                if not run_finished_cleanly:
                    _preserve_unfinished_run(unfinished_run)
                cleanup_run_home_dirs(external_run_id)
            if run_is_waiting_for_batch:
                print(f"Pipeline '{config.id}' is waiting for its batch job.")
            else:
                print(f"Pipeline '{config.id}' completed successfully.")
    except GeneratedPackRunError as exc:
        _record_startup_failure(identity_store, external_run_id, exc)
        print(f"artalized-engine run: {exc}", file=sys.stderr)
        sys.exit(1)
    except PackResolutionError as exc:
        _record_startup_failure(identity_store, external_run_id, str(exc))
        print(f"artalized-engine run: {exc}", file=sys.stderr)
        sys.exit(1)


def _replay_command(args: argparse.Namespace) -> None:
    """Run a replay worker to completion (REQ-PIPELINE-108); server use only.

    A refusal prints one machine-readable line, `replay_refused: {json}`, to
    stderr and exits 3, so the server records the named reason; any other
    failure exits 1.
    """
    from artalized_pipeline.replay_executor import ReplayWorkerError, run_replay
    from artalized_pipeline.replay_refusal import ReplayRefused

    workspace_root = Path(args.workspace).resolve()
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None or not workspace_root.is_dir():
        print(
            f"artalized-engine replay: pipeline or workspace not found: {args.pipeline}",
            file=sys.stderr,
        )
        sys.exit(1)
    try:
        with declared_pipeline_pack(workspace_root, pipeline_path, args.pack):
            result = run_replay(
                Path(args.db).resolve(),
                args.replay_run_id,
                args.source_node_run_id,
                args.samples,
                args.patch_blob,
                workspace_root=workspace_root,
                pipeline_path=pipeline_path,
                expected_definition_hash_b=args.definition_hash_b,
                pack=args.pack,
            )
    except ReplayRefused as refusal:
        print(
            "replay_refused: "
            + json.dumps({"reason_code": refusal.reason_code, "reason": refusal.reason}),
            file=sys.stderr,
        )
        sys.exit(3)
    except (ReplayWorkerError, PipelineStartupError, PackResolutionError) as error:
        print(f"artalized-engine replay: {error}", file=sys.stderr)
        sys.exit(1)
    finally:
        # The replay run's scratch homes (runner._run_home_dir and the Claude
        # directories) outlive its nodes, so they are removed with the run.
        cleanup_run_home_dirs(args.replay_run_id)
    print(f"Replay {args.replay_run_id} {result.status}: {len(result.samples)} sample(s).")


def _list_incidents_command(args: argparse.Namespace) -> None:
    """List incidents from the engine state store — headless, read-only.

    Requires no UI session and no running server: the command opens the
    SQLite state store directly, the same file the engine producer writes at
    the moment of terminal failure.
    """
    db_path = Path(args.db).resolve() if args.db else _DEFAULT_STATE_DB
    if not db_path.is_file():
        print(
            f"artalized-engine incidents: state database not found: {db_path}",
            file=sys.stderr,
        )
        sys.exit(1)

    resolved: bool | None = None
    if args.resolved:
        resolved = True
    elif args.unresolved:
        resolved = False

    store = SQLiteStateStore(db_path)
    incidents = store.list_incidents(
        run_id=args.run_id,
        pipeline_id=args.pipeline_id,
        resolved=resolved,
    )

    if args.format == "json":
        print(json.dumps(incidents, indent=2))
        return

    if not incidents:
        print("No incidents recorded.")
        return

    print(f"{len(incidents)} incident(s):")
    for incident in incidents:
        state_label = "resolved" if incident["resolved"] else "open"
        node_label = incident["node_id"] or "<run>"
        type_suffix = f" ({incident['node_type']})" if incident["node_type"] else ""
        print(
            f"  [{incident['id']}] {state_label:8s} {incident['severity']:7s} "
            f"run={incident['run_id']} pipeline={incident['pipeline_id']} "
            f"node={node_label}{type_suffix} x{incident['occurrence_count']} "
            f"last={incident['last_occurred_at']}"
        )
        print(f"      reason: {incident['failure_reason']}")
        # The escalation contract's stable identity, on the headless surface
        # too: a consumer reading the store without a server keys on the same
        # value the server puts on the wire.
        print(f"      incident key: {incident['incident_key']}")
        if incident["suggested_fix"]:
            print(f"      suggested fix: {incident['suggested_fix']}")


def _capability_invoke_command(args: argparse.Namespace) -> None:
    """Invoke a pack-declared capability handler and print its JSON envelope.

    Stdout carries only the envelope, so the calling server can parse it
    wholesale; every diagnostic goes to stderr. A failure prints a JSON error
    envelope carrying the stable ``code`` (rather than prose alone) so the
    server can forward the classification into its own error envelope without
    pattern-matching the message.
    """
    workspace_root = Path(args.workspace).resolve()
    if not workspace_root.is_dir():
        print(
            f"artalized-engine capability-invoke: workspace directory not found: {workspace_root}",
            file=sys.stderr,
        )
        sys.exit(1)

    params: dict = {}
    if args.params:
        try:
            params = json.loads(args.params)
        except json.JSONDecodeError as exc:
            print(
                f"artalized-engine capability-invoke: --params is not valid JSON: {exc}",
                file=sys.stderr,
            )
            sys.exit(1)
        if not isinstance(params, dict):
            print(
                "artalized-engine capability-invoke: --params must be a JSON object",
                file=sys.stderr,
            )
            sys.exit(1)

    try:
        envelope = invoke_capability(
            workspace_root,
            args.pack,
            args.capability,
            params,
            binding_profile=args.binding_profile,
            timeout=args.timeout,
        )
    except CapabilityInvocationError as exc:
        print(json.dumps({"error": {"code": exc.code, "message": exc.message}}))
        print(f"artalized-engine capability-invoke: {exc.message}", file=sys.stderr)
        sys.exit(1)

    print(json.dumps(envelope))


def _resolve_pipeline_command(args: argparse.Namespace) -> None:
    """Print the file a pipeline reference resolves to (REQ-EXTENSION-047).

    Gives a sandboxed script node the shared pack-layer resolver without
    importing the engine: a provenance backport handler is named by reference,
    and this is how the improver turns that reference into a runnable path.
    """
    workspace_root = Path(args.workspace).resolve()
    resolution = resolve_pipeline_reference(workspace_root, args.reference)
    if resolution is None:
        print(
            f"artalized-engine resolve-pipeline: '{args.reference}' not found; "
            f"{describe_pipeline_reference_search(workspace_root, args.reference)}",
            file=sys.stderr,
        )
        sys.exit(1)
    print(resolution.path)


def _review_pipeline_command(args: argparse.Namespace) -> None:
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(
            f"artalized-engine review: pipeline file not found: {Path(args.pipeline).resolve()}",
            file=sys.stderr,
        )
        sys.exit(1)

    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    if not workspace_root.is_dir():
        print(
            f"artalized-engine review: workspace directory not found: {workspace_root}",
            file=sys.stderr,
        )
        sys.exit(1)

    report = review_pipeline_tree(workspace_root, pipeline_path)

    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(render_human_readable(report))

    sys.exit(1 if report.fatal_count else 0)


def _render_stub_run_human(report) -> str:
    lines: list[str] = []
    lines.append(f"Stub run: {report.pipeline_id} ({report.pipeline_path})")
    lines.append(
        f"Paths: {report.covered_path_count}/{len(report.path_results)} passed "
        f"in {report.total_duration_seconds:.3f}s"
    )
    for result in report.path_results:
        marker = "PASS" if result.status == "pass" else "FAIL"
        lines.append(
            f"  [{marker}] {result.path.path_id} -> terminal(s): {list(result.actual_terminals)}"
        )
        if result.error:
            lines.append(f"         {result.error}")
    if report.unreachable_branches:
        lines.append("")
        lines.append("Unreachable declared branches (warning, non-blocking):")
        for branch in report.unreachable_branches:
            lines.append(f"  - {branch.node_id}={branch.channel}")
    if report.non_derivable_fanouts:
        lines.append("")
        lines.append("Non-derivable dynamic fan-out arity (warning, non-blocking):")
        for node_id in report.non_derivable_fanouts:
            lines.append(f"  - {node_id}")
    lines.append("")
    lines.append("PASS" if report.ok else "FAIL")
    return "\n".join(lines)


def _stub_run_command(args: argparse.Namespace) -> None:
    """Run the stubbed paths of one pipeline, resolving a generated pack's key once.

    The stubbed run drives real engine runs, so the one resolution reads file contents
    rather than trusting a remembered key.
    """
    with generation_key_scope(trust_memo=False):
        _run_stub_run(args)


def _run_stub_run(args: argparse.Namespace) -> None:
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(
            f"artalized-engine stub-run: pipeline file not found: {Path(args.pipeline).resolve()}",
            file=sys.stderr,
        )
        sys.exit(1)

    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    if not workspace_root.is_dir():
        print(
            f"artalized-engine stub-run: workspace directory not found: {workspace_root}",
            file=sys.stderr,
        )
        sys.exit(1)

    try:
        report = run_stubbed(workspace_root, pipeline_path, binding_profile=args.binding_profile)
    except PipelineStartupError as exc:
        print(f"artalized-engine stub-run: {exc}", file=sys.stderr)
        sys.exit(1)

    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(_render_stub_run_human(report))

    sys.exit(0 if report.ok else 1)


def _render_exercise_report_text(report) -> str:
    lines = [f"exercise {report.exercise}: {'PASS' if report.passed else 'FAIL'}"]
    lines.append(f"  run status: {report.run_status}")
    lines.append(f"  ran: {', '.join(report.nodes_ran) or '-'}")
    lines.append(f"  skipped: {', '.join(report.nodes_skipped) or '-'}")
    if report.run_status is None and report.engine_diagnostics:
        lines.append(f"  engine: {report.engine_diagnostics}")
    lines.append(f"  branch taken: {report.branch_taken or '-'}")
    if not report.branch_ok:
        lines.append(f"  branch: {report.branch_detail}")
    for result in report.checks:
        if not result.passed:
            lines.append(f"  check failed ({result.check['type']}): {result.detail}")
    return "\n".join(lines)


def _absolute_command(command: str) -> str:
    """``command`` with a relative program path resolved against the current directory.

    The program runs with the scratch repo as its working directory, so a path
    relative to where the operator typed it would otherwise not be found. A bare
    program name (found on ``PATH``) is left alone.
    """
    words = shlex.split(command)
    if words and "/" in words[0]:
        # Not `resolve()`: a venv interpreter is a symlink whose own path selects the venv.
        words[0] = os.path.abspath(words[0])
    return shlex.join(words)


def _brokered_exercise_run(args: argparse.Namespace, broker: Path, prog: str) -> int:
    """Have the engine outside the sandbox run the exercise this confined step asks for.

    The engine never runs the exercise's checks, which are shell commands; they run here.
    """
    from .exercise_broker import request_exercise
    from .exercise_run import assert_finished_run

    unsupported = [
        option
        for option, used in (
            ("--all", args.all),
            ("--prepare", bool(args.prepare)),
        )
        if used
    ]
    if unsupported or args.name is None or not args.workspace or not args.scratch_root:
        reason = ", ".join(unsupported) or "a run without a name, --workspace or --scratch-root"
        print(f"{prog}: not possible inside the sandbox: {reason}", file=sys.stderr)
        return 1
    pipeline_path = Path(args.pipeline).resolve()
    workspace_root = Path(args.workspace).resolve()
    answer = request_exercise(
        broker,
        {
            "pipeline": str(pipeline_path),
            "name": args.name,
            "workspace": str(workspace_root),
            "scratch_root": str(Path(args.scratch_root).resolve()),
            "binding_profile": args.binding_profile,
            "overlays": [str(Path(overlay).resolve()) for overlay in args.overlay],
            "pack": args.pack,
            "pack_pipeline_id": args.pack_pipeline_id,
        },
    )
    print(answer.stderr, end="", file=sys.stderr)
    if answer.exit_code != 0:
        return answer.exit_code
    records = json.loads(answer.stdout)
    if not args.no_assert:
        report = assert_finished_run(
            records[0],
            workspace_root,
            pipeline_path,
            args.binding_profile,
            args.pack,
            args.pack_pipeline_id,
        )
        records = [report.to_dict()]
    print(json.dumps(records, indent=2, default=str))
    return 0 if all(record["passed"] for record in records) else 1


def _exercise_command(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    from .exercise_broker import broker_socket
    from .exercise_run import (
        chain_preparations,
        command_preparation,
        disable_commit_signing,
        run_exercise,
    )
    from .exercises import ExerciseError, load_exercises

    if args.exercise_command not in ("list", "run"):
        parser.parse_args(["exercise", "--help"])
        return
    prog = f"artalized-engine exercise {args.exercise_command}"
    broker = broker_socket()
    if args.exercise_command == "run" and broker is not None:
        sys.exit(_brokered_exercise_run(args, broker, prog))
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(f"{prog}: pipeline file not found: {Path(args.pipeline).resolve()}", file=sys.stderr)
        sys.exit(1)
    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    if not workspace_root.is_dir():
        print(f"{prog}: workspace directory not found: {workspace_root}", file=sys.stderr)
        sys.exit(1)

    try:
        with declared_pipeline_pack(
            workspace_root, pipeline_path, args.pack, args.pack_pipeline_id
        ):
            config = validate_pipeline_startup(workspace_root, pipeline_path)
        exercises = load_exercises(pipeline_path, config.id).exercises
        if args.exercise_command == "list":
            rows = [
                {
                    "name": exercise.name,
                    "branch": exercise.branch,
                    "mode": exercise.mode,
                    "intent": exercise.intent,
                    "binding_profile": exercise.binding_profile,
                    "inputs": exercise.trigger_inputs,
                    "snapshot_commits": exercise.recipe.commits if exercise.recipe else None,
                }
                for exercise in exercises.values()
            ]
            if args.format == "json":
                print(json.dumps(rows, indent=2))
            else:
                for row in rows:
                    print(
                        f"{row['name']}  branch={row['branch'] or '-'}  "
                        f"mode={row['mode'] or '-'}  inputs={sorted(row['inputs'])}"
                    )
            return
        if args.all == (args.name is not None):
            print(f"{prog}: give exactly one of <name> or --all", file=sys.stderr)
            sys.exit(1)
        names = list(exercises) if args.all else [args.name]
        reports = [
            run_exercise(
                workspace_root,
                pipeline_path,
                name,
                binding_profile=args.binding_profile,
                keep_workspace=args.keep_workspace,
                scratch_root=Path(args.scratch_root).resolve() if args.scratch_root else None,
                assert_outcomes=not args.no_assert,
                overlays=[Path(overlay).resolve() for overlay in args.overlay],
                prepare=chain_preparations(
                    ([disable_commit_signing] if args.unsigned_commits else [])
                    + [
                        command_preparation(
                            _absolute_command(command),
                            {
                                "ARTALIZED_EXERCISE": name,
                                "ARTALIZED_EXERCISE_PIPELINE": str(pipeline_path),
                            },
                        )
                        for command in args.prepare
                    ]
                ),
                pack=args.pack,
                pack_pipeline_id=args.pack_pipeline_id,
            )
            for name in names
        ]
    except (PipelineStartupError, ExerciseError, PackResolutionError) as exc:
        print(f"{prog}: {exc}", file=sys.stderr)
        sys.exit(1)

    if args.format == "json":
        print(json.dumps([report.to_dict() for report in reports], indent=2, default=str))
    else:
        print("\n".join(_render_exercise_report_text(report) for report in reports))
    sys.exit(0 if all(report.passed for report in reports) else 1)


def _render_stub_coverage_human(result) -> str:
    lines: list[str] = []
    lines.append(f"Coverage artifact: {result.artifact.pipeline_id}")
    lines.append(f"Paths: {len(result.artifact.paths)}")
    if not result.findings:
        lines.append("No changes since the last generation.")
    for finding in result.findings:
        lines.append(
            f"  [{finding.kind}] {finding.path_id}"
            + (f" -- {finding.detail}" if finding.detail else "")
        )
    if result.artifact.non_derivable_fanouts:
        lines.append("")
        lines.append("Non-derivable dynamic fan-out arity:")
        for node_id in result.artifact.non_derivable_fanouts:
            lines.append(f"  - {node_id}")
    return "\n".join(lines)


def _stub_coverage_generate_command(args: argparse.Namespace) -> None:
    """Generate one pipeline's stub-coverage artifact, resolving a generated pack's key once.

    Every script node's validation resolves its pack, and each resolution would otherwise
    digest the generated pack's whole input set again. Coverage never starts a run, so the
    remembered key is trusted.
    """
    with generation_key_scope():
        _run_stub_coverage_generate(args)


def _run_stub_coverage_generate(args: argparse.Namespace) -> None:
    pipeline_path = _resolve_pipeline_file(args.pipeline, args.workspace)
    if pipeline_path is None:
        print(
            f"artalized-engine stub-coverage-generate: pipeline file not found: "
            f"{Path(args.pipeline).resolve()}",
            file=sys.stderr,
        )
        sys.exit(1)

    workspace_root = Path(args.workspace).resolve() if args.workspace else pipeline_path.parent
    if not workspace_root.is_dir():
        print(
            f"artalized-engine stub-coverage-generate: workspace directory not found: "
            f"{workspace_root}",
            file=sys.stderr,
        )
        sys.exit(1)

    output_path = Path(args.output).resolve() if args.output else None
    try:
        result = generate_and_write(
            workspace_root,
            pipeline_path,
            binding_profile=args.binding_profile,
            output=output_path,
        )
    except PipelineStartupError as exc:
        print(f"artalized-engine stub-coverage-generate: {exc}", file=sys.stderr)
        sys.exit(1)

    if args.format == "json":
        print(json.dumps(result.to_dict(), indent=2))
    else:
        print(_render_stub_coverage_human(result))

    sys.exit(0)


def _check_efficiency_command(args: argparse.Namespace) -> None:
    """Report the handbook rules a pipeline definition breaks; exit 1 on any error-level finding."""
    pipeline_path = Path(args.pipeline)
    contracts_root = Path(args.contracts_root).resolve() if args.contracts_root else None
    try:
        findings = check_pipeline_file(pipeline_path, contracts_root)
    except EfficiencyCheckError as exc:
        print(f"artalized-engine check-efficiency: {exc}", file=sys.stderr)
        sys.exit(2)
    renderers = {"text": render_text, "json": render_json, "json-line": render_json_line}
    print(renderers[args.format](findings))
    sys.exit(1 if has_error(findings) else 0)


if __name__ == "__main__":
    main()

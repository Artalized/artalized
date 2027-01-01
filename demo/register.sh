#!/usr/bin/env bash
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
# Registers the demo pipeline with the running Artalized server.
#
# Reads the session token from the Linux system keyring (written there by the UI
# after a successful login). Must be run while the server is running and the UI
# is logged in.
#
# Usage:
#   ./demo/register.sh [--token <token>] [--id-token <token>] [--no-auth]
#
# Options:
#   --token <token>   Provide the session token directly (skips keyring lookup).
#                     Find it in: secret-tool lookup artalized.session_token ''
#   --id-token <token>  Authenticate with an ID token instead of resuming a session.
#                     Use with a server started with --dev-identities, passing one of
#                     the fixture tokens, so registration needs no prior UI login while
#                     authentication stays on.
#   --no-auth         No-auth mode: skip the session-token requirement. The server
#                     must be running with no-auth mode active (server.json "no_auth": true
#                     or `scripts/start-server.sh --no-auth`) so it accepts the anonymous resume.
#
# The script prints the registered pipeline_id on success.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# The server guarantees dev.json at ${REPO_ROOT}/.artalized/dev.json (AC-001/AC-002).
DEV_JSON="${REPO_ROOT}/.artalized/dev.json"
PROJECT_NAME="Artalized Demo"
# The demo workspace is a scratch repo, so anonymous registration fits it.
IGNORE_MODE="${ARTALIZED_DEMO_IGNORE_MODE:-local-exclude}"
# Opt-in: keep the project's configuration outside the repository (REQ-CLI-025). An absolute path;
# registering with it pairs with ignore_mode "external", so the ignore mode is left to the server.
CONFIG_ROOT="${ARTALIZED_DEMO_CONFIG_ROOT:-}"

# AC-005: read workspace config from dev.json; fail fast if absent so the
# error message names the correct remediation step.
if [[ ! -f "$DEV_JSON" ]]; then
    echo "ERROR: ${DEV_JSON} not found." >&2
    echo "" >&2
    echo "Please start the server first so the config is created:" >&2
    echo "  demo/launch.sh" >&2
    echo "  (or: scripts/start-server.sh)" >&2
    exit 1
fi

SERVER_PORT="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['port'])")"
DEMO_DIR="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['workspace_path'])")"
SERVER_URL="ws://127.0.0.1:${SERVER_PORT}"
PIPELINE_CONFIGS=(
    # Scenario pipelines — multi-construct integration flows (REQ-PIPELINE-043 AC-002)
    # Note: development/tests/*.yaml are test scenario scripts (artalized test runner),
    # not pipeline definitions — they are deployed by setup.sh but not registered here.
    ".artalized/pipelines/development.yaml"
    ".artalized/pipelines/sub-validate.yaml"
    # REQ-PIPELINE-062: scoped-review-fanout demonstrates a fan-out interior
    # `pipeline` node scoped by ${item.value}; scoped-review is the
    # subpipeline it invokes once per branch.
    ".artalized/pipelines/scoped-review.yaml"
    ".artalized/pipelines/scoped-review-fanout.yaml"
    ".artalized/pipelines/hitl-dialogue.yaml"
    # Explicit node interaction model (REQ-PIPELINE-051): draft_patch declares
    # an output contract, gate is a `type: review` human approve/reject node.
    ".artalized/pipelines/review-gate.yaml"
    # Review gate decision form (REQ-PIPELINE-129): check_recipe declares
    # `produces.decision_form`, so the review panel renders per-row choices.
    ".artalized/pipelines/decision-form.yaml"
    ".artalized/pipelines/agent-dialogue.yaml"
    ".artalized/pipelines/inline-prompt-agent.yaml"
    ".artalized/pipelines/agent-streaming.yaml"
    # An agent node declaring `capabilities.credentials: [GH_TOKEN]` beside one
    # declaring nothing: only the declaring node is conveyed the credential.
    ".artalized/pipelines/agent-credentials.yaml"
    # Terminal-triggered ambient invocation context (REQ-CLI-018): a run
    # started with `ai terminal-context` executes in the caller's worktree.
    ".artalized/pipelines/terminal-context.yaml"
    # Declarative `when` gate with skip-and-prune (REQ-PIPELINE-021): the
    # `publish` node is gated on config.enable_optional_stage and is skipped
    # (with its `announce` descendant) against the demo config.
    ".artalized/pipelines/when-skip.yaml"
    # REQ-EXTENSION-034: config-scope counterpart of when-skip above. The
    # `preview_publish` node is gated on config.enable_preview_stage, a
    # setting this pipeline declares itself in its sibling
    # when-skip-config.config.json file rather than the workspace's
    # .artalized/config.json, and is skipped (with its `announce` descendant)
    # against that file's shipped default.
    ".artalized/pipelines/when-skip-config.yaml"
    # Static fan-out with an aggregated output. init.sh also seeds its run
    # history for the pipeline audit (REQ-PIPELINE-151).
    ".artalized/pipelines/fanout-merge.yaml"
    # Bounded retry (REQ-EXTENSION-026): a node-level `retry:` block on
    # `validate` re-enters at `prepare` up to twice more while its own
    # typed output stays truthy, then falls through to `publish`.
    ".artalized/pipelines/bounded-retry.yaml"
    # Deterministic edge condition (REQ-EXTENSION-026): a single consumer's
    # edge is gated on an upstream node's own typed output, evaluated at
    # edge-traversal time rather than once at startup like `when-skip`.
    ".artalized/pipelines/conditional-edge.yaml"
    # Continue a failed run (REQ-PIPELINE-134): `publish` fails until a file exists; after
    # creating it, `artalized runs continue <run-id>` reuses `prepare` and runs the rest.
    ".artalized/pipelines/continue-failed-run.yaml"
    # Hand a failed run to the AI helper (REQ-PLATFORM-083): `deploy` fails on a typo in its script;
    # `artalized runs fix <run-id>` proposes the diff, approving it applies it, then `runs continue`.
    ".artalized/pipelines/failing-script-fix.yaml"
    # Start from existing work (REQ-PIPELINE-136): `demo/scripts/enter_demo_write_work.py` writes
    # work done outside any run; the pipeline's state probe finds it, `artalized run
    # enter-existing-work` is refused as `work_exists` and `--enter` starts at `report`.
    ".artalized/pipelines/enter-existing-work.yaml"
    # Per-item executions of a fan-out's interior nodes (REQ-BUG-021): draft and
    # check run once per language, and the gated fix runs for one language only.
    ".artalized/pipelines/fan-out-item-runs.yaml"
    # Flat orchestration (REQ-PIPELINE-126): an empty dynamic fan-out is zero
    # branches, a script routes on its exit code and returns typed outputs, a
    # gate takes its declared outcome in a non-interactive run, and a node
    # ends the run with a status and a message.
    ".artalized/pipelines/flat-orchestration.yaml"
    # Native incident store: flaky_deploy fails terminally so the
    # engine records a per-run deduplicated incident; inspect via
    # `artalized-engine incidents` or the run monitor's failure detail.
    ".artalized/pipelines/incident-store.yaml"
    # Incident escalation source: fails terminally so an escalation consumer
    # has an incident to hand to a feedback workflow.
    ".artalized/pipelines/incident-escalation.yaml"
    # Actionable failure reasons (REQ-PIPELINE-056): precheck's routed non-zero
    # exit is control flow, deploy's unrouted one is terminal and records its
    # captured stderr as the node failure reason.
    ".artalized/pipelines/failure-reasons.yaml"
    # Agent Watchdog (REQ-PIPELINE-060): deploy fails terminally and the
    # pipeline-level `watchdog:` block's bound recovery skill repairs it, so
    # the run proceeds to announce instead of failing (recovery succeeds).
    ".artalized/pipelines/agent-watchdog.yaml"
    # Sibling scenario: the recovery skill signals low confidence, so the
    # engine's confidence gate does not clear and the run still fails
    # terminally -- but the incident it records also carries the watchdog's
    # own diagnosis, action, and outcome.
    ".artalized/pipelines/agent-watchdog-unrecoverable.yaml"
    # Environmental failure (REQ-PIPELINE-113): the failing node's cause is a
    # rejected git credential, so the failure class skips Agent Watchdog
    # recovery and no repair run starts.
    ".artalized/pipelines/agent-watchdog-environmental.yaml"
    # Watchdog integration (REQ-PIPELINE-123): a proven repair-pipeline repair leaves a
    # finding, and once the run ends the server starts the named integration pipeline
    # when the operator setting `watchdog_integration` is on -- see
    # demo/scripts/watchdog_integration_demo.py and doc/demo.md.
    ".artalized/pipelines/agent-watchdog-integration.yaml"
    # REQ-PIPELINE-125: a script node's `reference:` document reaches the watchdog's
    # repair pipeline when the node fails -- see demo/scripts/script_reference_demo.py.
    ".artalized/pipelines/script-reference.yaml"
    # Autonomous Pipeline Monitor demo target (REQ-PLATFORM-030): a small,
    # deterministic pipeline demo/scripts/monitor-demo.py triggers as the
    # monitor's TARGET run -- see that script and doc/demo.md.
    ".artalized/pipelines/monitor-target-example.yaml"
    # Node replay (REQ-PIPELINE-108): one `workspace` and one `external` node;
    # demo/scripts/replay_demo.py replays the external one to show the refusal.
    ".artalized/pipelines/replay-target.yaml"
    # Pipeline improver demo target (REQ-PLATFORM-052): a tiny script-only
    # pipeline with one obvious rulebook violation --
    # demo/scripts/pipeline_improver_demo.py points the improver at it --
    # see doc/demo.md.
    ".artalized/pipelines/improver-target-example.yaml"
    # Skill to pipeline (REQ-PLATFORM-053): generates a pipeline from a small demo
    # skill and vets it against the skill's measured baseline --
    # demo/scripts/skill_to_pipeline_demo.py stages the skill and triggers it --
    # see doc/demo.md.
    ".artalized/pipelines/skill-to-pipeline-example.yaml"
    # Editor Fix Helper targets (REQ-UI-104) -- fix-helper-schema-example,
    # fix-helper-edge-example and fix-helper-nonclearing-example -- are
    # deliberately NOT listed here: each is broken on purpose (a schema error, an
    # unknown-node reference), so the server would refuse to register it. demo/setup.sh
    # copies them into .artalized/pipelines/ and
    # demo/scripts/editor_fix_helper_demo.py hands each to the
    # `editor-fix-helper` pipeline, which the artalized pack registers.
    # Named base session (REQ-PIPELINE-078): apply's base_session: plan skips
    # note's aside and resumes plan's session directly -- see doc/demo.md and
    # the reference pack's example-base-session for the single-construct
    # isolation of the same field.
    ".artalized/pipelines/shared-context-base.yaml"
    # Forked sessions (REQ-PIPELINE-083): three review branches and a verdict
    # fork prepare's session in an isolated agent environment -- see
    # doc/demo.md and the reference pack's example-fork-session.
    ".artalized/pipelines/forked-review.yaml"
    # Per-node token usage / reported cost / served model (REQ-PIPELINE-076):
    # two agent nodes of visibly different sizes plus a script node that
    # reports no usage at all -- demonstrates both live accumulation
    # (AC-004) and the absent-vs-zero distinction (AC-005) in the run
    # monitor.
    ".artalized/pipelines/node-usage.yaml"
    # Output-schema retry (REQ-PIPELINE-082): summarise's first invocation
    # fails schema validation, and the engine's AC-008 bounded retry
    # re-invokes it; both attempts append their own node_run_usage ledger
    # row, so the run monitor shows an "x2" invocation badge and a
    # per-attempt breakdown.
    ".artalized/pipelines/output-schema-retry.yaml"
    # Cross-boundary base session (REQ-PIPELINE-079): sub's base_session: plan
    # hands plan's session down across the nested-run boundary to the callee,
    # which declares a `type: session, source: caller` input -- see
    # doc/demo.md and the reference pack's example-pipeline-base-session for
    # the single-construct isolation of the same field.
    ".artalized/pipelines/handed-down-session.yaml"
    ".artalized/pipelines/handed-down-session-callee.yaml"
    # Deep-audit target (REQ-PIPELINE-152): a script, an agent, a nested
    # sub-validate sub-run and a watchdog-recovered node. demo/init.sh records its
    # run history; `artalized deep-audit plan deep-audit-target --suspects` plans
    # the audit, and once approved the artalized/run-auditor pipeline (registered
    # with the artalized pack below) judges the chosen nodes -- see doc/demo.md.
    ".artalized/pipelines/deep-audit-target.yaml"
    # Audit-patch target (REQ-PIPELINE-109): a script with a wrong total and an agent with a
    # wasteful brief. `artalized audit-patch` turns their deep-audit findings into one proven and
    # one unproven patch, authored by artalized/audit-patch-author, which the artalized pack
    # below registers -- see doc/demo.md.
    ".artalized/pipelines/audit-patch-target.yaml"
    # Callee for the reference pack's own example-pipeline-base-session: a
    # `pipeline:` node reference only resolves against this workspace-level
    # pipelines/ directory, never a sibling pack's own pipelines/.
    ".artalized/pipelines/example-pipeline-base-session-callee.yaml"
)
# Packs whose pipelines the server registers as a consequence of installing them.
# Nothing enumerates what each pack ships: `install_packs` walks the pack's own
# `pipelines/` directory, so a pack that gains or drops a pipeline is reflected
# here with no change to this script. This also covers REQ-CLI-020's
# name-resolution demo (reference, git-ops, and artalized packs installed
# together alongside the user-owned pipelines above, so `ai commit` and
# `ai git-ops:commit` both resolve with no project alias needed).
# github-ops ships open-pull-request (REQ-PACK-023); it reaches GitHub
# through gh, so the offline demo drives its scripts with
# demo/scripts/github_ops_demo.py instead (see doc/demo.md).
DEMO_PACKS=(
    reference
    noop
    # git-ops and github-ops are not first-party, per REQ-PACK-024: setup.sh declared
    # them by their signed release origin and installed them into the workspace's
    # .artalized/packs-fetched/. Naming them here registers the pipelines that
    # installed copy ships; the server re-checks each declaration's signature
    # against the workspace's trusted Artalized publisher key. No parenthesis
    # may appear inside this array: the pipeline test suite parses it with a
    # regular expression that ends at the first closing one.
    git-ops
    github-ops
    artalized
)

TOKEN=""
ID_TOKEN=""
NO_AUTH=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --token)
            TOKEN="$2"
            shift 2
            ;;
        --id-token)
            ID_TOKEN="$2"
            shift 2
            ;;
        --no-auth)
            NO_AUTH=1
            shift
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

if [[ -z "$TOKEN" && -z "$ID_TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    # flutter_secure_storage on Linux stores all keys as a single JSON blob
    # under one libsecret item with attribute account=<APP_ID>.secureStorage.
    _KEYRING_JSON="$(secret-tool lookup account 'com.artalized.artalized_ui.secureStorage' 2>/dev/null || true)"
    if [[ -n "$_KEYRING_JSON" ]]; then
        TOKEN="$(echo "$_KEYRING_JSON" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('artalized.session_token',''))" 2>/dev/null || true)"
    fi
fi

if [[ -z "$TOKEN" && -z "$ID_TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    echo "No session token found." >&2
    echo "" >&2
    echo "Please either:" >&2
    echo "  1. Log in via the UI first (UI writes the token to the system keyring)" >&2
    echo "  2. Pass it directly: ./demo/register.sh --token <your-token>" >&2
    echo "  3. Run against a no-auth server: ./demo/register.sh --no-auth" >&2
    echo "  4. Run against a --dev-identities server: ./demo/register.sh --id-token <fixture-token>" >&2
    echo "" >&2
    echo "To inspect the keyring manually:" >&2
    echo "  secret-tool lookup account 'com.artalized.artalized_ui.secureStorage'" >&2
    exit 1
fi

PIPELINE_CONFIGS_JSON=$(printf '%s\n' "${PIPELINE_CONFIGS[@]}" | jq -R . | jq -sc .)
DEMO_PACKS_JSON=$(printf '%s\n' "${DEMO_PACKS[@]}" | jq -R . | jq -sc .)

# An ID token authenticates (`auth`); a session token resumes (`resume`). Built
# here so the heredoc below sends one pre-encoded envelope either way.
if [[ -n "$ID_TOKEN" ]]; then
    AUTH_JSON=$(jq -nc --arg t "$ID_TOKEN" '{type:"auth", id_token:$t}')
else
    AUTH_JSON=$(jq -nc --arg t "$TOKEN" '{type:"resume", session_token:$t}')
fi

# Run from the server project so `uv run` picks up its `websockets` dependency
# (the repo root has no pyproject.toml).
cd "$REPO_ROOT/server"
uv run python - <<PYEOF
import asyncio
import json
import sys
import websockets

async def recv_reply(ws):
    # The server multiplexes unsolicited broadcasts (e.g. the HitLPoller's 1s
    # hitl.pending re-broadcast for any open HITL run) onto the same socket as
    # request/reply traffic. Request replies use underscore type names
    # (auth_ok, project_added, pipelines_list, pipeline_registered, error);
    # broadcasts use dotted names (hitl.pending, node.output_chunk, ...). Skip
    # dotted broadcasts so a stray one is never mistaken for a reply.
    while True:
        message = json.loads(await ws.recv())
        if "." not in str(message.get("type", "")):
            return message


async def install_demo_packs(ws, project_id):
    """Install the demo's packs, which registers the pipelines they ship.

    Nothing here names a pack pipeline. Re-running reconciles: a pipeline the
    pack still ships keeps its existing registration and identity, one it has
    dropped stops being listed.
    """
    await ws.send(json.dumps({
        "type": "install_packs",
        "project_id": project_id,
        "packs": $DEMO_PACKS_JSON,
    }))
    response = await recv_reply(ws)
    if response.get("type") != "packs_installed":
        print(f"Pack installation failed: {response}", file=sys.stderr)
        sys.exit(1)
    print(
        f"Packs installed: {', '.join(response['packs_installed'])} "
        f"({response['pipelines_registered']} pipeline(s) registered)"
    )
    # A pipeline that fails validation is reported per pipeline and skipped; the
    # rest of its pack still registers, so this is a warning, not an abort.
    for error in response.get("pipeline_errors", []):
        print(
            f"WARNING: pack '{error['pack']}' pipeline '{error['pipeline']}' "
            f"was not registered: {error['reason']}",
            file=sys.stderr,
        )


async def resolve_project_id(ws):
    """Look up the demo project's id, needed to install packs into it."""
    await ws.send(json.dumps({"type": "list_projects"}))
    response = await recv_reply(ws)
    if response.get("type") != "projects_list":
        print(f"Failed to list projects: {response}", file=sys.stderr)
        sys.exit(1)
    for project in response.get("projects", []):
        if project.get("workspace_path") == "$DEMO_DIR":
            return project["id"]
    print(f"Demo project not found at $DEMO_DIR", file=sys.stderr)
    sys.exit(1)


async def register():
    configs = $PIPELINE_CONFIGS_JSON
    async with websockets.connect("$SERVER_URL") as ws:
        await ws.send('''$AUTH_JSON''')
        auth = await recv_reply(ws)
        if auth.get("type") != "auth_ok":
            msg = auth.get("error", "unknown error")
            print(
                f"Authentication failed — {msg}. Log in via the Flutter UI "
                "(or pass --id-token against a --dev-identities server) and re-run.",
                file=sys.stderr,
            )
            # Exit code 2 signals an expired/invalid session so callers can
            # distinguish this from other failures and degrade gracefully.
            sys.exit(2)

        # REQ-PIPELINE-153: the reference pack may be granted the demo's declared repository.
        # The pack is recorded under its bare directory name, the identity its pipelines resolve to.
        await ws.send(json.dumps({
            "type": "pack_grant_add",
            "capability": "repositories",
            "pack": "reference",
        }))
        grant_reply = await recv_reply(ws)
        if grant_reply.get("type") != "pack_grant_added":
            print(
                f"Pack grant not applied: {grant_reply.get('error', grant_reply)}",
                file=sys.stderr,
            )

        # Project registration — idempotent: an existing name or workspace path
        # surfaces as a name/workspace_path-field error, which we treat as a
        # successful no-op so re-running the demo launch does not fail.
        await ws.send(json.dumps({
            "type": "add_project",
            "name": "$PROJECT_NAME",
            "workspace_path": "$DEMO_DIR",
            **({"config_root": "$CONFIG_ROOT"} if "$CONFIG_ROOT" else {"ignore_mode": "$IGNORE_MODE"}),
        }))
        project_response = await recv_reply(ws)
        if project_response.get("type") == "project_added":
            project_id = project_response["id"]
            print(
                f"Project registered: {project_id} "
                f"({project_response['name']} -> {project_response['workspace_path']})"
            )
            print(f"Ignore mode: {project_response.get('ignore_mode')}")
            print(f"Config root: {project_response.get('config_root')}")
            for warning in project_response.get("warnings", []):
                print(f"WARNING: {warning}")
        elif (
            project_response.get("type") == "error"
            and project_response.get("field") in ("name", "workspace_path")
        ):
            print(
                f"Project already registered: {project_response.get('message')}"
            )
            project_id = await resolve_project_id(ws)
        else:
            print(
                f"Project registration failed: {project_response}",
                file=sys.stderr,
            )
            sys.exit(1)

        await install_demo_packs(ws, project_id)

        # Pipeline registration — idempotent: skip when a pipeline with the
        # same workspace + config is already registered. The pipeline registry
        # itself is not idempotent (each register call mints a new UUID), so
        # we filter client-side to keep the demo state stable across reruns.
        await ws.send(json.dumps({"type": "list_pipelines"}))
        list_response = await recv_reply(ws)
        if list_response.get("type") != "pipelines_list":
            print(
                f"Failed to list pipelines: {list_response}", file=sys.stderr
            )
            sys.exit(1)
        existing = {
            (p["workspace_path"], p["pipeline_config"])
            for p in list_response.get("pipelines", [])
        }

        for pipeline_config in configs:
            if ("$DEMO_DIR", pipeline_config) in existing:
                print(
                    f"Pipeline already registered: {pipeline_config} "
                    f"(skipping)"
                )
                continue
            await ws.send(json.dumps({
                "type": "register_pipeline",
                "workspace": "$DEMO_DIR",
                "pipeline_config": pipeline_config,
            }))
            response = await recv_reply(ws)
            if response.get("type") == "pipeline_registered":
                print(f"Pipeline registered: {response['pipeline_id']} ({pipeline_config})")
            else:
                print(f"Registration failed for {pipeline_config}: {response}", file=sys.stderr)
                sys.exit(1)

asyncio.run(register())
PYEOF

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
# Sets up the Artalized demo workspace at the path declared in .artalized/dev.json.
#
# Usage:
#   ./demo/setup.sh [--clean]
#
# Options:
#   --clean   Remove the workspace declared in .artalized/dev.json before recreating it.
#             An external config root (see below) is never removed.
#
# Environment:
#   ARTALIZED_DEMO_CONFIG_ROOT   Absolute path. Keeps the demo project's configuration outside
#                                the workspace: deploy, install-packs and every pipeline,
#                                mock-workflow, binding, contract and node copy target this path,
#                                and no .artalized/ directory is created in the workspace.
#                                demo/register.sh must see the same value. Unset, the
#                                configuration lives in <workspace>/.artalized/ as before.
#
# Steps performed:
#   1. Read workspace_path from .artalized/dev.json (exit non-zero if absent)
#   2. (Re)create the workspace directory
#   3. Deploy the Artalized workspace framework (.artalized/)
#   4. Declare the demo's workflow packs (first-party packs resolved from
#      the platform pack source rather than installed; git-ops and github-ops
#      installed from their signed GitHub Releases, with the Artalized publisher
#      trusted). Fetching the releases needs network access.
#   5. Copy demo pipeline config and scripts
#
# After this script completes, add the project in the UI:
#   Path: <workspace_path from dev.json>
#
# Then register the pipeline by running:
#   ./demo/register.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# The server guarantees dev.json at ${REPO_ROOT}/.artalized/dev.json (AC-001/AC-002).
DEV_JSON="${REPO_ROOT}/.artalized/dev.json"

CLEAN=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --clean) CLEAN=1; shift ;;
        *) echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

# Nearly every demo pipeline starts with a script node, and every script node
# runs inside the extension sandbox, so an unusable sandbox breaks the demo at
# its first node. Surface it here as one actionable message instead.
python3 "${REPO_ROOT}/scripts/check-sandbox.py"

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

DEMO_DIR="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['workspace_path'])")"

# One config target serves every write below: the external root when the opt-in
# variable is set, else the in-repo default. Engine subcommands that locate the
# configuration take the same target through the global --config-root flag, which
# is omitted for the default so that run is unchanged.
CONFIG_ROOT="${ARTALIZED_DEMO_CONFIG_ROOT:-}"
ENGINE_ROOT_ARGS=()
if [[ -n "$CONFIG_ROOT" ]]; then
    if [[ "$CONFIG_ROOT" != /* ]]; then
        echo "ERROR: ARTALIZED_DEMO_CONFIG_ROOT must be an absolute path (got '${CONFIG_ROOT}')." >&2
        exit 1
    fi
    CONFIG_TARGET="$CONFIG_ROOT"
    ENGINE_ROOT_ARGS=(--config-root "$CONFIG_TARGET")
else
    CONFIG_TARGET="$DEMO_DIR/.artalized"
fi

# REQ-SECURITY-012: the reference pipeline example-publish-branch publishes to the demo
# workspace's `origin`, a local bare repository kept beside the workspace so the demo needs no
# network. The workspace is the repository's own root, never a directory inside another checkout.
ORIGIN_DIR="${DEMO_DIR}-origin.git"
# REQ-PIPELINE-153: a second repository the reference example-repositories pipeline is granted. It
# sits beside the workspace, never inside it, because the declaration refuses an overlapping path.
COMPANION_DIR="${DEMO_DIR}-planning"

if [[ "$CLEAN" -eq 1 ]]; then
    echo "Removing existing demo workspace at ${DEMO_DIR}..."
    rm -rf "$DEMO_DIR" "$ORIGIN_DIR" "$COMPANION_DIR"
fi

# Use the engine from the unified dev venv (no uv run). Wire the venv if a
# standalone setup runs before the server has been launched.
ENGINE="${REPO_ROOT}/.venv/bin/artalized-engine"
if [[ ! -x "$ENGINE" ]]; then
    echo "Wiring the unified dev venv (scripts/dev-setup.sh)..."
    "${REPO_ROOT}/scripts/dev-setup.sh"
fi

echo "Creating demo workspace at $DEMO_DIR..."
mkdir -p "$DEMO_DIR"

echo "Configuring the demo workspace origin (local bare repository ${ORIGIN_DIR})..."
[[ -d "$ORIGIN_DIR" ]] || git init --bare -q "$ORIGIN_DIR"
if [[ "$(git -C "$DEMO_DIR" rev-parse --show-toplevel 2>/dev/null)" != "$(cd "$DEMO_DIR" && pwd -P)" ]]; then
    git -C "$DEMO_DIR" init -q
fi
git -C "$DEMO_DIR" remote get-url origin >/dev/null 2>&1 \
    || git -C "$DEMO_DIR" remote add origin "$ORIGIN_DIR"

echo "Deploying Artalized workspace framework..."
"$ENGINE" ${ENGINE_ROOT_ARGS[@]+"${ENGINE_ROOT_ARGS[@]}"} deploy "$DEMO_DIR"

# The reference, noop and artalized packs are first-party: they ship
# with the platform and resolve from its own packs/ at run time, so there is
# nothing to install and no workspace copy that could drift from the source
# (REQ-PLATFORM-031). An edit to packs/<pack>/ takes effect on the next run
# with no reinstall, and naming one on `install-packs --packs` is an error.
#
# git-ops and github-ops are not (REQ-PACK-024): each lives in its own repository
# (Artalized/git-ops, Artalized/github-ops) and is released there as a signed
# .tar.gz. The demo declares the ready-to-copy block each release publishes,
# kept in demo/released-packs.json, and trusts the Artalized publisher key from
# demo/trusted-publishers.json, so the install below fetches both artifacts over
# HTTPS, checks their sha256 and publisher signature before unpacking anything,
# and installs them under .artalized/packs-fetched/ with the signature recorded
# as verified. An edit to either pack is made, and released, in its own
# repository. Only a pack declaring an origin in .artalized/dependencies.json is
# installed, and the install prunes any stale first-party copy an older demo
# workspace left behind. A workspace that already holds a declared pack gets the
# revision report instead: install-packs
# compares each declaration against .artalized/pack-installs.json and names
# every upgrade and downgrade, applying neither until --packs names the pack.
# Naming the pack is not the last word either. An update whose node contracts
# break the installed ones -- a removed node, a removed or newly required output
# field, a narrowed output type, a changed input declaration, or a contract that
# changed into something unreadable -- is refused before any byte is written,
# with a summary naming every affected node, and
# exits non-zero. `install-packs <workspace> --packs <pack>
# --allow-breaking-update` is what applies it anyway, scoped to the packs that
# invocation names.
#
echo "Declaring the demo's workflow packs..."
python3 "$REPO_ROOT/demo/scripts/declare_demo_packs.py" \
    --repo-root "$REPO_ROOT" \
    "$CONFIG_TARGET/dependencies.json"

echo "Trusting the Artalized publisher key..."
cp "$REPO_ROOT/demo/trusted-publishers.json" "$CONFIG_TARGET/trusted-publishers.json"

echo "Installing the released packs (first-party packs need no install)..."
"$ENGINE" ${ENGINE_ROOT_ARGS[@]+"${ENGINE_ROOT_ARGS[@]}"} install-packs "$DEMO_DIR"

echo "Copying scenario pipeline config..."
mkdir -p "$CONFIG_TARGET/pipelines/development/tests"
cp "$REPO_ROOT/demo/pipelines/development.yaml" \
    "$CONFIG_TARGET/pipelines/development.yaml"
cp "$REPO_ROOT/demo/pipelines/sub-validate.yaml" \
    "$CONFIG_TARGET/pipelines/sub-validate.yaml"
cp "$REPO_ROOT/demo/pipelines/hitl-dialogue.yaml" \
    "$CONFIG_TARGET/pipelines/hitl-dialogue.yaml"
cp "$REPO_ROOT/demo/pipelines/review-gate.yaml" \
    "$CONFIG_TARGET/pipelines/review-gate.yaml"
cp "$REPO_ROOT/demo/pipelines/decision-form.yaml" \
    "$CONFIG_TARGET/pipelines/decision-form.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-dialogue.yaml" \
    "$CONFIG_TARGET/pipelines/agent-dialogue.yaml"
cp "$REPO_ROOT/demo/pipelines/inline-prompt-agent.yaml" \
    "$CONFIG_TARGET/pipelines/inline-prompt-agent.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-streaming.yaml" \
    "$CONFIG_TARGET/pipelines/agent-streaming.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-credentials.yaml" \
    "$CONFIG_TARGET/pipelines/agent-credentials.yaml"
cp "$REPO_ROOT/demo/pipelines/terminal-context.yaml" \
    "$CONFIG_TARGET/pipelines/terminal-context.yaml"
cp "$REPO_ROOT/demo/pipelines/when-skip.yaml" \
    "$CONFIG_TARGET/pipelines/when-skip.yaml"
cp "$REPO_ROOT/demo/pipelines/when-skip-config.yaml" \
    "$CONFIG_TARGET/pipelines/when-skip-config.yaml"
cp "$REPO_ROOT/demo/pipelines/when-skip-config.config.json" \
    "$CONFIG_TARGET/pipelines/when-skip-config.config.json"
cp "$REPO_ROOT/demo/pipelines/bounded-retry.yaml" \
    "$CONFIG_TARGET/pipelines/bounded-retry.yaml"
cp "$REPO_ROOT/demo/pipelines/conditional-edge.yaml" \
    "$CONFIG_TARGET/pipelines/conditional-edge.yaml"
cp "$REPO_ROOT/demo/pipelines/continue-failed-run.yaml" \
    "$CONFIG_TARGET/pipelines/continue-failed-run.yaml"
cp "$REPO_ROOT/demo/pipelines/failing-script-fix.yaml" \
    "$CONFIG_TARGET/pipelines/failing-script-fix.yaml"
cp "$REPO_ROOT/demo/pipelines/enter-existing-work.yaml" \
    "$CONFIG_TARGET/pipelines/enter-existing-work.yaml"
cp "$REPO_ROOT/demo/pipelines/fan-out-item-runs.yaml" \
    "$CONFIG_TARGET/pipelines/fan-out-item-runs.yaml"
cp "$REPO_ROOT/demo/pipelines/fanout-merge.yaml" \
    "$CONFIG_TARGET/pipelines/fanout-merge.yaml"
cp "$REPO_ROOT/demo/pipelines/flat-orchestration.yaml" \
    "$CONFIG_TARGET/pipelines/flat-orchestration.yaml"
cp "$REPO_ROOT/demo/pipelines/incident-store.yaml" \
    "$CONFIG_TARGET/pipelines/incident-store.yaml"
cp "$REPO_ROOT/demo/pipelines/incident-escalation.yaml" \
    "$CONFIG_TARGET/pipelines/incident-escalation.yaml"
cp "$REPO_ROOT/demo/pipelines/failure-reasons.yaml" \
    "$CONFIG_TARGET/pipelines/failure-reasons.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-watchdog.yaml" \
    "$CONFIG_TARGET/pipelines/agent-watchdog.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-watchdog-unrecoverable.yaml" \
    "$CONFIG_TARGET/pipelines/agent-watchdog-unrecoverable.yaml"
cp "$REPO_ROOT/demo/pipelines/agent-watchdog-environmental.yaml" \
    "$CONFIG_TARGET/pipelines/agent-watchdog-environmental.yaml"
# REQ-PIPELINE-123: a proven repair starts its patch integration -- see doc/demo.md and
# demo/scripts/watchdog_integration_demo.py.
cp "$REPO_ROOT/demo/pipelines/agent-watchdog-integration.yaml" \
    "$CONFIG_TARGET/pipelines/agent-watchdog-integration.yaml"
# REQ-PIPELINE-125: the script-reference scenario's `reference:` document is a
# workspace-relative file under .artalized/references/.
cp "$REPO_ROOT/demo/pipelines/script-reference.yaml" \
    "$CONFIG_TARGET/pipelines/script-reference.yaml"
mkdir -p "$CONFIG_TARGET/references"
cp -r "$REPO_ROOT/demo/references/." "$CONFIG_TARGET/references/"
cp "$REPO_ROOT/demo/pipelines/monitor-target-example.yaml" \
    "$CONFIG_TARGET/pipelines/monitor-target-example.yaml"
# REQ-PIPELINE-108: node replay's side_effects gate -- see doc/demo.md and
# demo/scripts/replay_demo.py.
cp "$REPO_ROOT/demo/pipelines/replay-target.yaml" \
    "$CONFIG_TARGET/pipelines/replay-target.yaml"
# REQ-PLATFORM-052: pipeline improver demo target -- see doc/demo.md and
# demo/scripts/pipeline_improver_demo.py.
cp "$REPO_ROOT/demo/pipelines/improver-target-example.yaml" \
    "$CONFIG_TARGET/pipelines/improver-target-example.yaml"
cp "$REPO_ROOT/demo/pipelines/improver-target-example.exercises.json" \
    "$CONFIG_TARGET/pipelines/improver-target-example.exercises.json"
# REQ-PLATFORM-053: skill-to-pipeline demo wrapper. Its skill and exercises file are
# staged by demo/scripts/skill_to_pipeline_demo.py -- see doc/demo.md.
cp "$REPO_ROOT/demo/pipelines/skill-to-pipeline-example.yaml" \
    "$CONFIG_TARGET/pipelines/skill-to-pipeline-example.yaml"
# REQ-UI-104: Editor Fix Helper targets. Each is deliberately broken (schema
# error, unknown-node reference) so the server could never register it; they are
# copied only, and demo/register.sh names none of them. See doc/demo.md
# (Editor fix helper) and demo/scripts/editor_fix_helper_demo.py.
cp "$REPO_ROOT/demo/pipelines/fix-helper-schema-example.yaml" \
    "$CONFIG_TARGET/pipelines/fix-helper-schema-example.yaml"
cp "$REPO_ROOT/demo/pipelines/fix-helper-edge-example.yaml" \
    "$CONFIG_TARGET/pipelines/fix-helper-edge-example.yaml"
cp "$REPO_ROOT/demo/pipelines/fix-helper-nonclearing-example.yaml" \
    "$CONFIG_TARGET/pipelines/fix-helper-nonclearing-example.yaml"
cp "$REPO_ROOT/demo/pipelines/shared-context-base.yaml" \
    "$CONFIG_TARGET/pipelines/shared-context-base.yaml"
# REQ-PIPELINE-083: fan-out reviewers forking one prepared session, in an
# isolated agent environment -- see doc/demo.md.
cp "$REPO_ROOT/demo/pipelines/forked-review.yaml" \
    "$CONFIG_TARGET/pipelines/forked-review.yaml"
# REQ-PIPELINE-076: per-node token usage / cost / served-model observability.
cp "$REPO_ROOT/demo/pipelines/node-usage.yaml" \
    "$CONFIG_TARGET/pipelines/node-usage.yaml"
# REQ-PIPELINE-082: output-schema retry -- summarise's schema-invalid first
# attempt and its corrective retry both append their own node_run_usage
# ledger row, so the run monitor shows an "x2" invocation badge and a
# per-attempt breakdown. See doc/demo.md.
cp "$REPO_ROOT/demo/pipelines/output-schema-retry.yaml" \
    "$CONFIG_TARGET/pipelines/output-schema-retry.yaml"
# REQ-PIPELINE-079: handed-down-session is the end-to-end cross-boundary
# base-session scenario; its callee is a subpipeline-only config, and a
# second dedicated callee backs the reference pack's own
# example-pipeline-base-session (a `pipeline:` node reference only resolves
# against this workspace-level pipelines/ directory, never a sibling pack's
# own pipelines/, so both callees live here -- see each pipeline's header).
cp "$REPO_ROOT/demo/pipelines/handed-down-session.yaml" \
    "$CONFIG_TARGET/pipelines/handed-down-session.yaml"
cp "$REPO_ROOT/demo/pipelines/handed-down-session-callee.yaml" \
    "$CONFIG_TARGET/pipelines/handed-down-session-callee.yaml"
cp "$REPO_ROOT/demo/pipelines/example-pipeline-base-session-callee.yaml" \
    "$CONFIG_TARGET/pipelines/example-pipeline-base-session-callee.yaml"
# REQ-PIPELINE-062: scoped-review is a subpipeline-only config invoked by the
# scoped-review-fanout scenario's interior `pipeline` node -- register both.
cp "$REPO_ROOT/demo/pipelines/scoped-review.yaml" \
    "$CONFIG_TARGET/pipelines/scoped-review.yaml"
cp "$REPO_ROOT/demo/pipelines/scoped-review-fanout.yaml" \
    "$CONFIG_TARGET/pipelines/scoped-review-fanout.yaml"
# REQ-PIPELINE-152: the deep-audit-target scenario -- the pipeline a deep audit is
# planned for; its nested sub-run is sub-validate, copied above. See doc/demo.md.
cp "$REPO_ROOT/demo/pipelines/deep-audit-target.yaml" \
    "$CONFIG_TARGET/pipelines/deep-audit-target.yaml"
# REQ-PIPELINE-109: the audit-patch-target scenario -- its findings become one proven and one
# unproven patch. Its script and brief are copied with the demo node bundles below. See doc/demo.md.
cp "$REPO_ROOT/demo/pipelines/audit-patch-target.yaml" \
    "$CONFIG_TARGET/pipelines/audit-patch-target.yaml"
cp "$REPO_ROOT/demo/pipelines/development/tests/happy_path.yaml" \
    "$CONFIG_TARGET/pipelines/development/tests/happy_path.yaml"
cp "$REPO_ROOT/demo/pipelines/development/tests/review_reject.yaml" \
    "$CONFIG_TARGET/pipelines/development/tests/review_reject.yaml"
cp "$REPO_ROOT/demo/pipelines/development/tests/validation_fail.yaml" \
    "$CONFIG_TARGET/pipelines/development/tests/validation_fail.yaml"
# Reference pack pipelines (example-conditional-watchdog, example-fan-out-*)
# resolve from the platform pack source — no install and no manual copy needed.

echo "Copying demo mock-workflows..."
mkdir -p "$CONFIG_TARGET/mock-workflows"
cp -p "$REPO_ROOT/demo/mock-workflows/"*.yaml "$CONFIG_TARGET/mock-workflows/"

echo "Copying demo bindings..."
mkdir -p "$CONFIG_TARGET/bindings"
cp -p "$REPO_ROOT/demo/bindings/"*.yaml "$CONFIG_TARGET/bindings/"

echo "Copying demo contracts..."
mkdir -p "$CONFIG_TARGET/contracts"
cp -p "$REPO_ROOT/demo/contracts/"*.json "$CONFIG_TARGET/contracts/"

# REQ-PIPELINE-076: empty stub node bundles for node-usage's default (real
# ai_tool) binding -- see demo/bindings/node-usage.default.binding.yaml for
# why this pipeline, uniquely among demo pipelines, needs its bare node
# references to actually resolve.
# REQ-PIPELINE-109: audit-patch-total and audit-patch-summary hold the script and the brief
# audit-patch-target names by file.
echo "Copying demo node bundles..."
mkdir -p "$CONFIG_TARGET/nodes"
cp -r "$REPO_ROOT/demo/nodes/." "$CONFIG_TARGET/nodes/"

# REQ-PIPELINE-120: a project overlay of agent-context fields on a pack
# pipeline. The overlay is project state: the engine reads it from the
# project's overlays directory at load time and install/deploy/prune never
# write to it. The `reference-tools` MCP server it names must be configured in
# the workspace, so a stand-in definition is written when none exists.
echo "Writing the demo project overlay for example-project-overlay..."
mkdir -p "$CONFIG_TARGET/overlays/reference"
cp "$REPO_ROOT/demo/fixtures/overlays/reference/example-project-overlay.yaml" \
    "$CONFIG_TARGET/overlays/reference/example-project-overlay.yaml"
if [[ ! -f "$DEMO_DIR/.mcp.json" ]]; then
    cp "$REPO_ROOT/demo/fixtures/mcp.json" "$DEMO_DIR/.mcp.json"
fi

# REQ-PLATFORM-077: the reference pack declares a generator (packs/reference/manifest.json), and
# the demo workspace declared `reference` above, so its `reference-generated` pack is built from
# the generator's declared inputs: one input file, one runtime script and one workspace setting.
# The platform reads those paths relative to the workspace, so they sit in the workspace's own
# .artalized/ -- which an external config root deliberately leaves out of the workspace. Under
# that opt-in the seed is skipped and `reference-generated` reports its generation reason in the
# Packs screen, while every other pack is unaffected. See doc/demo.md ("Generated packs
# (reference generator)") and demo/scripts/generated_pack_demo.py.
if [[ -z "$CONFIG_ROOT" ]]; then
    echo "Seeding the reference generator's inputs..."
    GENERATOR_FIXTURES="$REPO_ROOT/packs/reference/generator/fixtures"
    GENERATOR_INPUTS="$DEMO_DIR/.artalized/reference-generator"
    mkdir -p "$GENERATOR_INPUTS/runtime"
    cp "$GENERATOR_FIXTURES/input.json" "$GENERATOR_INPUTS/input.json"
    cp "$GENERATOR_FIXTURES/greet.sh" "$GENERATOR_INPUTS/runtime/greet.sh"
    python3 "$REPO_ROOT/demo/scripts/seed_generator_setting.py" \
        "$DEMO_DIR/.artalized/reference/config.json" reference_generator.greeting "hello from the demo"
else
    echo "External config root: skipping the reference generator's in-workspace inputs."
fi

# REQ-PIPELINE-150: the present half of example-optional-instruction-files' two
# optional entries. The other entry is deliberately left absent.
echo "Writing the demo optional instruction file..."
mkdir -p "$DEMO_DIR/docs/optional-context"
cp "$REPO_ROOT/demo/fixtures/optional-context/project-notes.md" \
    "$DEMO_DIR/docs/optional-context/project-notes.md"

# REQ-PIPELINE-153: the second repository the reference pack's example-repositories pipeline is granted,
# declared once in the configuration root, and a workspace file linked into it. The link is ignored
# below, so the sandbox history never records the external target.
echo "Seeding the companion repository and its declaration..."
if [[ ! -d "$COMPANION_DIR/.git" ]]; then
    mkdir -p "$COMPANION_DIR"
    git -C "$COMPANION_DIR" init -q -b main
    printf '# Planning notes\n\nSeeded by demo/setup.sh; appended to by example-repositories.\n' \
        > "$COMPANION_DIR/planning-notes.md"
    git -C "$COMPANION_DIR" add planning-notes.md
    git -C "$COMPANION_DIR" -c user.name=artalized-demo -c user.email=demo@example.invalid \
        commit -q -m "Seed planning notes"
fi
mkdir -p "$DEMO_DIR/docs/linked-context"
ln -sfn "$COMPANION_DIR/planning-notes.md" "$DEMO_DIR/docs/linked-context/planning-notes.md"
mkdir -p "$CONFIG_TARGET"
python3 - "$CONFIG_TARGET/repositories.json" "reference-companion" "$COMPANION_DIR" <<'PYEOF'
import json
import sys

target, name, path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(target, "w", encoding="utf-8") as handle:
    json.dump({"repositories": [{"name": name, "path": path}]}, handle, indent=2)
    handle.write("\n")
PYEOF

echo "Copying demo scripts..."
mkdir -p "$DEMO_DIR/demo/scripts"
cp -p "$REPO_ROOT/demo/scripts/"*.py "$DEMO_DIR/demo/scripts/"

echo "Copying demo artalized config..."
# REQ-UI-026: ships a working models map so the workflow node model dropdown is
# populated on a fresh checkout without requiring a project-level config.
cp "$REPO_ROOT/demo/config.json" "$CONFIG_TARGET/config.json"

# REQ-CLI-021: mirror dev.json into the demo workspace itself so CLI commands
# run from inside it (the documented "Triggering pipelines from the CLI"
# walkthrough) discover the server with no manual config step. The demo
# workspace is seeded below with its own nested .git (for the git-ops
# pipelines), which is a git-workspace boundary in its own right, so the CLI's
# workspace-bounded discovery walk (deliberately bounded to avoid leaking an
# unrelated ancestor's dev.json — see cli/artalized_cli/dev_server_discovery.py)
# can never reach ${REPO_ROOT}/.artalized/dev.json from there. Placing a copy
# directly in the demo workspace's own .artalized/ satisfies the walk without
# widening its bound. This copy is gitignored below along with the rest of
# .artalized/, so it never enters the seeded sandbox history.
if [[ -z "$CONFIG_ROOT" ]]; then
    echo "Copying dev.json for CLI server-endpoint discovery..."
    cp "$DEV_JSON" "$CONFIG_TARGET/dev.json"
else
    # An external root leaves the workspace with no .artalized/ at all, and a dev.json
    # placed there would recreate it. The CLI then finds the server through
    # ARTALIZED_SERVER_URL or the registered-service record instead.
    echo "External config root: skipping the in-workspace dev.json copy."
fi

# The demo workspace doubles as a sandbox git repo the git-ops rebase /
# optimize pipelines operate on. Seed it with realistic, sub-optimal
# history so optimize can run end-to-end: feature/payments is several messy
# commits ahead of develop (the runnable source -> target combo). Keep the
# framework/demo scaffolding out of the seeded branches so the sandbox history
# stays focused on the optimizable source files.
echo "Seeding sandbox git history (feature/payments -> develop)..."
cat > "$DEMO_DIR/.gitignore" <<'GITIGNORE'
.artalized/
.mcp.json
demo/
state.db*
docs/linked-context/
GITIGNORE
python3 "$REPO_ROOT/demo/scripts/seed_git_sandbox.py" "$DEMO_DIR"

echo ""
echo "Demo workspace ready at $DEMO_DIR"
if [[ -n "$CONFIG_ROOT" ]]; then
    echo "Configuration written to external config root $CONFIG_TARGET"
fi
echo ""
echo "Next steps:"
echo "  1. Start the server:   VS Code task 'Artalized: Start Server'"
echo "  2. Start the client:   its repository's VS Code task 'Artalized: Run client (Linux)'"
echo "  3. Log in and add the project:"
echo "       Name:   Artalized Demo"
echo "       Path:   $DEMO_DIR"
echo "  4. Register the pipeline:"
echo "       Run: ./demo/register.sh"
echo ""
echo "Read about every demo pipeline (purpose, topology, per-node behaviour):"
echo "       doc/demo.md"

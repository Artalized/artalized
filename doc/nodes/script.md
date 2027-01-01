# `script` node

## Purpose

A `script` node runs a deterministic shell command or script file — no LLM is invoked. To send a
file's contents to an LLM as prompt text instead, use an [`agent`](agent.md) node with
`prompt_file:`.

## Properties

`script` nodes use the general `PipelineNode` fields (`pipeline/artalized_pipeline/models.py`);
validated by `engine.py::_parse_node` and `_validate_node_type_fields`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `script` | One of `script`/`command` required | string | — | An inline shell command or a path/pack-address resolved relative to the workspace root; declaring neither `script` nor `command` is rejected at startup (`'script' node requires 'script' or 'command' field`) | both paths |
| `command` | One of `script`/`command` required | string | — | Names a command directly instead of an inline body or a script-file address (REQ-EXTENSION-027 AC-003); mutually exclusive with `script` — declaring both is rejected at startup (`'script' node must declare exactly one of 'script' or 'command', not both`), declaring neither is rejected with the message under `script` | both paths |
| `interpreter` | No | `platform` | none — the script file runs through its shebang | `platform` is the only accepted value. `script` nodes with a script file only: refused at startup on any other node type, on any other value, on a `command:` node and on an inline `script:` body — see [Interpreter contract](#interpreter-contract) | both paths |
| `interactive` | No | boolean | `false` | Only valid on `script` and `agent` nodes — enables the dialog-channel human-in-the-loop protocol; must be a boolean | both paths |
| `additional_context` | No | string | — | Delivered to the script subprocess via the `$ARTALIZED_ADDITIONAL_CONTEXT` environment variable; absent when unset, leaving a plain script's execution byte-for-byte unchanged | both paths |
| `outputs` | No | map | none — a script node has no implicit `output` channel (REQ-PIPELINE-034 AC-010) | A **routing block** (`mode`/`map`/`default`/`expression`), a **typed output schema** (`{key: {type, ...}}`), or both in one node (REQ-PIPELINE-126): a top-level `mode:` key marks the routing block and every other key beside it is a typed entry the same node returns, so a script routes on its exit code and hands its consumers typed values without stdout parsing. In a typed schema a key whose value is the literal string `stdout` (`outputs.<name>: "stdout"`) is a required `string` output taken from the last non-empty stdout line; it cannot be combined with `mode: stdout` routing in the same block | both paths |
| `produces` | No | map | `in_band: true`, no out-of-band paths | Declares in-band/out-of-band output shape for a downstream [`review`](review.md) node | both paths |
| `capabilities` | No | map | none declared (deny-by-default) | `network` (bool), `credentials` (list of names), `executables` (list of names) — see [Capabilities](#capabilities) below; the full block is declarable on `script` only, `credentials` and `repositories` alone on [`agent`](agent.md#credentials), and every other node type rejects it at startup | both paths |
| `invoke` | No | map with `args` | none — no arguments are appended | `script` nodes only (refused on any other type at load time). `args` must be a non-empty list of non-empty strings; each `{name}` / `{name[*]}` placeholder must name a key of the node's own `input:` map (startup error otherwise). The rendered arguments are shell-quoted and appended after the script or command | both paths |
| `side_effects` | No | `none` \| `workspace` \| `external` | `external` (a missing value resolves to it) | Must be one of the three values; any other value is refused at startup. Selects the environment a replay of this node's recorded execution runs in — see Gotchas | both paths |
| `reference` | No | string | none | `script` nodes only (refused on any other type at load time). A pack address (`<pack>:<relative/path>.md`) or a workspace-relative path to a Markdown file, with no absolute path and no `..` segment; a value that is empty, not `.md`, or resolves to no file is refused at startup naming the node (REQ-PIPELINE-125). The file is read only when the node fails under a bound Agent Watchdog — see [Reference document](#reference-document) | both paths |

`script` nodes are not LLM-invoking, so `context:` (session mode) and `model:` have no effect on
them — those fields only govern [`agent`](agent.md) and
[`agent_router`](agent_router.md) nodes. They are not all treated alike, though:
`context: fork`, `cache_ttl` and `tools` are refused on a `script` node at load time, and
`interactive` accepts only `script` and `agent`; `context: fresh`/`shared` and `model` are
accepted (a declared `model` is still checked against `llm_model_mapping.json`) and then ignored.
`interpolate_inputs` and `retry_budget` are refused on every type but `agent`.

Every property in the table is read from the node after any `prefab:` merge, and nothing on the
`script` path reads a bundle's `node.yaml` for execution fields (the `contract:` + binding
startup check covers only `agent`), so each row is honored on both
resolution paths; see [the convention](README.md#resolution-path-convention).

### Interpreter contract

**Default.** A `script:` file runs through `/bin/sh -c`, so its shebang decides the interpreter,
and a `#!/usr/bin/env python3` shebang resolves `python3` on the `PATH` the node receives: the
sandbox's own `PATH` (`/usr/local/bin`, `/usr/bin` and the node's granted `capabilities.executables`)
when the sandbox is enforced, the engine's `PATH` when it is disabled. On an installed platform
that interpreter is usually the system Python, which cannot import `artalized_pipeline`.

**`interpreter: platform`.** The script file runs under the interpreter that runs the engine
(`sys.executable` of the `artalized-engine` process), whatever its shebang names, and can import
what that interpreter has installed. Under the sandbox that interpreter and its virtualenv are
made readable, including a uv tool install. A missing interpreter or package root fails the node
with a message naming it. `invoke.args` are appended as for any script file.

```yaml
report:
  type: script
  script: reference:scripts/example_platform_interpreter.py
  interpreter: platform
```

**Environment.** A script node does not inherit the engine's environment. Under the enforced
sandbox it gets a synthesized `PATH`, `HOME`, `TMPDIR` and `LANG`; with the sandbox disabled it
gets the engine's `PATH`, `LANG`, `LC_*`, `TERM`, `TZ`, `USER`, `LOGNAME`, `SHELL`, `TMPDIR`,
`GIT_AUTHOR_*`, `GIT_COMMITTER_*`, `GIT_CONFIG_*` and `GIT_TERMINAL_PROMPT`. In both, the engine
adds its own channel variables (`ARTALIZED_INPUT_*`, `ARTALIZED_OUTPUT_FILE`,
`ARTALIZED_WORKSPACE_ROOT`, `ARTALIZED_CONFIG_ROOT`, `ARTALIZED_RUN_ID`, `ARTALIZED_NODE_ID`,
`ARTALIZED_RETRY_BUDGET_RUN_ID`,
`ARTALIZED_PACK_ROOT` for a pack script, and the context, headline and dialog variables where they
apply), the node's declared `capabilities.credentials` and the git settings of its grants. No
other variable is forwarded: a pack variable such as `ARTALIZED_IMPROVER_SCRIPTS` set on the
server never reaches the script. A pack script locates its sibling files through its own pack
address (`$ARTALIZED_PACK_ROOT`) or its own path (`__file__`). A Python script may also import
pack-local sibling modules (for example after appending `<pack>/projection/scripts` to `sys.path`); the
Agent Watchdog's repair treats those imported modules, transitively and bounded to the pack root, as the
node's helper files, and a patched re-run runs the script from its pack-relative location in a shadow pack
tree so those imports resolve there (see [repair-finding.md](../repair-finding.md)).

**State kept across attempts.** A script that keeps its own record of a `retry:` loop keys it on
`ARTALIZED_RETRY_BUDGET_RUN_ID`, not on `ARTALIZED_RUN_ID`. It names the run whose retry budget this
run spends: the run itself, except in a continuation (`runs continue`) of a `failed` or `cancelled`
run, which has a run id of its own but goes on from the attempt count its source run reached and so
names the run the chain began with. A continuation of an `incomplete` run starts its budget over and
names itself.

**Startup check.** Pipeline startup reads every `script:` file that is Python (a Python shebang or
a `.py` extension). When it imports an `artalized_*` module (imports of this file only; a module
sitting beside the script is the script's own) and the node does not declare
`interpreter: platform`, the engine tries the import with the script's interpreter, once per
interpreter, module and set of granted executables. The attempt runs behind the node's own boundary
(confined when the sandbox is enforced, with the `capabilities.executables` the run would grant the
node, including a generated pack's granted executables, and the tool folders the owner approved for
the project), so the interpreter is the one the node's
`PATH` finds. A node whose pack lacks a grant for its declared executables is not probed; it fails
at dispatch naming the grant. If the import fails, the pipeline and any pipeline invoking it are refused before a run
starts:

```text
node '<id>': script '<script>' imports '<module>', which its interpreter '<interpreter>' cannot import; declare 'interpreter: platform' on the node to run it under the platform's interpreter
```

A `.py` file without a Python shebang runs under `/bin/sh` and is refused the same way. A script
that imports nothing of the platform is not probed. The pipeline-level `state_probe:` script has no
`interpreter` field and is not checked.

### Multi-output channel routing (`outputs:` with `mode:`)

See [doc/design.md § Multi-output channels](../design.md#multi-output-channels-req-pipeline-020)
for the full grammar. Summary:

| `mode` | Pattern grammar | Matching rule |
| --- | --- | --- |
| `return_code` | Integer literal, or reserved `success` / `failure` | Integer literal wins first; else `success` matches exit 0, `failure` matches non-zero |
| `stdout` | Regex / substring | First map entry whose pattern matches captured stdout wins; `success`/`failure` are forbidden here |
| `output_file` | Integer literal | Requires `expression:` (JSONPath) selecting an integer from the script's output file; `expression:` is rejected under any other mode |

`default` names a fallback channel fired when no `map` entry matches; without one, an unmatched
result is a runtime `NodeExecutionError`.

#### Routing and typed outputs on one node (REQ-PIPELINE-126)

Typed entries may sit beside the routing block on a `script` node. The node's routed channel is
selected by the exit signal as before, and the typed values it returns are validated against the
declared types and stored as `${nodes.<id>.<key>}`, readable by any downstream node. A consumer
is activated by the routing channel it references, so a consumer that names only typed keys of a
routing node is refused at startup (it would never run). `mode: stdout` routing cannot be
combined with the `outputs.<name>: "stdout"` shorthand.

```yaml
verify:
  type: script
  command: ./verify.sh
  outputs:
    mode: return_code
    map: {0: passed, 1: needs_work}
    default: needs_work
    summary: {type: string}
```

A reference pipeline isolating the shape is `packs/reference/pipelines/example-script-routing-typed.yaml`.

### Ending the run and a non-interactive outcome

`ends_run: {status, message}` ends the run when the node completes, and `non_interactive:` is the
outcome a gate (an `interactive: true` script) takes with no prompt when the run is
non-interactive; both are described in [README](README.md#properties-shared-by-every-node-type).
See [`example-ends-run`](../../packs/reference/pipelines/example-ends-run.yaml) and
[`example-non-interactive-gate`](../../packs/reference/pipelines/example-non-interactive-gate.yaml).

A routing script node can end the run on one of its own outcomes and route on the others by adding
`when:` to its `ends_run`: `when: {channel: parked}` holds when the exit signal selected the `parked`
channel, and `when: {output: merged, equals: false}` holds when the typed output `merged` recorded
`false`. When the condition holds the run ends with the declared status and message and the node does
not fail; otherwise the node routes along its edges as if no ending were declared. Startup refuses a
channel the routing block does not declare, an output the node does not declare, a value of the wrong
type, an unknown key, and a node with neither a routing block nor typed outputs. A channel the
condition reads counts as consumed, so it needs no downstream `${nodes.<id>.<channel>}` input; every
other declared channel still needs a consumer. A reference pipeline
isolating the shape is
[`example-ends-run-when`](../../packs/reference/pipelines/example-ends-run-when.yaml).

### Exit code 127: a tool the sandbox hides

When a sandboxed script node without a routing block exits with code 127, and the command that was
not found exists on the server's own `PATH`, the failure reason names the command, the folder it is
in and the `artalized project tools approve` command that gives the project's steps every folder the
tool needs. When running that command would not help, for example because the folder is refused, the
reason follows it. A command that is missing on the host too gets no such hint.

### Exit code and final verdict for a repair

When a script node's process exits non-zero and the pipeline's `watchdog:` binds a repair pipeline,
the engine hands the process exit code to the repair as the declared input `exit_code` and as the
`exit_code` key of the evidence file, so a repair never parses `failure_reason`. Every other failure
(a timeout, an agent node) passes an empty input and a `null` key.

The repair pipeline may end the node's recovery early by declaring an optional top-level output
`repair_verdict` with the value `final`: the engine then starts no further attempt and the node fails
terminally. Any other value, an empty value or an undeclared output keeps every attempt up to
`max_attempts`. See [`example-watchdog-final-verdict`](../../packs/reference/pipelines/example-watchdog-final-verdict.yaml)
and the [handbook](../pipeline-authoring.md#watchdog-repair-verdict-and-exit-code).

### Reference document

`reference:` names a Markdown file that explains the step the script runs: what it is for, what each
outcome means and when a retry is the right answer. It is explanation, not work, so it costs nothing
on a successful run: it is never an input, an environment variable or part of any prompt, and no
agent node of the pipeline receives it.

The text is instruction text like an agent's prompt (REQ-PIPELINE-143): it may carry the upstream
config-conditional regions (`<!-- if: key == "value" -->` ... `<!-- fi -->`) and `${config.<id>}` or
`${<id>}` sites of a setting the pipeline's `<stem>.config.json` declares
([syntax](agent.md#config-regions-and-substitution-sites-in-the-instruction-text)). The engine
resolves them from the run's resolved settings, by the same byte-identical procedure, when a repair
reads the file, so every consumer receives the resolved text and never a marker or an arm that does
not apply. Startup refuses a reference whose region or site names an undeclared setting, a literal
outside the setting's allowed `values`, or a malformed or unclosed region, naming the node. The
failed node run's `prompt_resolution` records the arms kept and dropped and the values substituted,
with `source: "reference"`, beside any record the node's start wrote. A reference with no markup is
handed over unchanged.

When the node fails and the pipeline's `watchdog:` binds a repair pipeline, the engine hands the
file's resolved text to the repair beside the failure diagnostic, as the `node_reference` input (cut at 8 KiB,
the whole text in the evidence file's `reference_text`); a skill-bound watchdog gets it in its
prompt under `Reference for this step`. A generator writes each script or gate unit's reference prose from its framework's
manifest to `nodes/<pipeline>/<node>/reference.md` and sets the field
([handbook](../pipeline-authoring.md#script-reference)).

```yaml
deploy:
  type: script
  script: reference:scripts/flaky-deploy.sh
  reference: reference:nodes/example-script-reference/deploy/reference.md
```

A reference pipeline isolating the field is
[`example-script-reference`](../../packs/reference/pipelines/example-script-reference.yaml).

### Opening a node's script in the client (REQ-UI-118)

The client's **Open script** button, in the pipeline editor's property panel and in the run monitor's
node detail, opens the script the node runs in a read-only viewer with syntax highlighting. The
client asks the server's public `script.read` verb, which resolves the reference with the call the
engine itself uses (`resolve_pack_address`, through `_resolve_script_command`), so the file opened is
the file the node will use. The verb serves an [`agent`](agent.md) node's `prompt_file:` the same way:

- A pack address such as `acme:scripts/acme-breakdown/collect_facts.sh` resolves
  through the pack's layers (authored, referenced checkout, fetched, personal, generated, platform),
  and a plain path resolves relative to the workspace.
- A reference with an empty, `.` or `..` segment, or a backslash, is refused. So is a file that
  resolves, symlinks followed, outside both the workspace and the layers of the pack the address
  names. A script that does not exist is reported as not found, naming the reference.
- The button appears only when `script:` is a single word that can name a file. An inline body (a
  value with spaces, a newline or shell syntax) runs as-is and has nothing to open; it stays visible
  in the Script field. A bare one-word body such as `date` still shows the button, and the viewer then
  reports not found.
- Highlighting follows the file extension: `.sh` and `.bash` as shell, `.py` as Python, anything else,
  including Markdown, as plain monospaced text.
- The viewer has no edit or save action and the server has no write verb for scripts: editing a script
  that runs in the sandbox is a separate trust question. A banner labels the script read-only and names
  its source pack when it belongs to one. The path shown is workspace-relative, or `<pack>:<path>` for a
  file outside the workspace, never a host path.
- The run monitor shows the installed script as resolved now, not the patched copy a run may have
  executed (REQ-PIPELINE-097); the editor's button stays live on a read-only first-party pipeline,
  because viewing changes nothing.

Request, reply and refusal codes are in
[server-websocket-api.md](../server-websocket-api.md#read-script-scriptread); the verb is listed in
[public-addon-api.md](../public-addon-api.md).

### Capabilities

A `script` node runs confined to its workspace by default: no network egress, no host
environment, and none of the platform's own resolved executables. `capabilities:` is how it *asks*
the platform for more. The full block is declarable on `script` nodes; an `agent` node may declare
`credentials` and `repositories` alone (see [`agent`](agent.md#credentials) and [`agent`](agent.md#repositories)), because the other nodes that invoke an AI
tool CLI already receive network plus the enumerated agent-credential injection and run no host
executables of their own, and the remaining types execute no extension code at all (`start`, `watch`,
`pipeline`, `fan-out`, `merge`). Declaring a kind a node type may not carry is rejected at pipeline
validation, before any run starts.

**A declaration is a request, never a grant.** What is actually conveyed is decided by operator
policy, resolved from environment at engine startup, and policy can only narrow — it never widens
a request the node did not make:

| Sub-field | Shape | What it asks for | Policy override |
| --- | --- | --- | --- |
| `network: true` | boolean | Join the host network namespace (also exposes `/etc/resolv.conf` and other host-network config) | `ARTALIZED_NODE_CAPABILITY_NETWORK=deny` withholds it regardless of the declaration |
| `credentials: [NAME, ...]` | list of names, each drawn from a platform allowlist (`GH_TOKEN`, `GITHUB_TOKEN`, `GIT_ASKPASS`, `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`, `SSH_AUTH_SOCK`, `ARTALIZED_SANDBOX`, `ARTALIZED_SANDBOX_OAUTH_SESSION`, `CLAUDE_CONFIG_DIR`, `ARTALIZED_SERVER_URL`) | Injection of that host environment variable's value into the script's process | `ARTALIZED_NODE_CAPABILITY_CREDENTIALS=<comma-list>` narrows the set actually injected; a name outside the platform allowlist is rejected at validation time regardless of policy |
| `executables: [NAME, ...]` | list of names, each drawn from a platform allowlist (`gh`, `git`, `artalized-engine`, `artalized`) or, in a generated pack's pipeline, declared by the generating extension | Resolution and binding of that command from the engine's own `PATH` | `ARTALIZED_NODE_CAPABILITY_EXECUTABLES=<comma-list>` narrows the set actually resolved; a name outside the platform allowlist and the generating extension's declaration is rejected at validation time regardless of policy |
| `publish_branch: {branch, force}` | mapping; `branch` is a literal branch name, a single reference such as `${nodes.<id>.<OUTPUT>}` (a list of references names alternative producers, first non-empty wins), never a `refs/` path or a wildcard; `force` is a boolean, default `false` | Publish that one branch to the workspace origin through the engine's git broker, over the operator's own SSH setup; also grants the read-only access below | `ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH=deny` withholds it; `ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE=deny` drops `force` |
| `fetch_origin: true` | boolean | Run `git ls-remote` and `git fetch` against `origin` through the same broker; every write is refused | `ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH=deny` withholds it |
| `repositories: [NAME, ...]` | list of names, each declared in the project's `repositories.json` | Read-write filesystem reach to that repository's checkout, its linked worktrees and its git directory, at their own paths; nothing else of the host | No operator override: the declaration and, for a pack's pipeline, the pack's `repositories` grant decide it (see [Repositories](#repositories)) |
| `run_exercises: true` | boolean | Have the engine, outside the sandbox, run an [exercise](../exercises.md) of one of the project's pipelines for `artalized-engine exercise run`. Only for the packs that Artalized includes | `ARTALIZED_NODE_CAPABILITY_RUN_EXERCISES=deny` withholds it |

**Per-project credentials.** A project may keep up to two optional `credentials.env` files, both read
when present:

1. The project's external configuration root, outside the workspace:
   `~/.artalized/projects/<project-config-dir>/credentials.env` (the root that holds its `config.json`,
   for example `~/.artalized/projects/my-project-e0051c8c/`).
2. The workspace: `<workspace>/.artalized/credentials.env`.

For runs in that project, their values override the server-environment value of the same name, for
`script` and `agent` nodes alike, so one server can serve projects that need different accounts (for
example a `GH_TOKEN` for another GitHub organization). On a key present in both files the workspace
file wins, as the closer to the project. A node still receives only the names it declares.

- Format: `KEY=VALUE` lines, `#` comments and blank lines.
- Only names on the platform allowlist above are honored; any other key is ignored with a warning that
  names the key, never the value.
- Each file must be mode `0600` or stricter. A group- or world-accessible file fails the node before it
  starts, with an error naming the path and the `chmod 600` fix.
- The workspace file must also be ignored by git (`git check-ignore`), so a token cannot be committed;
  otherwise the node fails before it starts. Add `.artalized/credentials.env` to `.gitignore` or
  `.git/info/exclude`. A workspace that is not a git repository needs nothing. The external file sits
  outside the repository and needs no such check.
- Values are never logged. The server reads the files on every node start; no restart is needed after
  an edit.

**Executables a generating extension declares.** A pack generated by an extension may name, in its generator declaration's `executables`, command names
beyond the allowlist, and the pipelines of that generated pack may then list them in `executables:`.
The name is checked when the pipeline loads, against the pack the pipeline belongs to: the same name in
any other pipeline is rejected as outside the allowlist. A declared name is conveyed only when the
operator grants the generated pack the `generated_executables` capability, per exact pack:
`artalized pack grant --capability generated_executables --pack <generated pack>`. The server refuses an
unqualified grant of it, and a grant to the extension, to another pack, or to a regenerated pack of another
name never carries over. Without the grant the node fails before it starts, naming the executable, the pack
and that command. The binary resolves from the host `PATH` like an allowlisted name, and an editable-install
console script fails the node with the sandbox's own message.

`artalized-engine` is grantable so a script node can itself drive a hermetic, isolated
`artalized-engine` test-run (`create-test-run` plus the internal `run --run-id` worker) or `review` subprocess against another pipeline in the same workspace — the
pipeline improver's own `validate`/`baseline`/`measure`/`apply` nodes need exactly this to measure
a target pipeline without a second host process outside the sandbox's own resolved `PATH`.

A confined step cannot start such a run itself, because the steps of that run need sandboxes and a
sandbox cannot be built inside a sandbox. With `run_exercises`, `artalized-engine exercise run`
sends its request to the engine over a socket. The engine accepts only paths inside the
project, builds the command itself, and refuses `--prepare`, content that a link takes from outside
the project, and a starting repository outside it. The checks of the exercise are shell commands, so
the engine does not run them; the step does, inside its own sandbox. The steps of the exercised
pipeline are confined as in any run. Cancelling the step stops the run.

`publish_branch` and `fetch_origin` are declarable on `script` nodes only; any other node type is refused
at validation, naming the node. The engine resolves a `branch` reference when it dispatches the node and
validates the result as one branch name (git's rules, no `refs/` prefix, no wildcard); a name that does
not resolve to one stops the node before it starts. A node that declared neither capability, or whose
declaration operator policy withheld, still runs, but its `git push`, `git fetch` and `git ls-remote`
against the origin fail with a message naming the node, the branch, the remote and the reason. The
sandbox never receives a key, an agent socket or `~/.ssh`; see
[the publish_branch and fetch_origin capabilities](../configuration.md#the-publish_branch-and-fetch_origin-capabilities)
for what the engine enforces and the consequences.

```yaml
publish:
  type: script
  script: |
    git push -u origin "$ARTALIZED_INPUT_branch"
  input:
    branch: ${nodes.provision_local.TAG}
  capabilities:
    publish_branch:
      branch: ${nodes.provision_local.TAG}
```

The node reads the branch it pushes from its own `input:`, and declares the same reference, so the engine
and the script agree on one branch.

A declaration that names anything outside its allowlist is rejected when the pipeline is
validated (`CapabilityDeclarationError`) — a pack cannot widen its own confinement by naming an
arbitrary host variable or command. A capability the node did not declare is never conveyed no
matter how permissive policy is, and a capability policy withholds is dropped no matter what the
node asked for — the two sides only ever intersect. The clearest way to see this behavior directly
is to run `packs/reference/pipelines/example-capabilities.yaml`: one node declares
`network: true` plus one credential, a sibling declares nothing, and running the pipeline with
`ARTALIZED_NODE_CAPABILITY_NETWORK=deny` makes the two nodes report identically — no YAML change
required.

### Repositories

A project works in more than one repository: a second checkout a node writes into, or an external
planning store it reads. A node reaches one only by naming it, and the sandbox otherwise sees only
the workspace. Three parts decide the grant:

1. **The declaration.** The project names each repository once, in `repositories.json` under its
   configuration root (`.artalized/` for a project whose configuration lives in its repository):

   ```json
   {"repositories": [{"name": "client-planning", "path": "~/projects/client-planning"}]}
   ```

   A path is absolute or `~`-prefixed and must be a git checkout. A repository the workspace
   contains, or lies inside, is refused.
2. **The node's request.** `capabilities: {repositories: [client-planning]}` names declared
   repositories. Startup refuses a name that is not declared, naming the node and the repository.
3. **The pack grant.** A project's own pipeline needs only the declaration. A pack's pipeline also
   needs the pack to hold the `repositories` sandbox capability:
   `artalized pack grant --capability repositories --pack <pack>`. Without it the grant is withheld
   and the run's notice says so; the node still starts.

The declaration is read once, when the run starts. A node that edits `repositories.json` cannot widen
the access of a later node of the same run.

**What is bound.** The checkout and the git directory it shares with its worktrees, both bound
strictly: a missing one fails the node rather than leaving it without the repository. Each linked
worktree outside the checkout is bound when it exists as the node starts, so a worktree a node removed
after run start is not bound. A worktree a node adds under the checkout (for example `.worktrees/`)
is reachable by every later node that holds the grant, and `git worktree add`, `commit` and
`worktree remove` work there. A declared path spelled through a symlink is also bound at that spelling.

**What is not.** A repository grant conveys filesystem reach only. It grants no credential, no network
and no executable; a push still needs its own `credentials` grant and `network`. A node without the
grant sees the repository's path as missing.

**Risk.** A read-write git directory lets the node change that repository's hooks and config, and
those run later on the host. Grant only repositories the node is trusted to change. A credential stored
in a repository's remote URL or config is visible to any node granted that repository.

A symbolic link the owner made into the workspace is reached under separate rules; see [Owner links](../configuration.md#owner-links).

## Lifecycle

1. The engine resolves the node's `input:` map and passes resolved values to the script process
   (as environment variables / stdin, depending on the invocation shape). Each input gets an
   `ARTALIZED_INPUT_<name>` variable unless its UTF-8 encoding exceeds 16,384 bytes: such an input
   gets no variable and its name is listed in the comma-separated `ARTALIZED_INPUT_OMITTED`
   variable (unset when nothing was left out). The value is never truncated and never refused: it
   reaches the script whole through `$ARTALIZED_INPUT_FILE` (the full resolved input map as JSON)
   and, where the engine writes one, the stdin JSON object. The node's stderr stream carries a
   notice naming each omitted input and its size in bytes (REQ-BUG-032, which supersedes
   REQ-PIPELINE-034 AC-007's refusal). For a `command:` node,
   the engine additionally decodes the resolved inputs into the child environment as one
   upper-cased shell variable per input key (e.g. `upstream_output` becomes `$UPSTREAM_OUTPUT`)
   before running the named command, and — when the node declares typed `outputs:` — parses the
   command's stdout as `NAME=VALUE` lines and writes them to `$ARTALIZED_OUTPUT_FILE` as the
   node's typed output (REQ-PIPELINE-034 AC-004), using the exact (lowercase) declared output key
   names. A declared key the command never emits stays absent from the output rather than
   defaulting to an empty string, so `required:` can still fail on it. A node whose only declared
   output is the `"stdout"` shorthand runs the command with its stdout untouched, since that last
   line is the declared channel. A node with no declared outputs sends the command's own stdout
   to stderr instead and fails directly on a non-zero exit, keeping the node's own stdout channel
   clean.
2. The script executes as a subprocess in the Extension Sandbox (untrusted, least-privilege —
   see [doc/design.md § Extension Sandbox](../design.md#extension-sandbox)).
3. If `interactive: true`, the script can pause the run by writing a request to
   `$ARTALIZED_DIALOG_DIR/request.json` and polling for `response.json`; the engine surfaces the
   pause as a `hitl_items` row until a human responds through the monitor.
4. On exit, the result is routed to an output channel: the channel selected by the `outputs:`
   routing block when declared, or otherwise the node's declared typed outputs — read from
   `$ARTALIZED_OUTPUT_FILE`, with each `outputs.<name>: "stdout"` key taken from the last
   non-empty stdout line. A script node has no implicit `output` channel (REQ-PIPELINE-034
   AC-010): a downstream `${nodes.<id>.output}` needs `outputs.output: "stdout"` (or a declared
   typed key) on the producer, or registration fails. A pipeline generator emits
   this declaration on every projected script node except a dynamic fan-out's raw producer.
5. If this node is a `review` node's producer, a rejection re-invokes it directly with the
   human's feedback injected via `$ARTALIZED_ADDITIONAL_CONTEXT` (see [`review`](review.md)).

## Examples

Minimal isolated example (`packs/reference/pipelines/example-script.yaml`):

```yaml
pipeline:
  id: example-script
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    run:
      type: script
      script: echo "[example-script] script node executed"
      input:
        upstream_output: "${nodes.begin.output}"
```

`command:` naming a command directly, with the engine resolving inputs into the environment and
parsing the declared `NAME=VALUE` stdout contract (`packs/reference/pipelines/example-command-node.yaml`):

```yaml
run:
  type: script
  command: echo "greeting=hello $UPSTREAM_OUTPUT"
  input:
    upstream_output: "${nodes.begin.output}"
  outputs:
    greeting:
      type: string
```

A command that prefers JSON writes one object to `$ARTALIZED_OUTPUT_FILE`, as a `script:` file
does. The engine keeps what it wrote; a printed `NAME=VALUE` line wins over the same key in the
file, and text that is not JSON fails the node.

Multi-output routing by exit code:

```yaml
validate:
  type: script
  script: demo/scripts/validate.sh
  outputs:
    mode: return_code
    map:
      success: validated
      failure: failed
    default: validation_failed
```

Interactive script — dialog-channel human-in-the-loop
(`packs/reference/pipelines/example-hitl.yaml`):

```yaml
pipeline:
  id: example-hitl
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    review:
      type: script
      interactive: true
      label: "Confirm to continue"
      script: |
        printf '{"prompt": "Confirm to continue?", "type": "choice", "choices": ["yes", "no"]}' > "$ARTALIZED_DIALOG_DIR/request.json"
        until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.1; done
        python3 -c "import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; d=json.load(open(f)); os.unlink(f); print(d['response'])"
      input:
        upstream_output: "${nodes.begin.output}"
```

A `"type": "choice"` request's `choices` reach clients as a `choice` block of the turn's
[`content_blocks`](../server-websocket-api.md#rich-prompt-content-content_blocks), so
`artalized runs status` lists them and `artalized runs answer <run-id> review --choice yes` picks
one. A script writes `content_blocks` itself only to give an option a label or to add other blocks.

**Recommended default.** A request may also carry the optional keys `recommended` (a string) and
`recommended_reason` (a string) beside `prompt`, `type` and `choices`, stating the answer the
pipeline's author would take. They reach clients as the optional `recommended` object
(`value`, `reason`) of the turn, and `artalized runs status --json` shows it on the gate:

```json
{"prompt": "Publish the draft?", "type": "choice", "choices": ["yes", "no"],
 "recommended": "no", "recommended_reason": "nothing was reviewed yet"}
```

When the turn offers a closed set (`choices`, or the option values of a `choice` content block), a
`recommended` outside it is dropped: the turn is stored with no recommendation and a warning in the
node run's log names the node, the dropped value and the offered set. The node does not fail. A
free-text turn accepts any value, and a request without the keys behaves as before. Declare one only
for a decision that is safe to take unattended (see
[the authoring handbook](../pipeline-authoring.md#recommended-default-on-a-gate)). A `review` node
carries none: it reads neither key, so an approval always goes to a person.

Typed output schema (no `mode:` key, so parsed as a schema rather than routing):

```yaml
analyse:
  type: script
  script: |
    printf '{"processed_output": "analysis complete"}' > "$ARTALIZED_OUTPUT_FILE"
  input:
    upstream_output: "${nodes.begin.output}"
  outputs:
    processed_output:
      type: string
```

A declared `type:` answers only a shape question — `type: string` accepts any string and
`type: list` accepts any list. Two optional keys narrow that, on both a script node's inline
`outputs:` and an agent contract's `output` block:

```yaml
  outputs:
    identifiers:
      type: list
      items:                  # list only: every element must satisfy this spec
        type: string
        pattern: "^\\S+$"     # string only: re.fullmatch against the value
```

`pattern` is compiled when the schema is parsed, so a malformed regex is a startup error rather
than a silently skipped runtime check. An `items` failure names the offending element's index and
value in the `output_validation_failed` envelope. An empty list always passes (presence is
`required:`'s concern), and an `items` spec may not itself declare `items` — nesting is bounded to
one level. `object` values stay unconstrained beyond the type name.

## Gotchas / common misreads

- **A large input has no `ARTALIZED_INPUT_<name>` variable.** Above 16,384 bytes the value is left
  out of the environment, so a script that reads the variable sees it unset: check
  `ARTALIZED_INPUT_OMITTED` to tell an omitted value from an empty one, and read the value from
  `$ARTALIZED_INPUT_FILE`. The engine owns `ARTALIZED_INPUT_OMITTED`, so an input literally named
  `OMITTED` never gets a variable either: it is delivered through the input file and stdin and is
  listed in `ARTALIZED_INPUT_OMITTED` like an oversize one. The `command:` form's upper-cased variables have no engine ceiling;
  only the operating system's own limit on one environment string (131,072 bytes on Linux) applies.
- **`outputs:` is two different structures depending on whether `mode:` is present.** A mapping
  with a top-level `mode:` key is parsed as the routing block (`ScriptOutputsConfig`); any other
  mapping is parsed as a typed output schema (`OutputField` per key). Mixing the two shapes in
  one block is a parse error.
- **`success` / `failure` are reserved words only under `mode: return_code`.** Using them as
  `stdout`-mode pattern keys is rejected at registration.
- **Without a `default` entry, an unmatched routing result is a runtime failure**, not a silent
  no-op — the node raises `NodeExecutionError`.
- **`interactive: true` on a `script` node uses the dialog-channel file protocol**
  (`ARTALIZED_DIALOG_DIR`), not the `human_input` MCP tool an interactive `agent` node uses — see
  [`agent`](agent.md)'s Gotchas section for the counterpart mechanism.
- **The full `capabilities:` block only parses on `script` nodes**, even though the field lives on
  the shared `PipelineNode` dataclass and technically parses regardless of `type:`. An `agent` node
  may declare `credentials` alone (`network` and `executables` are refused there); every other node
  type is caught at validation, not silently accepted or silently dropped.
- **`command:`'s input decode and output-parse casing are asymmetric.** Resolved inputs reach the
  command as upper-cased environment variables (`upstream_output` -> `$UPSTREAM_OUTPUT`), but the
  command's own `NAME=VALUE` stdout is matched against the declared `outputs:` keys verbatim,
  lowercase — a command that emits `GREETING=...` for a declared `greeting:` key produces no match
  and the key stays absent.
- **A `command:` output value carrying quotes, backslashes or newlines must be shell-quoted.**
  The engine reads each `NAME=VALUE` line with `shlex.split`, so `printf 'NAME=%s\n' "$NAME"`
  loses quotes and fails outright on an apostrophe. Print `NAME=` followed by the value through
  `shlex.quote` (the generator's own coalescing nodes use
  `command_node_shim.quoted_output_line`); a quoted value may span several lines, and the parse
  joins them back. A quote that never closes still fails the node.
- **A plain `script` node never receives an LLM-backed AI-tool session.** `additional_context:`
  is still honored — it reaches the subprocess as `$ARTALIZED_ADDITIONAL_CONTEXT` — but `context:`
  (session mode) and `model:` are silently inert here; use
  an [`agent`](agent.md) node with `prompt_file:` when the file's content itself should be
  sent to a model.
- **`reference:` is not delivered on a successful run, and a missing file stops startup.** The text
  reaches only a repair, after a failure, so a step that must *act* on its prose needs that prose in
  an agent node, not here. Because nothing reads the file on a good run, startup resolves it once and
  refuses the pipeline when it is missing (`node 'x': reference ... does not exist`) rather than
  letting a repair discover the gap. A node with no watchdog bound never reads it at all.
- **`side_effects` selects what a replay of this node may touch, and a missing value means `external`.**
  `none` replays in place. `workspace` replays in a throwaway worktree at the recorded
  execution-root commit with the recorded uncommitted diff applied. `external` never replays live:
  it uses only recorded responses or, for an agent node in a pipeline with a `mock` binding
  profile, that profile; otherwise the replay is refused. A `script` node is deterministic, so a replay runs it once per side and compares the outputs as a diff.

  ```yaml
  nodes:
    summarise:
      type: script
      side_effects: workspace   # replays in a throwaway worktree, never the live checkout
  ```

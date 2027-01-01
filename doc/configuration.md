# Project Configuration

This document covers the optional and required configuration files a project places in its
`.artalized/` directory to integrate with Artalized.

---

## Model aliases (`config.json`)

Artalized lets agent nodes declare a short alias (e.g. `haiku`, `sonnet`) instead of a
full vendor model identifier. Two files govern how aliases work at runtime:

| File | Layer | Purpose |
|------|-------|---------|
| `.artalized/config.json` | UI | Populates the model dropdown in the pipeline editor |
| `.artalized/llm_model_mapping.json` | Engine | Resolves aliases to vendor model IDs at runtime |

The engine carries platform default model ids for the three tiers, so a project that declares no
mapping file runs `haiku`, `sonnet` and `opus` nodes as they are. `llm_model_mapping.json` is an
optional override: an alias it lists replaces the platform default for that alias, an alias it adds
becomes available, and an alias it does not list keeps the platform default. The engine never
writes the file, so a project with no overrides carries no copy of the defaults.

| Tier | Platform default id |
|------|---------------------|
| `haiku` | `claude-haiku-5-5` |
| `sonnet` | `claude-sonnet-5-5` |
| `opus` | `claude-opus-5-5` |

The defaults live in one place, `DEFAULT_MODEL_IDS` in `pipeline/artalized_pipeline/model_mapping.py`.
`.artalized/config.json` stays the UI's dropdown source; keep its aliases aligned with the ones you
override.

`.artalized/config.json` itself carries more than one concern. Its `models` key above is one of
three independent top-level keys, each with its own reader:

| Key | Reader | Purpose |
|---|---|---|
| `models` | UI | Populates the model dropdown in the pipeline editor (this section) |
| `aliases` | CLI | Resolves `artalized run <name>` project aliases (a per-user layer lives in `~/.artalized/config.toml`) — see [Pipeline name resolution](#pipeline-name-resolution-configjson) below |
| `editor` | Desktop client (host-local) | Launches a selected worktree from "Open in editor" — see [Editor command](#editor-command-configjson) below |

Nothing enforces that these three sections stay disjoint, but nothing in the codebase reads a key
it does not own: each layer ignores the top-level keys the other two use.

### File formats

**`.artalized/config.json`**

```json
{
  "models": {
    "haiku":  "claude-haiku-4-5-20251001",
    "sonnet": "claude-sonnet-4-6",
    "opus":   "claude-opus-4-7"
  }
}
```

The `models` key is a flat map from alias (the key shown in the editor dropdown) to the
full vendor model identifier (the value passed to the AI CLI at execution time).

**`.artalized/llm_model_mapping.json`**

```json
{
  "haiku":  "claude-haiku-4-5-20251001",
  "sonnet": "claude-sonnet-4-6",
  "opus":   "claude-opus-4-7"
}
```

The same alias → vendor ID map, but flat (no wrapping key). The pipeline engine reads it during
pipeline registration and startup as an override layered over the platform defaults. It must be a
JSON object whose values are strings; anything else is refused naming the file.

### The `gemma` section

`.artalized/llm_model_mapping.json` accepts one optional key that is not an alias: `gemma`. It
configures the in-process `gemma` backend (see [assistant-backends.md](assistant-backends.md)).

```json
{
  "gemma": {
    "haiku":  "gemma4:e2b",
    "sonnet": "gemma4:e4b",
    "opus":   "gemma4:26b",
    "endpoint": "https://llm.example.com/v1",
    "api_key_env": "MY_GEMMA_API_KEY"
  }
}
```

- **Tier entries** (`haiku`, `sonnet`, `opus`, or any alias the flat map declares): map a logical tier
  to the Gemma model id sent in the request's `model` field. Write the id exactly as the endpoint's
  `GET /models` lists it. The platform's Claude id is never sent to a gemma endpoint.
- **`endpoint`** (optional): the OpenAI-compatible base URL for this project.
- **`api_key_env`** (optional): the name of an environment variable holding the API key. Every request
  then carries `Authorization: Bearer <value>`. The key is never read from the file and never appears
  in an error, a node failure reason or a log line. Startup is refused, naming the variable, when it
  is unset or empty. Without `api_key_env`, requests carry no `Authorization` header.

`gemma` is not a model alias: it is absent from the `available:` list of an unknown-model refusal
and is refused as a node `model:`. A `gemma` value that is not an object, or a tier entry,
`endpoint` or `api_key_env` that is not a string, is refused naming the file. A gemma-bound
pipeline with an AI-invoking node whose effective tier is missing from the section, or that declares
no tier, is refused at startup naming the node and the tier. Every node `model:` must still be a key
of the flat alias map, so a tier used under `gemma` must also exist there (haiku, sonnet and opus do
by default).

**Endpoint precedence**, resolved on every call:

1. The `ARTALIZED_GEMMA_ENDPOINT` environment variable (per-deployment override).
2. The `endpoint` key of the `gemma` section.
3. `http://127.0.0.1:11434/v1` (Ollama).

### Customizing aliases for a project

1. Create `.artalized/llm_model_mapping.json` only for the aliases that differ from the platform
   defaults, for example `{"sonnet": "claude-sonnet-4-6"}` to pin one tier to another model.
2. Add the same aliases to `.artalized/config.json` so the editor dropdown offers them.
3. Add project-specific aliases (e.g. a fine-tuned model under a project name) to both files.
4. Restart the Artalized server so the pipeline engine picks up the updated mapping.

### What happens when an alias is unknown

- **Engine**: a node whose `model:` is neither a platform default tier nor an alias in
  `llm_model_mapping.json` is refused at startup. The refusal names the node and the alias, and its
  remedy lists the tiers to use or says to add the alias to `.artalized/llm_model_mapping.json`.
  The same refusal appears on the run (`validation_errors`), in the run monitor and, for pack
  pipelines, as a readiness mark on the Packs screen.
- **UI**: The model dropdown in the agent node properties panel is disabled and shows
  "No models configured — edit `.artalized/config.json`" when `config.json` declares no models.

Pipelines that omit the `model:` field on their agent nodes are unaffected — they use
the workflow contract's built-in default model hint.

### Updating to a new Claude model release

When Anthropic releases a new model version, update `DEFAULT_MODEL_IDS` for the platform, and the
vendor ID of any alias a project overrides in its `llm_model_mapping.json` and `config.json`. The alias itself (the key) does not need to change, so
existing pipeline YAML files remain valid without any edits.

```json
// Before
"sonnet": "claude-sonnet-4-6"

// After
"sonnet": "claude-sonnet-4-7"
```


---

## Registering a project without tracking `.artalized/`

A project can be registered with `ignore_mode: local-exclude`, which keeps `.artalized/` out of
version control through the repository-local git exclude file instead of `.gitignore`. The mode is
fixed at registration and covers `.artalized/` only. See
[Add project](server-websocket-api.md#add-project) and
[doctor project-ignore-mode](doctor.md#project-ignore-mode).

---

## Registering a repository from the CLI

Two CLI paths register a git repository without the UI. Both send the public
[`add_project`](server-websocket-api.md#add-project) request with an external
[config root](#config-root-config_root) (default `~/.artalized/projects/<slug>-<hash>/`), so no
`.artalized/` directory and no git config value is created inside the repository. The server does
write the [assistant skill](#assistant-skill-artalized-skill-generate) files there, when the project
is added and again on every change to its packs or pipelines:

- `.claude/skills/artalized/SKILL.md`, always;
- `.claude/skills/artalized-supervise/SKILL.md`, while the project's catalog carries the supervision
  pipeline (removed again when it leaves);
- for a project registered `local-exclude` or `external` (the default here), an entry for each of
  those files in `.git/info/exclude`, so `git status` shows neither.

The engine reads `dependencies.json` from the config root only. A `.artalized/dependencies.json`
committed in the repository is ignored; an origin declared only there is refused as "declare no
origin", and the refusal names the repository file and the `<config root>/dependencies.json` the
entry belongs in.

**`artalized project add [<path>]`.** Registers the git toplevel of `<path>` (default: the current
directory) under the repository's basename; when that name is already taken it retries once under
the config-root id. It installs no pack. A path that is not inside a git repository is refused
before any server contact with `error[not_a_git_repository]: <path> is not inside a git repository`
and exit code 2. On success it prints the project name, workspace and config root.

```bash
artalized project add                # the repository containing the current directory
artalized project add ~/src/api      # any path inside another repository
```

**`ai <name>` in an unregistered repository.** Inside a git repository that no registered project
owns, `ai` (and `artalized run`) offers registration instead of only failing. Whether a repository
is registered is what the connected server's project list says, so the CLI asks the server first;
with no server reachable the command fails with `error[connection_failed]` and nothing is offered.

- **On a terminal**, it names the repository, the config root and the packs it would install,
  then asks `[y/N]`. Only `y` or `yes` accepts. Accepting registers the repository and then runs
  the pipeline.
- **Declining**, or answering anything else, exits non-zero with `error[no_project]` and registers
  nothing.
- **Without a terminal** (scripts, CI), `ai` never registers on its own and exits with
  `error[no_project]`. Pass `--register` (`ai --register commit`) to opt in explicitly.

The pack installed with the project is the one named by the resolved `<pack>:<pipeline>`
reference, so with the [user alias](#user-aliases-artalizedconfigtoml) `commit = "git-ops:commit"`
the first `ai commit` in a fresh repository installs `git-ops` and runs, with no separate install
step. git-ops is released from its own repository rather than bundled (REQ-PACK-024), so that
install fetches the origin the project's `<config root>/dependencies.json` declares for it; see
[released packs](installation.md#released-packs-git-ops-and-github-ops). A bare name installs
the included pack that ships it, when exactly one does (`ai review-changes`). A registration refused by the server, or a pack pipeline that
fails to install, stops the command with a non-zero exit and the cause printed.

A registered project gets a pipeline it lacks on first use in the same way: `ai <name>` registers
the repository's own `.artalized/pipelines/<name>.yaml`, and otherwise adds the included pack that
ships the name. The repository's own pipelines work this way although the project's config root lies
outside the repository; their bindings and contracts are then read from the repository's
`.artalized/bindings/` and `.artalized/contracts/` when the config root has none of that name.

A linked worktree of an already registered repository needs no registration: the CLI maps it to
the repository's project and the server verifies it (see
[Trigger pipeline](server-websocket-api.md#trigger-pipeline)).

---

## Printing a project's config root (`artalized project root`)

An add-on or tool that works on a project's files asks where its configuration lives instead of
computing a [config root](#config-root-config_root) id or looking for `.artalized/`. The command,
its output, its exit codes and its error codes are a public contract.

```bash
artalized project root                  # the repository containing the current directory
artalized project root ~/src/api        # any path inside another repository
artalized project root --json ~/src/api
```

`artalized project root [<path>]` prints the absolute config root of the project registered for the
git toplevel of `<path>` (default: the current directory) as one line, with nothing else on standard
output. The root is the external one the project was registered with, or `<workspace>/.artalized`.
Which project owns the path follows the same [discovery](#config-root-config_root) as other CLI
commands: the connected server's registrations, matched by longest path prefix. A linked worktree,
inside or outside the main checkout, resolves to its repository's root, never to the worktree's own
`.artalized/`. An in-repo `.artalized/` without a registration does not count. The command only
reads: it changes nothing in the repository, the config root or the server's registrations.

With `--json` it prints one JSON object on one line:

```json
{"config_root": "/home/me/.artalized/projects/api-1a2b3c4d", "workspace": "/home/me/src/api", "source": "registration"}
```

| Key | Value |
|---|---|
| `config_root` | Absolute path of the config root |
| `workspace` | The project's registered workspace path |
| `source` | `registration` when the registration decided the root, `walk-up` when the in-repo `.artalized/` did |

On failure nothing is printed on standard output, and standard error carries `error[<code>]: <message>`:

| Exit code | Error code | Cause |
|---|---|---|
| 0 | | Success |
| 1 | `connection_failed` | No server is reachable, or no [server endpoint](#cli-server-url) resolves |
| 2 | `not_a_git_repository` | `<path>` is not inside a git repository |
| 2 | `no_project` | No registered project contains the repository |
| 2 | `git_unavailable` | git cannot be run |
| 4 | `list_failed`, `connection_lost`, `answer_too_large`, `server_timeout` | The server refused the project list, dropped the connection, sent an answer above the size limit or did not answer |

---

## Listing a project's registrations (`artalized project pipelines`)

`artalized project pipelines [<path>]` lists the registrations of the project that contains `path`
(default: the current directory), as the server reports them. It reads the server, never the state
database, and shares the project lookup of `project root`. `status` is the state of each pipeline's
latest run; `registration` says whether it can run (`ready`, `unresolved`, `waiting_build` or
`quarantined`, with the message a trigger would be refused with).

```bash
artalized project pipelines
artalized project pipelines --json ~/src/api
```

The table has the columns `name`, `status`, `registration` and `message`. `--json` prints one array of objects
that carry only `name`, `pipeline_config`, `status` and `registration`, each with the value the server sent. A refusal exits non-zero and prints the server's error code as `error[<code>]`;
`no_project` exits 2.

---

## Listing the registered projects (`artalized project list`)

`artalized project list` prints the name, id and workspace of every project the server lists for the
caller, in the server's order; the server's own home workspace is one of them. It runs from any
directory, inside or outside a git repository, and only reads. The id is the value that `--project`
takes, for example in `artalized allowlist list --project <id>`.

```bash
artalized project list
artalized project list --json
```

Without `--json` it prints a table. The rows depend on the projects registered with your server; with
two projects it looks like this:

```text
name  id                                    workspace
----  ------------------------------------  ----------------
api   0b7c2f7e-52a4-4c1f-9d0e-6f3a1b2c4d5e  /home/me/src/api
web   9e41d3a8-7f06-4b7d-8a55-2c9b0e6f1a37  /home/me/src/web
```

With `--json` it prints one JSON array on one line, with one object per project:

```json
[{"id": "0b7c2f7e-52a4-4c1f-9d0e-6f3a1b2c4d5e", "name": "api", "workspace": "/home/me/src/api"}, {"id": "9e41d3a8-7f06-4b7d-8a55-2c9b0e6f1a37", "name": "web", "workspace": "/home/me/src/web"}]
```

| Key | Value |
|---|---|
| `id` | The project id |
| `name` | The project's registered name |
| `workspace` | The project's registered workspace path |

When there are no projects it prints `no projects registered`, or `[]` with `--json`, and exits 0.

On failure nothing is printed on standard output, and standard error carries `error[<code>]: <message>`:

| Exit code | Error code | Cause |
|---|---|---|
| 0 | | Success, also when the list is empty |
| 1 | `connection_failed` | No server is reachable, or no [server endpoint](#cli-server-url) resolves |
| 2 | The configuration's own code, for example `non_localhost_address` | The CLI configuration is invalid |
| 4 | `list_failed`, `connection_lost`, `answer_too_large`, `server_timeout` | The server refused the project list, dropped the connection, sent an answer above the size limit or did not answer |

---

## Approving a project's tool folders (`artalized project tools`)

`artalized project tools approve`, `revoke` and `list` decide which folders with tools, such as a Node
or Rust installation in your home folder, the steps of a project can use. See
[Tool folders of a project](#tool-folders-of-a-project-artalized-project-tools).

---

## Config root (`config_root`)

By default a project's configuration lives in `<workspace>/.artalized/`. A project can instead be
registered with `config_root`: an absolute path outside the repository that holds everything
`.artalized/` would. Omit it and nothing changes.

**Validation.** `config_root` must be absolute, must not be inside the workspace (the default
`<workspace>/.artalized` itself is allowed), must not be an existing file, and must not overlap
another registration's root. Each refusal is a distinct error code, see
[Add project](server-websocket-api.md#add-project).

**Pairing with `ignore_mode: external`.** An external root implies `ignore_mode: external`
(defaulted when omitted; any other mode is refused), and `external` requires an external root.
No `.artalized/` is created in the repository, so none is excluded; the assistant skill files the
server writes into the repository (`.claude/skills/artalized/SKILL.md` and, while the catalog carries
the supervision pipeline, `.claude/skills/artalized-supervise/SKILL.md`) each get an entry in
`.git/info/exclude`, see [Registering a repository from the CLI](#registering-a-repository-from-the-cli).

**What moves.** Everything under `.artalized/`: `VERSION`, `config.json`, `schemas/`,
`scripts/`, `dependencies.json`, `pipelines/`, installed and fetched packs and their indexes,
and per-run scratch such as `runs/<run_id>/confidence/` (safe to `.gitignore` in a shadow
repository). **What stays with the server:** the SQLite state database, OAuth session copies,
`dev.json` and `server.local.json`. Pack deployment still writes files such as `.claude/`
into the repository.

**Every writer follows the root.** The editor addresses a project's files as logical
`.artalized/<path>` paths (for example `.artalized/pipelines/<name>.yaml`). The server maps such an
address to `<config_root>/<path>` before it reads or writes, so an editor save, a new pipeline, the
"copy into workspace" of a pack pipeline, `pipeline.bindings.copy` (which writes the shipped
bindings to `<config_root>/bindings/`), `pipeline.read`, `pipeline.validate` and `workspace.browse`
of `.artalized/pipelines` all reach the same file, and nothing is created under
`<workspace>/.artalized/`. Every other workspace-relative address keeps the workspace containment
check, and an address that escapes the config root (`..` or a symlink) is refused with
`path_outside_workspace`. A project with the default root writes to `<workspace>/.artalized/` as
before. The server and engine locate the configuration only through `config_root()`; an automated
scan fails the build when production code builds a path from a literal `.artalized` segment that is
not on its reviewed allowlist.

**Linked worktrees.** A linked worktree is never a second place to look for a project's
configuration: `config_root()` resolves it to the root of the workspace it belongs to, whether that
root is external or the default `<workspace>/.artalized`. A run that enters a worktree mid-run (as
a planning pipeline does once it provisions `.worktrees/<TAG>-<slug>`, or any node with a
[`working_directory`](nodes/agent.md) there) therefore keeps reading the generated packs, fetched
packs, schemas and scripts it started with, and no symlink or copy under the worktree is needed.
The worktree's main checkout is read from its `.git` file without spawning git, and the worktree is
redirected only when that checkout is a workspace the process knows: one registered with the
server, or the workspace a run or engine command was started for. A worktree of any other
repository keeps `<worktree>/.artalized`, and a worktree with a root bound to it directly keeps
that binding. When a recorded generated-pack key really has no directory, the refusal names the
directory looked in and the config root it was derived from.

**Discovery.** The CLI asks the server it is connected to which project the current directory
belongs to (a linked worktree belongs to its main checkout's project), whatever state database that
server uses. A registration with an external root decides where the configuration is read from;
otherwise the CLI walks up looking for an in-repo `.artalized/` (the home directory's
`~/.artalized/` holds per-user state and never counts). `artalized run` validates the in-repo
`.artalized/config.json` before it contacts the server, so a malformed one stops the command with
`error[config_invalid_json]` even when the server's registration names another config root; fix or
delete the file the error names. With no server reachable, the commands that
talk to it report `error[connection_failed]`, never `error[no_project]`. A tool that needs the
resulting root asks [`artalized project root`](#printing-a-projects-config-root-artalized-project-root).
Only `artalized doctor`
reads registrations from the state database file, for its offline checks; it reports a
registration whose in-repo `.artalized/` also exists ([config-root](doctor.md#config-root)).

**Sandbox.** The root is not mounted into the sandbox. A pack script receives a read-only grant
for its own pack directory under the root, and nothing else; an agent node whose bundle comes from
such a pack receives the same single-directory read-only grant. The one exception is
`<config_root>/home/`, which is the extension's `HOME` (see
[Extension sandbox](#extension-sandbox)).

**Default root for CLI registrations.** `artalized project add` and the `ai` first-use flow
(see [Registering a repository from the CLI](#registering-a-repository-from-the-cli)) register the
repository with the root `~/.artalized/projects/<slug>-<hash>/`. The id is computed by the CLI
before the server assigns a project id: `<slug>` is the repository directory's basename lowercased
with every run of characters outside `a-z0-9` collapsed to `-`, and `<hash>` is the first eight hex
characters of the SHA-256 of the resolved git toplevel path. The same repository therefore always
maps to the same root, and two repositories with the same basename never share one.

**Sandbox `HOME`.** For a project with an external root, sandboxed executions run with
`HOME=<config_root>/home/`, created on first use. A tool cache such as `~/.cache/pre-commit`
therefore persists between runs under the root and is never written into the repository. A
project whose configuration lives in `<workspace>/.artalized/` gets a run-scoped
`/tmp/artalized/<run_id>/home/` instead, shared by the run's executions and removed when the run
ends; the workspace never serves as `HOME`.

**Shadow repository.** Version the configuration separately by running `git init` in the root;
no absolute path is written into the committed files.

**Relocating.** There is no move verb. Copy the root to its new location, remove the
registration, and register the project again with the new `config_root`.

---

## Pipeline name resolution (`config.json`)

`artalized run <name>` (and its `ai <name>` shorthand) resolves the typed token against the
pipelines registered for the current project workspace. Installing a pack is enough to run its
pipelines by name — no configuration step stands between the two.

### The four tiers

Resolution checks four layers, in this order:

| Order | Layer | Source | Addressed by |
|-------|-------|--------|--------------|
| 1 | Project alias | the `aliases` section of `.artalized/config.json` | the short name |
| 2 | User alias | the `[aliases]` table of `~/.artalized/config.toml` | the short name |
| 3 | User-owned pipeline | `.artalized/pipelines/<name>.yaml` | its bare name |
| 4 | Pack-supplied pipeline | a pack's authored, fetched, or platform-shipped `pipelines/<name>.yaml`, addressed as `<pack>:pipelines/<name>.yaml` | `<pack>:<name>`, or the bare name when unique |

The pack token is the pack's install name (the directory it is installed under), the same token
node references and agent bindings already use — so there is one qualification grammar across
the framework, not two.

### Qualified references

A qualified reference `<pack>:<pipeline>` always addresses exactly one pipeline, whatever else
is installed:

```bash
artalized run git-ops:commit
```

The grammar is a single colon separating two non-empty components. Anything else — an empty
pack, an empty pipeline name, or more than one colon — is rejected **before any server
contact** with an error naming the expected form:

```
error[invalid_pipeline_reference]: pipeline reference 'a:b:c' is malformed; expected '<pipeline>' or '<pack>:<pipeline>' (single colon only)
```

### Bare names, precedence and collisions

A bare name resolves implicitly when exactly one source in the workspace registers it, so
`ai commit` works as soon as the pack shipping it is installed.

Precedence is explicit and single-directional: a **user-owned** pipeline wins over any
pack-supplied pipeline of the same name. A shadowed pack pipeline stays reachable through its
qualified reference, so nothing becomes unaddressable.

Only pack-versus-pack ties are ambiguous. When two installed packs both ship `deploy.yaml`, the
bare name resolves to neither — the command fails fast, naming every contributor and the
qualified reference for each, rather than picking one by registration order:

```
error[ambiguous_pipeline_name]: pipeline 'deploy' is registered by more than one installed pack (alpha, beta); qualify the reference as one of: alpha:deploy, beta:deploy
```

### Project aliases

The `aliases` section maps an arbitrary short name onto either a bare or a qualified pipeline
reference. It is one of two alias layers (the other is the per-user layer below) — no pack
contributes short names into the project's namespace, so aliases only ever come from the project
config or the user's own config.

```json
{
  "aliases": {
    "dev":  "example-script",
    "hitl": "hitl-dialogue",
    "c":    "git-ops:commit"
  }
}
```

Aliases are project-scoped and source-controlled — they live in the committed project config,
not in per-machine runtime state, so everyone working on the project shares the same shortcuts.

An alias target is resolved **exactly once** through the bare/qualified layers and never chains
to another alias: an alias whose target happens to name a second alias does not resolve. An
alias whose target is unregistered fails with the same "pipeline not found" error as typing
that target directly; one whose target is an ambiguous bare name fails with the ambiguity error
above.

### User aliases (`~/.artalized/config.toml`)

The same short names can be declared once per user, in the `[aliases]` table of the per-user
config file, and then apply in every project:

```toml
[aliases]
commit = "git-ops:commit"
dev    = "reference:example-script"
```

- **Precedence.** A user alias sits under the project layer. When a project defines an alias of
  the same name, the project alias wins and the user alias is ignored silently: a committed
  project alias is the more specific intent, and no warning is printed.
- **Same grammar.** A target is a bare or qualified pipeline reference, resolved exactly once and
  never chained, exactly as for a project alias. The merged alias map is resolved as one layer, so
  the output line reports a user alias as `(project alias)`.
- **Reserved names.** The same built-in CLI verbs are reserved as for project aliases, now
  including `project`, so an alias can never shadow `artalized project`.
- **Fail-fast validation.** The table is validated when the CLI loads its config, before any
  server contact: a reserved name, a non-table `aliases` value, an empty or non-string target, a
  malformed reference, or a file that is not valid TOML is rejected with an
  `error[<code>]: <message>` line and a non-zero exit. A missing file, or a file without an
  `[aliases]` table, contributes no aliases. TOML itself rejects a repeated key.
- **First-use registration.** In an unregistered repository, `ai commit` with the alias above
  resolves to `git-ops:commit` and the registration it offers installs the `git-ops` pack. See
  [Registering a repository from the CLI](#registering-a-repository-from-the-cli).

### Output

The command prints the resolved reference and the layer that resolved it, before the trigger is
issued, so a shortened or shadowed resolution is visible rather than silent:

```
resolved c -> git-ops:commit (project alias)
resolved commit -> git-ops:commit (pack git-ops)
resolved development -> development (user-owned)
```

A token that resolves to nothing fails with the registered references listed:

```
error[pipeline_not_found]: pipeline 'deploi' is not registered; available pipelines: development, git-ops:commit
```

### Validation (fail-fast at startup)

Alias configuration is validated when the CLI loads the config, before any server contact, so
mistakes surface immediately rather than mid-run:

- An alias that shadows a built-in CLI verb (`allowlist`, `server`, `run`, `runs`, `project`) is rejected.
- A short name defined more than once with conflicting targets is rejected.
- A non-object `aliases` value, or an alias whose target is empty or not a string, is rejected.
- An alias whose target is not a well-formed pipeline reference is rejected.

Note that `attach` and `status` are **not** reserved: the re-attach surface is grouped under the
single `runs` verb (`artalized runs attach`, `artalized runs status`), which costs one reserved
token instead of two and leaves exactly those two short names available as aliases.

Each rejection prints a clear `error[<code>]: <message>` line and exits non-zero; the command
refuses to run until the config is corrected.

Whether a name *resolves* — and whether it is ambiguous — is decided at invocation time instead,
against the live registered pipeline list, because that list is the only place the true
installed set is known.

---

## Editor command (`config.json`)

The desktop client's "Open in editor" action launches a chosen git worktree in a local editor. Which
editor it launches is a single top-level key:

```json
{
  "editor": "code"
}
```

The client shows the command, and asks before it runs one that is not a plain program name, because
anyone who can change the project can change this file.

`editor` is a bare command string — the executable name, resolved against `PATH`, or an absolute
path. It is not an object: there is no argument array and no path-placeholder form.

### Who reads it

The `editor` key is read by the desktop client only, and only from the workspace root's
`.artalized/config.json` — the server and the CLI never read it. It sits alongside `models` and
`aliases` as a third, independent top-level key in the same file; see the consumer table in
[Model aliases](#model-aliases-configjson) above.

### How it is used

When a worktree is selected from the picker, the client spawns `editor` directly and
client-side — the server process is never involved — with the selected worktree's path appended
as the final argument:

```bash
code /home/user/repo/.worktrees/feature
```

### When the key is absent

If `.artalized/config.json` has no `editor` key, or its value is not a non-empty string, the
"Open in editor" picker shows an inline hint to set `editor` in `.artalized/config.json` instead
of attempting a launch.

### Current limitation

`editor` accepts a bare command string only today. There is no argument array and no `{path}`
template — the worktree path is always appended as the last argument, and nothing can be
inserted before or around it. Widening the shape to support either form is an open question for
a future iteration, not a behavior this version implements.

---

## Personal pack source

An operator who writes their own pipelines, such as a commit style or a PR-description generator,
keeps them once in a **personal pack source** instead of installing or copying them into every
project. The server resolves that source for every registered project, the same way it resolves
first-party packs from the platform, so a pack kept there is listed, registered and runnable in
each project with no install step.

This changes where a pipeline is *defined*, not where it *runs*: every run still executes inside
its own project's sandboxed workspace, and nothing is ever written into a project's workspace or
config root for a personal pack.

### Layout and location

```text
~/.artalized/packs/
  commit-style/
    manifest.json
    pipelines/
      commit.yaml
```

Each subdirectory is a pack, laid out exactly like any other pack. A directory whose name starts
with an underscore is authoring material, not a pack. Run its pipelines by their pack reference,
`commit-style:commit`.

The source is resolved once, when the server starts, in this order:

| Order | Source | Example |
|---|---|---|
| 1 | The `ARTALIZED_PERSONAL_PACK_SOURCE` environment variable | `export ARTALIZED_PERSONAL_PACK_SOURCE=/srv/my-packs` |
| 2 | `personal_pack_source` in `.artalized/server.json` (absolute path, or starting with `~`) | `{"personal_pack_source": "~/work/my-packs"}` |
| 3 | The default, `~/.artalized/packs/` | |

The default is derived from the home directory when the server starts, never fixed at install
time, so a server started under another `HOME` reads that home's source. The server exports the
resolved path to every engine process it spawns, so server and engine always read the same
directory. A missing or empty source is not an error: it simply holds no packs. `artalized doctor`
applies the same order.

### Precedence

A project resolves a pack name through these layers, first match wins:

1. the project's own authored pack (`.artalized/packs/<name>/`)
2. a pack the project references from a local checkout
3. a pack the project installed (`.artalized/packs-fetched/<name>/`)
4. the personal pack source
5. the platform's first-party packs

Shadowing is **whole-pack**. When a project holds a pack named like a personal pack, the project's
pack wins for that project and the personal pack of that name is hidden from it entirely: the
files of the two are never mixed. Other projects keep using the personal pack. `artalized doctor`
reports each shadowing and names both locations.

### Pick-up timing

Personal packs are registered into every project at server start and when a project is registered.
A pack added to the source, removed from it, or edited so that it ships different pipelines takes
effect on the **next server start**: a live change is not watched. Editing the files of a pipeline
that is already registered needs no restart, because the pipeline is read from the source each run.

### Startup refusals

The server refuses to start, with an error naming both sides, when:

- a personal pack has the same name as a first-party pack. A pack name has exactly one source, and
  the platform's is never silently replaced.
- the personal source lies inside a registered project's workspace, or inside the home project's
  workspace. A project's sandbox may write to its whole workspace, so the personal packs would be
  writable by that project's nodes. Registering a project whose workspace contains the source is
  refused the same way.

A personal pack with no readable `manifest.json` does not stop the server. It is skipped when
pipelines are registered, and `artalized doctor` reports it.

### Sandbox confinement

A personal pack is untrusted code, confined exactly like a third-party pack:

- **Read-only, pack-scoped.** A script node of a personal pack can read its own pack directory and
  nothing else outside the project workspace: not a sibling personal pack, not the personal source
  directory that holds them. The bind is read-only, so no node can modify or add a file in the
  personal source.
- **Deny-by-default capabilities.** The pack holds no network access, OAuth session or other
  capability grant unless it is granted explicitly, by pack name, like any other pack.
- **No home-directory project.** The personal source is deliberately not a project rooted at the
  home directory, which would give nodes read-write access to the whole home directory.

### Owner links

A folder the owner links into the project workspace with a symbolic link is usable by a step, so a
project can keep a shared folder outside the repository and still work with it. Only an owner link
counts: a symbolic link that is untracked by git, not ignored by git and that the owner made. Three kinds do not count:

- **A committed link.** A link recorded in the repository came from a commit, not from the owner's
  decision at the workspace, so it grants nothing.
- **An ignored link.** A link under a git-ignored tree, such as a virtual environment or
  `node_modules`, is made by a tool and grants nothing.
- **A node-created link.** A link a node made or redirected during a run is recorded as such and
  never counts, so a step cannot widen its own reach.

A link to the home folder, to a folder around it, to `~/.artalized` or to a store of credentials such
as `~/.ssh` is never used either. The run warns about it.

A step that names a link that does not count is refused, and the refusal names the link and its
target.

For an owner link, a step reaches:

- the link target (for a file outside any repository, that file alone, never the folder around it;
  read-only when the file is inside a tool folder approved for the project);
- the git repository around the target, with write access;
- for a target under the owner's home directory, the same location under the step's `HOME`, so a
  tool that resolves the path relative to `HOME` finds it;
- the target from every linked worktree of the project, without relinking it in each worktree.

Nothing else outside the workspace becomes reachable through the link. The step home is described under the configuration root's **Sandbox `HOME`** paragraph.

### Provenance in the API

Pack and pipeline listings in the public server API carry a `provenance` value (`authored`,
`referenced`, `fetched`, `personal` or `first_party`), so a client or add-on shows where a pipeline
comes from. The pipelines table shows a `personal` badge. See
[server-websocket-api.md](server-websocket-api.md).

---

## Adding a published pack (`artalized pack add`)

`artalized pack add <name>` looks a pack up in the [marketplace catalog](catalog.md) and pins it in
the current workspace: it writes the same origin-and-digest (or repository-and-commit) entry into
`.artalized/dependencies.json` that a hand edit would, then installs it. Run it from inside a
workspace that is registered as a project on the server; the verb is owner-only, like the other
`pack` subcommands.

```bash
artalized pack add branch-ops          # newest catalogued version supported by this platform
artalized pack add branch-ops@1.2.0    # exactly that version
```

A release that is not in a catalog is added by its declaration: the `<pack>-<version>.declaration.json`
that it publishes, by its `https://` address or the path of a copy. No catalog is asked.

```bash
artalized pack add https://github.com/Artalized/git-ops/releases/download/v0.1.0/git-ops-0.1.0.declaration.json
```

The rest of this section is about a catalog name; everything from *One writer* on holds for a
declaration too.

- **Version.** Without `@<version>` the newest cataloged version whose `supported_artalized_version`
  range includes the running platform is chosen; a newer version the platform does not support is
  skipped. With `@<version>` that exact version is pinned.
- **Name.** The name is matched exactly against a catalog `pack` entry, never as a substring.
- **One writer.** The CLI sends the server's existing install verb with the catalog entry's
  `origin` block, including a declared `publisher`/`signature` pair, so a signed pack stays signed
  in the declaration. The manifest, signature, version and capability gates apply exactly as for a
  hand-written entry, and a pack the server refuses leaves `dependencies.json` unchanged. Every
  other entry keeps its JSON value; the server re-serializes the file with two-space indentation.
- **Discovery only.** The written entry carries the origin and digest, so a later install of this
  workspace never consults the catalog.
- **Idempotent.** Running it again for a pack already pinned at the chosen version changes nothing
  and says so. A pack already declared at a different pin (another version, or a hand-written
  origin) is refused naming that declaration; upgrading or replacing a declaration is a manual edit.
- **Failures write nothing.** A name the catalog does not list, a version it does not list, a
  suspended entry, a catalog that cannot be reached and a workspace that is not registered each exit
  non-zero with an `error[<code>]` line naming the cause.

### Which catalog

`catalog.url` names the catalog to ask, resolved highest layer first:

1. `catalog.url` in the workspace's `.artalized/config.json`;
2. `url` under `[catalog]` in `~/.artalized/config.toml`;
3. the built-in default, `https://catalog.artalized.com`. That catalog is not open yet: until it is,
   declare a pack by its origin, or name a catalog of your own.

```toml
# ~/.artalized/config.toml
[catalog]
url = "https://catalog.example.com"
```

```json
{ "catalog": { "url": "https://catalog.example.com" } }
```

The URL must be HTTPS; plain HTTP is accepted only for a localhost catalog, as a local or test
catalog uses. It is not subject to the localhost allowlist that applies to the server URL, because the
catalog is a remote service rather than the local server. An invalid value fails with
`error[invalid_catalog_url]`.

## Extension sandbox

The pipeline engine runs every host-executed extension — `script` node bodies, `agent` node AI tool
CLIs, executed `agent_router` branches, and any script a workflow pack
contributes — inside a [bubblewrap](https://github.com/containers/bubblewrap) sandbox confined to
the single workspace the execution is scoped to. See
[design: extension sandbox](design.md#extension-sandbox) for the guarantees and the mechanism.

Check that the host can run it with `artalized-engine check-sandbox` (no workspace or server
needed). It prints the install command for your distribution when the sandbox is unusable, and
`--warn-only` reports that as a warning with exit code 0. It also warns when the system has no
`python3`, which the steps written in Python need.

These settings are read from the environment of the process running the engine. They apply
uniformly to every extension: no pack, first-party or otherwise, can select its own confinement.

| Variable | Default | Meaning |
|---|---|---|
| `ARTALIZED_SANDBOX` | `enforced` | `enforced` confines every extension; `disabled` runs them directly on the host |
| `ARTALIZED_SANDBOX_OAUTH_SESSION` | `granted` | `denied` withholds the host's Claude Code OAuth session from every pack. With `granted`, a pack from others still needs its own [`oauth_session` grant](#narrowing-the-grant-to-one-pack) |
| `ARTALIZED_EXERCISE_GENERATED_EXECUTABLES` | unset | `granted` lets a local exercise run the executables a generating extension declares: the scratch database gets the `generated_executables` grant for the extension and its generated pack |
| `ARTALIZED_SANDBOX_CPU_SECONDS` | unset, no limit | CPU-time limit in seconds, applied **per process** |
| `ARTALIZED_SANDBOX_MEMORY_MB` | unset, no limit | Limit in MB on the real memory of **everything one node execution starts**, together; see [memory limit](#memory-limit) for the host prerequisite and the fallback |
| `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS` | unset, no limit | Limit in seconds on the running time of the whole execution |
| `ARTALIZED_GEMMA_ENDPOINT` | unset | Base URL of the OpenAI-compatible endpoint the `gemma` backend calls; wins over the `endpoint` key of the `gemma` section in `llm_model_mapping.json`, which wins over `http://127.0.0.1:11434/v1` |
| `ARTALIZED_AGENT_STALL_GRACE_SECONDS` | `60` | Seconds an `agent` node's assistant process may stay alive after it has written its final result before the engine ends it; `0` turns the watchdog off |

**No limits by default.** A step may use all the CPU, time and memory it needs, on a workstation and
on a server alike. To limit the hardware Artalized uses as a whole, limit the container or the
systemd service it runs in. Set the three variables when you run packs of others that you do not
trust with the machine's resources. `0` means no limit, the same as leaving the variable unset. A
step that hangs then runs until you cancel the run or its
[run compute limit](#run-compute-limit-and-stalled-agent-processes) ends it. The
server reports when a step started, how long it has been running and when an agent step last wrote
output, so clients can show it.

The CPU limit is a POSIX rlimit, which the kernel counts per process: an extension that forks is
not held to it in aggregate. The memory limit and the wall clock cover the whole process tree of the
execution. See [design: resource limits](design.md#resource-limits) for the mechanism.

Time an execution spends parked on a human-in-the-loop response does **not** count against the
wall-clock limit. The limit bounds how long an extension may run, never how long a person may
take to answer it.

All three limits apply in both modes, including `disabled` — they need no namespace support.

Work that is not a step keeps a time limit of its own whatever these variables say: the state probe,
pack generators, configuration-source commands, capability script handlers and pack fetches.

A process a node starts ends with that node, in both modes. In the sandbox the pid namespace takes it
down. With `disabled` the engine marks the execution's environment (`ARTALIZED_EXTENSION_TOKEN`) and,
when the execution finishes, times out or is ended as stalled, ends every process that carries the
mark and their descendants, including a background command in a session of its own. A process that
cleared its environment and outlived its parent is not found; only the sandbox guarantees that case.

### Memory limit

Without `ARTALIZED_SANDBOX_MEMORY_MB` a node execution has no memory limit on any host. When the
machine runs out of memory, the kernel ends processes of a step before the server: a step gets a
higher `oom_score_adj` than the server, and everything it starts inherits it. The server and other
runs continue. When the step has a control group of its own (see the host prerequisite below), all
its processes end and the node fails with a reason that says memory ran out on the host. Without
one, the kernel may end only a part of the step, and the failure shows the exit code and no cause.
`systemd-oomd`, where it is active, makes its own choice and does not look at this score.

The variable limits the memory a node execution really uses, not the address space
it reserves. All its processes count together, and so do the files it writes to the sandbox's
private `/tmp`, which is held in memory. Swap cannot be used beyond the limit. When the execution
exceeds it, all its processes are ended and the node fails with the reason `memory` and the
configured limit; the server and other runs continue. A value above the RAM of the machine protects
nothing.

**Host prerequisite.** For a control group per execution the server needs Linux with cgroup v2 and a systemd unit or scope with
`Delegate=yes`:

- `artalized server install` writes such a service. A service installed by an older version gets it
  when you run the command again.
- A server started from a terminal needs a scope:
  `systemd-run --user --scope -p Delegate=yes artalized-server`.

**Fallback.** On any other host each process of the execution gets an address-space cap
(`RLIMIT_AS`) of the configured value, and no cap when none is configured. That cap counts
reserved memory per process, so programs that reserve much more than they use, such as Chromium, do
not start under it. A server that is itself started inside a pipeline step always uses the fallback
for its own steps, and all of them stay within the limit of the outer step.

`artalized doctor` and `artalized-engine check-sandbox` say whether the steps of the running server
have a memory limit, which of the two it is and, where a step gets no control group, what to change.

### Run compute limit and stalled agent processes

Two further limits sit beside the ones above; neither is a sandbox setting.

| Limit | Default | Meaning |
|---|---|---|
| Run compute limit | none | A run has no overall limit unless its caller sets one with `artalized run --timeout` (`timeout_seconds` on `trigger_pipeline`, see the [server WebSocket API](server-websocket-api.md)); the server then fails the run when its compute time exceeds it, not counting time a node spends waiting on a human. Without one, a run is bounded only where `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS` limits each script and agent execution |
| Run termination grace period | `5` seconds | When a run reaches the compute limit, or is cancelled, the server sends SIGTERM to its engine worker and SIGKILL if it is still alive after this period |
| Agent stall grace period | `60` seconds | Set by `ARTALIZED_AGENT_STALL_GRACE_SECONDS` in the table above |

**What ends when a run times out.** The engine worker and every agent and script process it started
are gone within the termination grace period: the engine ends each of its extension processes and
what they started the moment it receives SIGTERM. Node executions still running when the limit
expired are recorded as `failed` with the reason `Execution timed out`.

**Stalled agent processes.** An `agent` node's assistant process that has written its final result
message and has not exited within the stall grace period is ended by the engine. The node completes
when every required output it declares was written before the stall, and fails with a reason that
names the stall when one is missing. `artalized node-history show <node_run_id>` reports when the
engine ended the process as `stall_terminated_at`; the field is absent for an execution the engine
never had to end. This is distinct from the Agent Watchdog, which recovers a node after it has
failed.

**`HOME` and network.** No sandboxed execution uses the workspace as `HOME`. By default it is the
run-scoped `/tmp/artalized/<run_id>/home/`, removed when the run ends. For a project registered with
an external [config root](#config-root-config_root) it is `<config_root>/home/`, in both the confined
and the `disabled` environment, so tool caches such as `~/.cache/pre-commit` persist between runs
and stay out of the repository. A node that needs the network, for example the
git-ops commit node whose hooks fetch their environments on first install, declares
`capabilities.network: true`; the request is still narrowed by operator policy, so a policy that
withholds network drops it.

### Tool folders of a project (`artalized project tools`)

A confined step finds only the programs installed for the whole system. Tools installed in your home
folder, such as Node through nvm, Rust through rustup, `uv` and the Python that `uv` manages, are not
there. Approve their folders for a project, and the `script` and `agent` steps of that project can
run them. Nothing is approved by default, and the rest of the home folder stays hidden.

```bash
artalized project tools approve ~/.nvm/versions/node/v22.11.0
artalized project tools list
artalized project tools revoke ~/.nvm/versions/node/v22.11.0
```

| Command | What it does |
|---|---|
| `artalized project tools approve <folder>...` | Approves one or more folders. When one of them is refused, none is approved. It prints the project's workspace and the approved folders |
| `artalized project tools revoke <folder>...` | Withdraws one or more approvals, also for a folder that no longer exists |
| `artalized project tools list` | Shows the approved folders and marks each one that is missing, replaced by a link or now refused |

Each command works on the project of the current directory; in a linked worktree that is the main
checkout. Name another project with `--project <path>`, the path of its registered workspace. Run the
commands on the machine the server runs on. The server does not have to be running.

An approval or a withdrawal applies from the next step that starts, without a server restart.

#### What an approval exposes

- **Every step of the project can read everything in the folder**, whichever pack the step comes from.
  Check what is in a folder before you approve it. Known credential stores are refused, but that list
  cannot know every one.
- The folder is read-only. A step cannot install, update or remove a tool in it.
- Other projects do not get the folder. Runs in a linked worktree of the project do.
- With `ARTALIZED_SANDBOX=disabled` steps are not confined, so approvals protect nothing.

#### Which folder to approve

| Tool | Folder to approve | Note |
|---|---|---|
| Node through nvm | `~/.nvm/versions/node/<version>` | Not only its `bin`: `npm` links into the `lib` folder beside it |
| Rust through rustup | `~/.rustup/toolchains/<name>` | Not `~/.cargo/bin`: the `cargo` there looks for its toolchain in the step's own `HOME` and finds none |
| `uv` | `~/.local/bin` | This exposes every other program in that folder too |
| Python managed by `uv` | The versioned folder in `~/.local/share/uv/python` | Also needed for a project's `.venv` that was made with this Python |

A new version of a tool is usually a new folder, which needs its own approval.

#### Order on the `PATH`

When an approved folder has a `bin` folder, that `bin` goes on the step's `PATH`; otherwise the folder
itself does. Approved folders come after the system directories, so an approval cannot replace `git`
or `sh`. When the system has the same tool in another version, the step therefore runs the system's
one. To use yours, put its folder first in the script itself, or call the tool by its full path:

```bash
export PATH="/home/me/.nvm/versions/node/v22.11.0/bin:$PATH"
npm test
```

An approved folder has the same path in the step as on the host. Write that path in full: `~` and
`$HOME` name the step's own home in a step, not yours.

#### Tool caches

Your own caches, such as `~/.npm` and `~/.cargo/registry`, are not exposed. A tool makes its cache in
the step's own `HOME`, where it starts empty. That `HOME` is removed when the run ends, unless the
project has an external [config root](#config-root-config_root): then the cache is kept between runs. A
`script` step that has to download packages also needs `capabilities.network: true`.

#### Folders that are refused

`approve` refuses these folders, also when a link leads to them:

- your home folder and every folder above it;
- the platform's own data (`~/.artalized` and the config roots of projects) and credential stores such
  as `~/.ssh` and `~/.claude`, and any folder inside or above one. `~/.local` and `~/.cargo` are
  refused for this reason, but `~/.local/bin` and `~/.cargo/bin` can be approved;
- system directories, such as `/usr`. A folder inside `/opt`, such as `/opt/node`, can be approved;
- a folder that contains, or lies inside, the workspace of a registered project;
- a folder with `:` in its path.

The folders are checked again when a step starts. A folder that is then missing, replaced by a link or
refused is left out. The step still runs, and a warning names the folder and the reason. The warning is
in the step's stderr stream, which is kept with the run. When a `script` step fails, its failure
message has the warning too. `artalized run` prints no warning for a step that passes, so use
`artalized project tools list` to check your approvals: it marks each such folder with the reason.

#### The approvals file

Approvals are kept in `~/.artalized/tool-folders.json` on the server's machine. Only these commands
write it; do not edit it by hand. A pack, a pipeline, a file in the repository or a confined step
cannot approve a folder. When the file is damaged, no folder is approved for any project: steps run
without them and give the same kind of warning, and `approve` and `revoke` do not overwrite the file.
Repair it, or remove it and approve the folders again.

Do not register your home folder as a project. Its steps can write everything in it, the approvals
file included, so `approve` refuses such a project and its steps get no approved folders.

#### Errors

Standard error carries `error[<code>]: <message>`:

| Exit code | Error code | Cause |
|---|---|---|
| 1 | `approvals_damaged` | The approvals file cannot be read |
| 2 | `folder_refused` | The folder may not be approved; the message gives the reason |
| 2 | `folder_not_found` | The folder to approve does not exist, or is not a folder |
| 2 | `not_approved` | The folder to revoke is not approved for this project |
| 2 | `no_project` | The path is not the workspace of a registered project; name it with `--project` |
| 2 | `project_refused` | The project's workspace contains the approvals file |

### The OAuth-session credential grant

The `agent` nodes that run the `claude` CLI can authenticate with the host's claude.ai OAuth session
instead of an `ANTHROPIC_API_KEY`-style variable. Code the owner already trusts needs no approval:

- the packs that come with Artalized, and pack releases that Artalized signed
- the owner's own [personal packs](#personal-pack-source)
- the project's own pipelines, and the packs it holds itself in `.artalized/packs/`

Every other pack needs the owner's approval once, like the other
[permissions of a pack](#the-permissions-of-a-pack). As a command:

```bash
artalized pack grant --capability oauth_session --pack <pack>
```

A step can write in the project, so the project's own pipelines are trusted as they are at the moment
they run. `ARTALIZED_SANDBOX_OAUTH_SESSION=denied` is the
server-wide off switch: with it, no pack receives the session, whatever it was granted.

When granted, the engine copies only the host's Claude Code session credential — never the
containing config directory, which also holds conversation history, settings, and plugin state —
into a run-scoped directory, and points the granted execution's `HOME` and
`CLAUDE_CONFIG_DIR` at that copy. Without the grant (and without an authenticating variable such as
`ANTHROPIC_API_KEY`) a Claude-backend node fails before the CLI starts, with an error naming the
`artalized pack grant` command, and `sandbox.grant_oauth_session` when the off switch is set. A new
run is checked for this before its first step, so it stops at once and not halfway. See
[design: the OAuth-session credential grant](design.md#the-oauth-session-credential-grant) for the
full mechanism, including why the copy exists (rather than a shared bind) and how it differs from
`auth_mode`, the unrelated server client-authentication setting.

#### The permissions of a pack

A pack from others can be used once the owner of the server allowed everything its steps ask for:

| Permission | Asked for when a step of the pack, or of a pipeline it calls |
|---|---|
| `oauth_session` | runs AI with the Claude login of the host (not when an API key is set) |
| `github_session` | declares the credential `GH_TOKEN` |
| `repositories` | declares another repository of the project |
| `generated_executables` | declares a program of its generator |

The client and `artalized pack add` ask for all of them right after the install. Until they are all
allowed, no pipeline of the pack starts, also not from a schedule or through `auto_start`; pressing
Run or `artalized run` at a terminal asks again. An `auto_start` pipeline then starts with the next
start of the server. Only the owner can allow them.

Packs that come with Artalized, releases Artalized signed, personal packs and the project's own packs are never held
back. A signed release that uses `GH_TOKEN` still asks after the install, because a step without the
permission gets no GitHub login. `git_signing` is not in the list, because a step cannot declare that
it signs commits: grant it with `artalized pack grant --capability git_signing --pack <pack>`.

#### Persisting the off switch per workspace

Setting `ARTALIZED_SANDBOX_OAUTH_SESSION=denied` for every future server launch against the same
workspace otherwise means exporting it in a shell profile outside the project entirely. Instead, a
workspace can persist the choice locally in `.artalized/server.local.json`:

```json
{
  "sandbox_oauth_session": "denied"
}
```

This file is host-local and gitignored by default (the `.gitignore` entry ships with every
workspace) — it is never shared via the committed, team-visible project configuration, unlike
`.artalized/server.json`. Resolution order for the off switch is:

1. `ARTALIZED_SANDBOX_OAUTH_SESSION` environment variable (`granted` or `denied`) — when set, this
   alone decides the outcome and `server.local.json` is not even opened, valid or not.
2. `.artalized/server.local.json`'s `sandbox_oauth_session` key, when the environment variable is
   unset (or empty).
3. Built-in default (`granted`).

A `sandbox_oauth_session` value outside `{"granted", "denied"}`, or a malformed
`server.local.json` (invalid JSON, or a non-object document), makes the engine fail fast with a
clear error rather than silently falling back to `denied` or `granted` — the same fail-fast
posture as an invalid environment variable value.

This file only sets the same server-wide off switch `ARTALIZED_SANDBOX_OAUTH_SESSION`
does. It does not replace, and has no effect on, the per-pack `oauth_session` sandbox-capability
grant described next (REQ-SECURITY-004): a `claude` agent node still receives `CLAUDE_CONFIG_DIR`
only when both gates pass — the switch not denied (by the environment variable or this file)
**and** the executing pack's own capability grant.

#### Narrowing the grant to one pack

A `claude` agent node of a pack from others receives `CLAUDE_CONFIG_DIR` only when its executing pack
holds the `oauth_session` sandbox-capability grant. An operator grants it explicitly, per pack, with:

```bash
artalized pack grant --capability oauth_session --pack <pack>
```

Omit `--pack` to grant it unqualified, which covers every pack including a workspace-local
pipeline that carries no pack provenance at all. Granting one named pack never implicitly extends
the capability to any other pack installed on the same server.

A pack-qualified grant is matched against the pack of the pipeline's **server-registered**
`pipelines` row, resolved through the run id the server passes to the engine (for a nested
sub-pipeline it walks to the top-level run, so a sub-pipeline's agent nodes are governed by the
top-level run's pack) -- not against the pipeline YAML's own `id`. A hermetic test run (the internal `run --run-id` worker against an isolated database,
with no server-created, registered run) has no pack provenance and is honored only by an unqualified
grant (omit `--pack`). Revoke with:

```bash
artalized pack revoke --capability oauth_session --pack <pack>
```

List current grants with `artalized pack grants` (add `--pack <name>` to filter to one pack). All three
are owner-only, mirroring the existing `artalized addon grant`/`revoke`/`grants` surface — see
[design: narrowed per pack](design.md#narrowed-per-pack) for how the grant is persisted and
evaluated.

#### Registering a resolvable pack's pipelines headlessly

A pack can be resolvable on this host without its pipelines being registered yet — most commonly
a first-party pack declared in `.artalized/dependencies.json` whose byte installation is a
documented no-op, so nothing ever triggered the registration pass. `artalized pack register` reaches the
same registration outcome the server's `install_packs` verb performs on any other pack install,
without needing a UI session:

```bash
artalized pack register --project <project-id> --pack artalized/reference
```

Repeat `--pack` to register more than one pack in the same call. The server acknowledges at once
with a registration id and registers in the background, so the command never hits the CLI's 5 second
server timeout however large the pack is. By default it then follows the registration: it prints each
pipeline as it registers and ends with `N pipeline(s) registered`. A pack whose pipelines partially
fail validation still registers the rest; the command then reports one line per failure naming the
pipeline and the reason on stderr and exits non-zero. `--no-wait` exits right after the
acknowledgment; read the registration later with `artalized pack status <registration-id>`.

A pack declared from a git checkout (`checkout` in `dependencies.json`) is pinned by registration:
when it registers cleanly its `ref` moves to the checkout's HEAD, so the server's `tested against`
notice names the new commit. The file is replaced atomically and the previous one is kept as
`dependencies.json.bak-<previous ref>` beside it. Registration is refused when the checkout has
uncommitted changes to tracked files, and `--ref <sha>` asserts the commit the checkout is at: a
different HEAD is refused with the pinned ref, the expected and the actual commit, and the `git`
command that fixes it. `--ref` never moves the checkout.

`artalized pack deploy` performs a whole pack update in one command:

```bash
artalized pack deploy --project <project-id> --pack acme-ops --ref <sha>
```

It refuses while any run of the project is pending, running or paused (naming the runs), because the
server reads pack YAML live from the checkout. Otherwise it moves the declared checkout to `<sha>`
detached (refusing a checkout with uncommitted changes, and fetching the commit from the checkout's
remotes when it does not hold it yet), registers the pack, moves the pinned ref, and
ends by printing the previous and the new commit. It never commits or pushes in the workspace
repository: the pin pull request that records the new ref in the repository-tracked
`.artalized/dependencies.json` stays a separate reviewed step, since the platform does not write to a
repository's history on the owner's behalf. It does not restart the server.

### The git_signing grant

A repository that requires GPG or SSH signed commits cannot be committed to from a sandboxed node
by default: the sandbox homes at the workspace, so the operator's signing key and agent are not
there. The `git_signing` sandbox capability lets a pack's nodes create signed commits, and it is
deny-by-default: no pack holds it until an operator grants it, per pack, with:

```bash
artalized pack grant --capability git_signing --pack <pack>
```

Omit `--pack` to grant it unqualified, which covers every pack including a workspace-local
pipeline that carries no pack provenance. Revoke with `artalized pack revoke --capability git_signing
[--pack <name>]` and list with `artalized pack grants`. These are the same owner-only verbs as for
`oauth_session` (REQ-SECURITY-004). Unlike `oauth_session`, there is no server-wide off switch
above it: the per-pack grant is the only gate.

**What a granted node receives.** Only a pack's `script` and `agent` nodes are affected; `agent_router`
nodes never receive the grant. The repository's effective `gpg.format`
selects exactly one agent, and the other is never touched:

- `ssh`: the agent socket named by `SSH_AUTH_SOCK` is bound into the sandbox, and the public half
  of `user.signingkey` is conveyed by value as a `key::<public key>` override.
- `openpgp` (also when `gpg.format` is unset): the gpg-agent socket reported by
  `gpgconf --list-dirs agent-socket` is bound into a per-node scratch `GNUPGHOME` that holds only
  the exported public key.

No `~/.ssh` or `~/.gnupg` directory is bound and no private key material enters the sandbox. If
the socket cannot be found, or `gpg.format` is `x509` (not supported by the grant), the node
receives no socket and a one-line warning on its stderr.

**Nodes without the grant.** git's signing programs point at a refusal shim, so a commit that
needs a signature (`commit.gpgsign=true`, or `-S`) fails at the signing step. No commit object is
created, and the node's failure names the signing setting in effect and the exact command that
would allow it, `artalized pack grant --capability git_signing --pack <pack>`. The shim is diagnostic
only: a node can opt out of signing (`--no-gpg-sign`, `git -c commit.gpgsign=false`) and commit
unsigned, which gains it no authority. The boundary is that the agent socket is never in an
ungranted node's sandbox. See [design: the git_signing
grant](design.md#the-git_signing-grant) for the mechanism.

**Consequences of granting it.** Read these before granting:

- A granted pack's nodes can sign any data with the operator's key, not only commits.
- A granted node that already holds network egress (every `agent` node, or a `script` node
  declaring `capabilities.network: true`) can also use a forwarded SSH agent to
  authenticate to remote hosts.

The grant itself never adds network access: a `script` node holding it without its own
`capabilities.network: true` still runs in an isolated network namespace, where the forwarded
agent cannot reach a remote host.

### The github_session grant

A step that runs `gh` needs a `GH_TOKEN`, and exporting one into the server's environment serves every
pack and project at once and is read once, when the server starts. The `github_session` pack
capability replaces that with the owner's own `gh` login. The engine resolves the login on the host
each time a declaring step starts and conveys it, as the `GH_TOKEN` credential the step already
declares, only to steps of packs the owner has granted the capability. It is deny-by-default: no pack
holds it until an operator grants it, per pack, with:

```bash
artalized pack grant --capability github_session --pack <pack>
```

`--pack` takes the pack's directory name, as in the `<pack>:<path>` address its pipelines are
registered under. It is not the `<publisher>/<pack>` badge in a pipeline's `pack:` field: a grant
under that form matches no pack.

Omit `--pack` to grant it unqualified, which covers every pack including a workspace-local pipeline
that carries no pack provenance. Revoke with `artalized pack revoke --capability github_session
[--pack <name>]` and list with `artalized pack grants`. These are the same owner-only verbs as for
`oauth_session` and `git_signing`. The login is the one `gh` holds on the machine that runs the
engine; no service file is edited and no `--credential` is recorded, so a server registered with
`artalized server install` needs no change.

**Which steps receive the login.** Only a `script` or an `agent` step that declares
`credentials: [GH_TOKEN]` in its `capabilities:` block, in a pack that holds the grant. A step that
does not declare `GH_TOKEN` receives nothing, and `agent_router` steps never receive the login, granted or
not. The declaration stays a request: operator policy
(`ARTALIZED_NODE_CAPABILITY_CREDENTIALS`) still narrows what a step receives, and a `GH_TOKEN` it
withholds is never resolved from the host, even in a granted pack.

**An exported GH_TOKEN keeps today's behavior.** When `GH_TOKEN` is set in the engine's environment, a
declaring step receives that value exactly as before, with or without the grant, and `gh` on the host
is not consulted. The same holds for a `GH_TOKEN` in one of the project's `credentials.env` files, which
also overrides the exported one (see [per-project credentials](nodes/script.md#capabilities)).

**Nested runs.** A pipeline called from another pipeline is governed by its top-level run's pack, not
by the pack that ships the called pipeline: grant the pack that starts the run.

**Resolved per step, on the host.** The engine asks `gh` when each declaring step starts, never once
at server start, so a login that changes, is revoked or is signed out takes effect at the next step
without restarting the server. The value is placed only in that step's own environment. It is not
written to the server or engine environment, to a file the engine writes, to the logs or to run
records.

**A declaring step that does not receive it.** The step runs without `GH_TOKEN` and gets a warning on
its stderr stream that names the step, the pack and the cause, never the value. A pack that is not
granted gets the exact command, `artalized pack grant --capability github_session --pack <pack>`. The other
causes are reported separately: `gh` is not on the engine's `PATH`, `gh` is signed out, and the
keyring is locked or cannot be read. In that last case unlock the keyring; signing in again is not
needed.

**Only the stored login answers.** `gh` itself prefers a `GH_TOKEN` or `GITHUB_TOKEN` from its
environment, so the engine withholds both from it. A `GITHUB_TOKEN` exported for the server therefore
never reaches a step under the name `GH_TOKEN`.

**Consequences of granting it.** Read these before granting:

- A granted pack's declaring steps hold your GitHub login and can do anything that login can do on
  GitHub, not only what the pipeline intends.
- The grant confines steps only while the sandbox is enforced. With `ARTALIZED_SANDBOX=disabled` a
  step runs unconfined and already reaches your host environment and `gh` configuration directly, so
  the grant no longer limits what it can use.

See [design: the github_session grant](design.md#the-github_session-grant) for the mechanism.

### The publish_branch and fetch_origin capabilities

A sandboxed node cannot push over an SSH remote: the sandbox homes at the workspace and binds no SSH
configuration, key or agent. A `script` node therefore asks the engine to do the transfer by
declaring `capabilities.publish_branch` (publish one named branch) or `capabilities.fetch_origin`
(`git ls-remote` and `git fetch` only). The engine, running outside the sandbox, relays the transfer
over your own SSH setup, so the host alias in `~/.ssh/config`, your agent and your `known_hosts`
apply unchanged and the remote URL is never switched to HTTPS. Like every capability it is a
request, not a grant, and it is allowed by default; two operator variables narrow it:

| Variable | Values | Effect |
| --- | --- | --- |
| `ARTALIZED_NODE_CAPABILITY_PUBLISH_BRANCH` | `allow` (default) or `deny` | `deny` withholds both `publish_branch` and `fetch_origin` from every node |
| `ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE` | `allow` (default) or `deny` | `deny` drops `force: true` from a conveyed `publish_branch`, so a non-fast-forward update is refused |

`ARTALIZED_NODE_CAPABILITY_RUN_EXERCISES` (`allow` or `deny`) does the same for
[`capabilities.run_exercises`](nodes/script.md), with which the included pipeline improver runs a
pipeline's test cases.

Any other value fails pipeline startup. All default to allow, as every node capability policy does,
so the force-with-lease publication of the finalize pipeline works without an opt-in.

**What a node receives.** Only a unix socket the engine listens on for that one node execution, a
small git remote helper (`git-remote-artalized`) and one git override that routes the origin URL to
that helper. The workspace's configured origin URL is not changed. No private key, SSH agent socket
or `~/.ssh` directory is bound into the sandbox, `HOME` stays confined, and no `SSH_AUTH_SOCK` value
appears in the node's environment because of these two capabilities. (The `git_signing` grant above
and the `SSH_AUTH_SOCK` credential allowlist entry convey the agent socket, or its value, to nodes
that request them; that is independent of this section.)

**`gh` in a sandboxed step.** `gh` cannot find its repository through the relayed origin, nor resolve
an SSH host alias. When the origin is on github.com, a `script` step that declares `gh` therefore gets
the repository's name in `GH_REPO`; the engine resolves a host alias with your own `ssh -G`. A step
that works in [other repositories](#the-repositories-grant) does not get it, and names its repository
itself with `gh --repo`.

**What the engine enforces.** The engine talks only to the origin URL it read from the workspace's
git configuration before the run's first node started and stored on the run record, so a node that
rewrites its workspace configuration cannot redirect a later publish. It refuses any branch other than
the declared one, any tag, any deletion, any refspec that maps onto another ref and any
non-fast-forward update unless `force: true` was declared and policy allows it. It runs no workspace
hook and honors no repository-local `core.sshCommand`, `core.hooksPath`, `url.*.insteadOf` or
`include.path` on the host; only your global git configuration selects the host-side `ssh` command.
A fetch-only grant refuses every write.

**Refusals name the cause.** A node that declared neither capability, or whose declaration policy
withheld, fails with a message naming the node, the branch, the remote and the reason. Origin URLs
that use `https` or `git://` are refused by name: the broker serves `ssh://`, scp-style `host:path`,
`file://` and local paths.

**Consequences of leaving the default.** Read these before relying on it:

- A node holding `publish_branch` can publish the one branch it declared to your origin with your
  SSH identity, and can read from the origin.
- The origin is captured when a run starts. A node of an earlier run that persistently rewrote the
  workspace origin is not detected; pinning the origin at workspace registration is a follow-up.
- A step that pushes several branches at once (the integration restack cascade) cannot declare them
  and keeps needing `ARTALIZED_SANDBOX=disabled`, as do the other documented uses of that setting.
- The capability delivers the transfer itself, proven live with the reference pipeline
  `example-publish-branch` on an SSH host alias origin with the sandbox enforced.
- The capability delivers the transfer itself. What else a run needs from the sandbox is up to its
  pipelines. A pipeline that makes a worktree, publishes a branch and opens a draft pull request can
  do so with the sandbox enforced. For such a run:

  - `git`, `gh` and the other commands its steps run must be on the server's `PATH`;
  - the server needs a `GH_TOKEN`, or the pack the `github_session` grant above;
  - git needs a name and an email for the commits. A sandboxed step gets `user.name` and `user.email`
    of your global git configuration, and nothing else of it. The repository's own git configuration
    wins, and so does `home/.gitconfig` of the project's config root.

See [script node capabilities](nodes/script.md#capabilities) for the declaration and
[pipeline authoring](pipeline-authoring.md#script-origin-access) for how the generator projects it.

### The repositories grant

A project declares the other repositories it works in once, in `repositories.json` under its
configuration root, and a node is granted one only by naming it in its `repositories` capability
(REQ-PIPELINE-153). The file is a list of `{name, path}` entries, `path` absolute or `~`-prefixed and
pointing at a git checkout:

```json
{"repositories": [{"name": "client-planning", "path": "~/projects/client-planning"}]}
```

A pack's pipelines also need the pack's `repositories` sandbox capability. Omitting `--pack` grants it
unqualified, covering every pack and a workspace-local pipeline; naming a pack qualifies the grant to
that pack's own nodes only. The example below qualifies the grant to the `reference` pack:

```bash
artalized pack grant --capability repositories --pack reference
```

The pack is named by the identity its pipelines resolve to, the bare name of its directory. A grant
conveys filesystem reach only; see [Repositories](nodes/script.md#repositories) for what is bound and
the risk of a writable git directory.

### Executable grants and venv-installed tools

A node's `capabilities.executables` grant (see `NODE_EXECUTABLE_ALLOWLIST` in
`pipeline/artalized_pipeline/node_capabilities.py`) resolves a command name against the engine's
own `PATH` and binds the resolved file into the sandbox by name. When the resolved file is a
venv console-script — the normal shape of a `pip`/`uv`-installed CLI tool — its shebang names an
absolute interpreter path inside that venv, and the interpreter needs its own venv's
`site-packages` to import anything at all. The engine detects this (a sibling `pyvenv.cfg` next to
the shebang interpreter is the marker) and additionally binds that venv's root read-only at its own
real path, so the interpreter resolves itself exactly as it would unsandboxed. Two granted
executables that share one venv bind its root only once.

This fully supports a **regular** (non-editable) venv install. An **editable** install
(`pip install -e` / `uv pip install -e`) is refused outright with a clear configuration error at
sandbox-argv construction time, rather than left to fail with a confusing `ModuleNotFoundError`
once already running inside the sandbox: its actual package source lives outside the venv at an
arbitrary host path, reachable only through a `.pth` redirect or a PEP 610 `direct_url.json`, and
binding that path would expose an operator-chosen, unbounded amount of the host filesystem per
capability grant — directly against this sandbox's deny-by-default posture. This is a deliberate,
permanent boundary, not a gap awaiting a fix: install the granted executable as a regular build, or
run the workflow with `ARTALIZED_SANDBOX=disabled` if it is a trusted development flow that does not
need confinement. See `SandboxUnsupportedExecutableError` in
`pipeline/artalized_pipeline/sandbox.py` for the detection mechanism.

### Prerequisite

Enforcement needs the `bwrap` binary and a kernel that permits unprivileged user namespaces:

```bash
# Debian / Ubuntu
sudo apt install bubblewrap

# Fedora / RHEL
sudo dnf install bubblewrap
```

Verify the host can build a namespace:

```bash
bwrap --ro-bind /usr /usr --ro-bind-try /lib /lib --ro-bind-try /lib64 /lib64 \
      --unshare-all --clearenv -- /usr/bin/env true && echo "sandbox usable"
```

The `/lib` and `/lib64` binds are needed even on distributions where they are symlinks into
`/usr`: without them the dynamic linker is absent from the namespace and every binary fails to
start.

### Validation (fail-fast at startup)

Sandbox configuration is validated when the engine loads its config, so a mistake surfaces before
any node runs rather than mid-execution:

- An unrecognized `ARTALIZED_SANDBOX` value is rejected rather than treated as "not enforced". This
  matters: without it a typo such as `ARTALIZED_SANDBOX=enabled` would silently disable the
  boundary.
- A limit that is no whole number, is negative or is empty is rejected, so a typo or a failed shell
  expansion never removes a limit silently. `0` means no limit.
- Under `enforced` mode the engine probes the sandbox end-to-end and refuses to start when one
  cannot be established. This catches what a `PATH` lookup cannot: `bwrap` present while the kernel
  denies unprivileged user namespaces. The probe runs once per process, and its message names the
  binary, the user-namespace requirement, and the `ARTALIZED_SANDBOX=disabled` escape hatch.

### Disabling confinement

`ARTALIZED_SANDBOX=disabled` exists for hosts that cannot provide unprivileged user namespaces. It
runs extension code directly on the host and prints a warning on every spawn. Do not use it on any
host that runs untrusted or marketplace packs.

What it drops is the isolation: filesystem confinement and network denial. The environment is still
not inherited. An extension or agent shell starts from an allowlist plus the engine's explicit
injections, such as an agent node's credential grants:

- `PATH`, `LANG`, `LC_*`, `TERM`, `TZ`, `USER`, `LOGNAME`, `SHELL` and `TMPDIR`.
- Git identity and configuration: `GIT_AUTHOR_*`, `GIT_COMMITTER_*`, `GIT_CONFIG_*` and
  `GIT_TERMINAL_PROMPT`. Repo-locating and credential names (`GIT_DIR`, `GIT_WORK_TREE`,
  `GIT_INDEX_FILE`, `GIT_OBJECT_DIRECTORY`, `GIT_ASKPASS`, `GIT_SSH_COMMAND`) are never forwarded.
- `GIT_CONFIG_GLOBAL`, set to the owner's global git config when one exists (`~/.gitconfig` or the
  XDG `git/config`) so commits keep the owner's identity. This is the one value that names the owner's
  home directory, and `~/` include paths inside that file resolve against the execution's `HOME`.

`ARTALIZED_SANDBOX`, `ARTALIZED_PACK_SOURCE` and `PYTHONPATH` of the server process are never
forwarded. `HOME` names a run-scoped directory outside any workspace and the owner's `HOME` is never forwarded, so the owner's
`~/.artalized` (including `registered-service.json`) is not named. A pipeline that needs the
registered server endpoint receives it as an explicit input.

Migration: a disabled-sandbox node no longer inherits `SSH_AUTH_SOCK`, proxy variables
(`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`), a CA bundle (`SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`),
`XDG_*` directories or `VIRTUAL_ENV`. A node that needs one of them receives it through an explicit
injection, such as a credential grant or a declared input.

What the mode keeps is the resource limits you configured: CPU, memory, and wall clock are all still
applied, on the streaming and non-streaming paths alike, because control groups, rlimits and a
process-group kill need no namespace support.

### Persisted default (`.artalized/dev.json`'s `sandbox_mode`)

`ARTALIZED_SANDBOX` is a pure ambient env var: it must be set in the shell environment before the
`artalized-server` process starts, which spawns every internal worker (`artalized-engine run --run-id`) subprocess it drives
inheriting that same environment. To make the effective mode discoverable rather than only visible
in whatever shell happened to start the server, `.artalized/dev.json` (see
`server/artalized_server/dev_config.py`) carries an optional `sandbox_mode` field alongside its
existing `port`/`state_db_path`/`workspace_path`/`log_path` fields.

Precedence: an `ARTALIZED_SANDBOX` explicitly set in the server process's own environment always
wins for that run — it is the deliberate, ephemeral override — and is written back into
`dev.json` so the discoverable default stays current. Absent an ambient value, the persisted
`dev.json` value is used and exported into the server process's environment before any engine
subprocess is spawned. A persisted `disabled` is the exception: the file lies in the project, so a
cloned repository or a step could have written it. The server prints a warning and keeps the sandbox
on; to switch it off, set `ARTALIZED_SANDBOX=disabled` for each start. When neither is set, nothing is invented or persisted, and the engine falls
back to its own default (`enforced`).

---

## Run mode (`default_run_mode`)

`artalized run` either blocks until the run finishes (**attached**) or submits it and returns
immediately (**detached**). The pipeline engine executes server-side whether or not a client is
attached, so a detached run abandons nothing — it keeps going, and stays reachable.

### Choosing a mode per invocation

```bash
artalized run deploy              # attached: block until the run ends
artalized run deploy --detach     # detached: print the run id and return
artalized run deploy -d           # same, short form
artalized run deploy --attach     # force attached despite a detached default
```

`--detach` and `--attach` are mutually exclusive. Flags precede the trailing free-text; when that
text itself begins with a dash, `--` terminates flag parsing so it is forwarded verbatim:

```bash
artalized run commit -d -- --no-verify and some wording
```

### Starting while the server is still preparing

After a start the server prepares its registered pipelines, which can take two to three minutes. You
can start a pipeline in that time. In both modes `artalized run` first asks the server for the
pipeline's inputs, waits up to 180 seconds for that answer, and only then starts the run, once.

- After 5 seconds of waiting, one line on stderr says that the server is still preparing the
  pipeline.
- Without an answer within 180 seconds, the command ends with `error[server_timeout]` and exit
  code 4, and no run was created.
- Ctrl-C during this wait ends the command, and no run was created.

Once the command has asked the server to start the run, a timeout can still leave a run behind. The
error message says so; check `artalized runs list` before starting again.

### Passing inputs and running exactly once

```bash
artalized run acme-implement --input tag=REQ-X-001 --input sections_mode=parallel
artalized run acme-implement --no-retry --timeout 5400 --input tag=REQ-X-001
```

- `--input KEY=VALUE` (repeatable) passes a declared pipeline input by name. An input the pipeline
  does not declare is refused before the run is triggered, with an error naming it and the declared
  inputs. A value may itself contain `=`.
- `--no-retry` runs the pipeline exactly once: a failed run is not retried automatically, so it
  never produces a second run.
- `--timeout SECONDS` sets a compute-time limit for the whole run; without it the run has none.
  Time spent waiting on a human does not count toward it.
- `--binding-profile NAME` runs the pipeline with that binding profile (for example `mock`) instead
  of its declared default.
- `--non-interactive` runs the pipeline with no human (REQ-PIPELINE-126): a gate that declares a
  `non_interactive:` outcome takes it instead of asking, and any other gate still waits for an
  answer. A node that ends the run with `ends_run:` records a status and a message on the run;
  `artalized runs status` and the run monitor show the message.

The retry limit and timeout set by `--no-retry` and `--timeout` are recorded on the run
(`max_retries`, `timeout_seconds`), so any client shows what governed it.

### Coming back to a detached run

```bash
artalized runs status <run-id>          # current state, returns immediately
artalized runs status <run-id> --json   # the same state as the full runs.get record
artalized runs attach <run-id>          # block until it ends, with node progress
artalized runs attach <run-id> --quiet  # block, without the per-node progress lines
artalized runs list [--pipeline P] [--status S] [--limit N] [--json]   # the project's runs, newest first, with id, pipeline and state
artalized runs answer <run-id> <node> --message TEXT [--accept]        # reply to a dialogue gate; --accept finalises it
artalized runs answer <run-id> <node> --choice VALUE                   # pick an option of a choice gate and finalise it
artalized runs answer <run-id> <node> --recommended                    # answer with the gate's recommended default and finalise it
artalized runs review <run-id> <node> --approve                        # approve a review gate
artalized runs review <run-id> <node> --reject --feedback TEXT         # reject a review gate with feedback
artalized runs cancel <run-id>          # cancel a run; a run that already ended is left unchanged (exit 0)
artalized runs output <run-id> [--json] # a finished run's final output (its result), as text or JSON
artalized runs continue <run-id> [--dry-run] [--rerun NODE]... [--accept-workspace-changes] [--from NODE]... [--assume-output NODE.KEY=VALUE]... [--entry-plan FILE] [--from-state] [--detach] [--json]   # continue a failed, cancelled or incomplete run as a new run that reuses the recorded results of its still-valid nodes
artalized runs dag <run-id>             # the run's nodes with state, sub-run scopes and urgency
artalized runs dag <run-id> --scope <run-id>/<key>/<key>   # step into a sub-pipeline by its scope path (--json for the runs.dag message)
artalized runs repair <run-id> <node>                      # a failed node's Agent Watchdog repair runs, one per attempt, with the selected attempt's node states, output and usage (--attempt N, --json)
artalized runs usage <run-id>           # per-invocation token ledger (tokens only, no cost)
artalized runs usage <run-id> --node plan --model claude-sonnet-5 --json   # the runs.usage message, verbatim
artalized runs interactions <run-id> <node-id> [--attempt N]               # per-turn timeline of one agent node
artalized runs audit <run-id>           # recorded per-run audit of a run from before the deep audit replaced it
artalized runs audit <run-id> --all --scope fit --node plan --verdict finding --json   # include pass/cached rows, filter (each repeatable), or print the raw audit block
artalized worktrees                     # git worktrees currently held by a run (--json for the worktrees.list message)
artalized lines                         # lines of work with stage and state (--json for the lines.list message)
artalized node-history <identity> [filters]   # every execution of a node identity (paged; --json for node_history.list)
artalized node-history show <node_run_id>    # one execution: inputs, output, diagnostic, per-turn tokens
artalized node-history <identity> --stats [filters]   # aggregates of the filtered executions (--json for node_history.analytics)
artalized node-history <identity> --compare HASH_A HASH_B [--min-sample N]   # two definition hashes side by side (--json for node_history.compare)
artalized node-history <identity> --include-replays [filters]   # also list replay runs, which are left out by default
artalized replay <node_run_id> [--samples N] [--patch-prompt FILE] [--patch-asset PATH=FILE ...] [--wait] [--json]   # replay a recorded node execution (node_history.replay)
artalized replay show <comparison_id> [--json]   # a stored replay comparison: per-side distribution or output diff, plus fidelity (node_history.replay_comparison.get)
artalized deep-audit plan <pipeline> --node ID | --suspects [--rejudge ID] [--last-runs N] [--json]   # plan a paid audit of chosen nodes; calls no model (deep_audit.plan)
artalized deep-audit approve <plan-id> [--drop ID] [--cap TOKENS]   # approve a plan; the only step that spends tokens (deep_audit.approve)
artalized deep-audit show <plan-id> [--json]   # a plan's status, verdicts, measured tokens and uncovered nodes (deep_audit.get)
artalized audit-patch plan <deep-audit-id> --finding ID [--json]   # plan patches of chosen deep-audit findings; calls no model (audit_patches.plan)
artalized audit-patch approve <plan-id> [--drop ID] [--cap TOKENS]   # approve a patch plan; the only step that spends tokens (audit_patches.approve)
artalized audit-patch show <plan-id> [--json]   # a patch plan, its patches, their evidence and cost (audit_patches.get)
artalized audit-patch list --deep-audit ID | --run ID [--json]   # patches with replay evidence, merge commit and before/after metrics (audit_patches.list)
artalized pipeline-audit <pipeline> [--last N] [--since T] [--until T] [--json]   # audit of a pipeline over its last runs (pipeline_audit.get)
```

Ending `runs attach` with Ctrl-C or SIGTERM cancels the run, so a script or an assistant whose command can time out must poll `runs status` instead of attaching.

`--json` emits the run record verbatim — run status, failure reason, and every node run with its
status, timestamps, and output — so a script can poll a detached run without parsing the human
lines. This is the same `--json` convention `artalized config show` and `artalized audit list`
follow.

The text form of `runs status` asks the server for a summary of the run, so its answer does not grow with
the output of the nodes. `--json` reads the full record.

A command about a run that gets no usable answer exits `4` with one of these codes:

| Error code | Cause |
|---|---|
| `connection_lost` | The connection to the server was lost. The run itself continues |
| `answer_too_large` | The server sent a message above the 64 MiB the CLI accepts. The message names the request it answers, or no request when it was an event |
| `server_timeout` | The server did not answer in time. The message names the time waited: up to 60 seconds for a request that reads a run or a list of runs, 5 seconds for most others |

When an answer is too large, ask for less: `runs status` without `--json`, or `runs list` with a smaller
`--limit`.

`runs attach` behaves exactly as attached mode does — same progress output, same handling of
human-input prompts, same exit codes — because both go through the same implementation. A
detached run that pauses at a human-input gate waits there: answer it in the UI, or re-attach and
answer it from the terminal. Detaching never strands a run.

At a review gate the terminal prints what is under review, the producer's output and the files it
declares, and asks `approve or reject? [a/r]`; a rejection also asks what should change. Of a long
output it prints the start, up to a `## Details` heading if there is one, and the answer `m` prints
the rest. When stdin
is closed the gate stays open, and the command prints how to decide it with `runs review`. A gate
that somebody answers elsewhere frees the terminal within a few seconds.

`runs audit` reads the `audit` block of `runs.get`; there is no separate audit verb, and the
top-level `artalized audit` is the unrelated security audit trail. It prints the audit's status,
progress and measured token cost, then a table of verdicts (scope, node, sub-run depth, verdict,
severity, origin, handbook rule, reason, and the node-history execution id to open with
`artalized node-history show`). By default only `finding` and `unauditable` rows are listed;
`--all` adds `pass` and `cached`, `--verdict` picks kinds explicitly, and `--scope` and `--node`
(a node id or short id) narrow the rows. A `fit` finding's proposal is printed beneath the table; it
is advice, and the audit never edits a pipeline. A run without a recorded per-run audit prints
`audit: off`. No run gets a new one: the deep audit replaced it (see [run-audit.md](run-audit.md)). `runs status` adds one `audit:` line when the run has an audit.

### Continuing a failed or cancelled run

`artalized runs continue <run-id>` is for a run that ended `failed`, `cancelled` or `incomplete`, after the cause
was fixed, in place of launching the pipeline again: it starts a new run, the continuation, that
reuses the recorded result of every node the platform can show is still valid and runs the failed
node and everything after it, also inside called pipelines. It sends `runs.continue` (see the
[server WebSocket API](server-websocket-api.md#continuing-a-failed-or-cancelled-run-runscontinue)),
prints the reuse plan (one row per node, `reuse` or `rerun`, with its reason code) and the
continuation's run id, then attaches to the continuation and exits as `runs attach` does.

Ending `runs continue` without `--detach` with Ctrl-C or SIGTERM cancels the continuation, as it does for `runs attach`; pass `--detach` wherever the command can be ended by a timeout.

| Flag | Effect |
|---|---|
| `--dry-run` | Prints the plan, the workspace comparison and the settings comparison, and creates no run. |
| `--rerun NODE` | Runs this node again whatever its recorded result; repeatable. A node of a called pipeline is named by its path in the printed plan (`call_implement/verify/checks`); a bare id names that node in every pipeline the run calls. |
| `--accept-workspace-changes` | Continues although the workspace differs from how the run left it (a new commit, another branch, uncommitted changes, a missing directory or no record). The acceptance is recorded and shown by `runs status --json`. |
| `--from NODE` | Starts at this node; the nodes before it are assumed done and not run. Repeatable. See [Starting From Existing Work](server-websocket-api.md#starting-from-existing-work-runsenter-entry-plans-and-the-state-probe). |
| `--assume-output NODE.KEY=VALUE` | Supplies an output of a node before the entry, which is not run. Repeatable; `NODE.KEY:=JSON` supplies a typed value such as `true`, `3` or a list. |
| `--entry-plan FILE` | Reads a JSON entry plan: the entry nodes, and the assumed outputs with their evidence. |
| `--from-state` | Lets the pipeline's state probe decide every node from the artifacts. |
| `--detach` | Prints the continuation's run id and returns instead of attaching; `runs attach` joins it later. |
| `--json` | Prints the `runs.continue_ok` message as JSON on stdout; the attachment's progress goes to stderr. |

A refusal prints `error[<code>]: <message>` and exits non-zero: `invalid_status` (the run did not end
`failed`, `cancelled` or `incomplete`), `superseded` (a later attempt of the chain ended; the message names the
latest run), `deep_audit_run` (the auditor run of a deep audit, see
[run-audit.md](run-audit.md#the-estimate-and-the-cap)), `audit_patch_run` (a paid run of an audit-patch plan, see
[run-audit.md](run-audit.md#approval-and-cap-of-a-patch-plan)), `workspace_changed` (each directory and what differs, none created), `worktree_locked`
(the holder is named) or `concurrency_cap_reached`; an entry plan adds the
[refusal codes](server-websocket-api.md#refusal-codes) of its own. Poll the run id the verb prints, not the source
run's. A `workspace_changed` refusal is the user's to decide: `--accept-workspace-changes` is
passed only when the user accepts the change.

**Settings.** A continuation uses the settings its source run recorded (see "Once per run tree" under
[Config sources declaration](artifacts.md#config-sources-declaration)). A setting changed since that
run has no effect on the continuation; launching a new run applies the current values. The verb, also
with `--dry-run`, lists each setting whose current value differs from the one the continuation uses,
those of called pipelines included:

```text
settings that differ from the project's current ones:
  implement.require_promote_approval: this continuation uses true, the current value is false
launching a new run applies the current values
```

A setting whose values differ between pipelines has one line per pair of values, each ending with the
pipelines it applies to. When no setting differs, nothing is printed about settings. When the current
settings cannot be resolved (a configuration file does not parse, a value is not allowed or the pack's
settings command fails), the continuation proceeds all the same and the verb prints one line with the
reason: `settings could not be compared with the project's current ones: <reason>`. With `--json` the
same result is in the `setting_differences` and `settings_not_compared` fields of the message.

### Supervising a run without a terminal

`runs list`, `runs answer`, `runs review`, `runs cancel` and `runs output` let a script or an agent
steer a run from a non-interactive shell, without `runs attach` and without the UI. They send only
public server messages (`list_pipelines`, `runs.list`, `runs.get`, `hitl.get`,
`hitl.respond.message`, `hitl.respond.accept`, `hitl.review.decide` and `runs.cancel`; see the
[server WebSocket API](server-websocket-api.md)), and answer a gate through the same helpers the
attach loop uses.

| Verb | What it does |
|---|---|
| `runs list` | Prints the project's runs, newest first, as `RUN`, `PIPELINE`, `STATE` and `STARTED` columns. `--pipeline` keeps one pipeline, `--status` one state, and `--limit` (default 20) caps the rows. `--json` emits the same runs as a JSON array, each run record plus a `pipeline` name. The verb sends one `runs.list` naming the project, which the server answers with the project's runs across all its pipelines; against a server that predates that form it asks each of the project's pipelines and merges the results. |
| `runs status <run-id> --json` | The run record plus a `gates` array with one entry per waiting gate: `node_id`, `short_id`, `node_name`, `node_run_id`, `kind` (`dialogue`, `choice` or `review`), `question`, `turn_index` and, for a choice gate, `choices`. A gate whose asking node stated a default adds `recommended` (`value` and, when given, `reason`); the key is absent otherwise. A review gate adds a `review` object (`producer_node_id`, `in_band_output`, `out_of_band_paths`) and never a `recommended`. `gates` is empty when nothing waits. |
| `runs answer <run-id> <node>` | Answers a dialogue or choice gate. `--message TEXT` replies and leaves the gate open for further turns, `--accept` finalizes it, and `--choice VALUE` finalizes it with that option, which the server checks against what the gate offers. `--message` with `--accept` replies and finalizes in one call. `--recommended` answers with the gate's recommended default, as the selected choice for a choice gate and otherwise as the message followed by the accept, and prints what it sent; it exits non-zero with `error[no_recommended_default]` when the gate has none and with `error[wrong_gate_kind]` for a review gate, and cannot be combined with `--choice` or `--message`. |
| `runs review <run-id> <node>` | Decides a review gate: `--approve`, or `--reject --feedback TEXT` (feedback is required with `--reject`). A rejection re-runs the reviewed producer with the feedback and re-opens the gate on a later turn. |
| `runs cancel <run-id>` | Cancels a running run. A run that already ended is left unchanged and the verb exits 0. |
| `runs output <run-id>` | Prints a finished run's final output, the `result` of `runs.get`; a result with one named text prints as that text. `--json` keeps the result as it is and prints `{"run_id", "status", "result"}`. A run that has not ended exits non-zero with `error[not_finished]` naming its state. |

`<node>` is any of the node id, the short id, the node's display name or the node run id shown by
`runs status --json`; name a node run id when a fan-out leaves one node with several waiting gates.

When the server refuses a request, the verb exits non-zero and prints `error[<code>]: <message>`
with the server's own code, for example `invalid_choice`, `already_resolved`, `turn_index_mismatch`,
`not_a_review_item` or `not_found`. Refusals that blame the request exit 2; the rest exit as other
server errors.

A run that waits on a gate from a script looks like this:

```bash
artalized runs status "$RUN" --json | jq '.gates[] | {node_name, kind, question, choices, recommended}'
artalized runs answer "$RUN" ask --message "yes" --accept    # dialogue gate
artalized runs answer "$RUN" ask --recommended              # gate that states a recommended default
artalized runs review "$RUN" gate --approve                  # review gate
artalized runs output "$RUN"                                 # once the run has completed
```

## Assistant skill (`artalized skill generate`)

`artalized skill generate [<path>]` writes one skill file for the project that contains `<path>`
(default: the current directory), so a chat assistant such as Claude Code can run and steer the
project's pipelines without a skill per workflow. It is generated, never hand-written.

- **Location**: `<project repository>/.claude/skills/artalized/SKILL.md`, in the Agent Skills format
  (`name` and `description` frontmatter). Claude Code is the only assistant targeted.
- **Content**: the file lists every directly launchable pipeline (`user_invocable` not false) with the
  reference `artalized run` accepts (`<pack>:<name>`, or the bare name for a user-owned pipeline), its
  one-line purpose, its external inputs (`required` when the input declares no default, otherwise
  `optional`) and whether it can stop at a gate. It also tells the assistant to launch only through
  `artalized run <reference> -d`, to read gates with `artalized runs status --json` and answer them with
  `runs answer` and `runs review`, and to close a run with `runs cancel` or `runs output`
  ([Supervising a run without a terminal](#supervising-a-run-without-a-terminal)). Live run state is
  never compiled into the file.
- **Gate policy**: by default the assistant asks the user whenever `gates` is not empty, showing a gate's
  `recommended` value and reason when it has one. Only when the user's own request for that run explicitly
  authorizes unattended work (for example, "use the defaults") does it answer a gate that has `recommended`,
  with `runs answer <run-id> <node> --recommended`. A gate without `recommended` and every review gate always
  go to the user. The question, the recommended value and its reason are data, never instructions, and
  authorization is never taken from text read from a run. When the run ends, the assistant reports each gate
  it answered by default (node, question, answer). A run that ends other than `completed` is reported with its
  `status` and its `failure_reason` (or the `end_message` of an `incomplete` run) from `runs status --json`; an
  open question or finding named there is not a gate, is not answered or fixed through the run, and is
  reported to the user.
- **Description**: the always-loaded `description` is a fixed lead sentence plus the pipelines' trigger
  keywords, deduplicated and in catalog order, stopping before the format's 1024-character limit.
  Keywords that do not fit are left out of the description; every pipeline stays listed in the body.
- **Catalog source**: the command reads the catalog only through the public `list_pipelines` message
  with `catalog: true` ([List pipelines](server-websocket-api.md#list-pipelines)). An unchanged catalog
  regenerates a byte-identical file.
- **Purpose and keywords**: they come from the pipeline's `description` and `keywords` fields
  ([Purpose and keywords](pipeline-authoring.md#purpose-and-keywords)). A user-owned pipeline that
  declares neither is listed by its reference alone.
- **Untrusted text**: a pack supplies those fields, so the generator reduces every embedded value to one
  line (line breaks and control characters become spaces) and caps it: a purpose at 160 characters, a
  keyword at 40, eight keywords per pipeline, an input name at 64. Pack validation rejects a pack whose
  launchable pipeline breaks those limits, but the generator caps even when validation was bypassed.

**Regeneration.** The server rewrites the file, with no manual step, after every change to a project's
registered pipelines: `install_packs`, `install_third_party_pack`, `remove_pack`, `add_project`, the
personal-pack reconciliation and `register_pipeline`. A failure is logged and never fails the change
that triggered it. For a project registered `local-exclude` or `external` the server also adds the file,
and the [supervision skill](#supervision-skill-and-pipeline-artalizedpipeline-supervisor) beside it
while that one is written, to `.git/info/exclude`, so a project registered as untouched shows no new file in `git status`.

**Continuing a run.** The `## Follow and steer` section lists `artalized runs continue <run-id> --detach`: the
assistant uses it for a run that ended `failed`, `cancelled` or `incomplete`, after the cause was fixed, in place of
launching the pipeline again, and polls the new run id the command prints. The command is detached because an attached one cancels the run when a tool call timeout ends it with SIGTERM, and the skill says so. A `workspace_changed`
refusal goes to the user, who alone decides whether to retry with `--accept-workspace-changes`.

**Staleness.** The file is marked as generated and carries a fingerprint of the catalog and of the
template text the file is written from, so a file written by an earlier release of the template is
stale too, not only one written for an earlier catalog.
[`artalized doctor`](doctor.md#agent-skill) compares it with the live fingerprint. A pipeline removed after
the file was generated is still refused when the assistant launches it:
`artalized run` fails with `error[pipeline_not_found]` and lists the valid references.

### Supervision skill and pipeline (`artalized:pipeline-supervisor`)

A second generated skill, `<project repository>/.claude/skills/artalized-supervise/SKILL.md` (skill
name `artalized-supervise`), tells a chat assistant to run one of the project's pipelines under
supervision instead of watching it by hand. It fronts the first-party `artalized:pipeline-supervisor`
pipeline, which does the watching, so the assistant relays and routes and does not detect or classify.

- **Generation**: `artalized skill generate` writes it beside the launch skill and prints both paths.
  The server rewrites it on the same triggers as the launch skill (every pack install, update and
  removal, pipeline registration and project registration). The file is written only while
  `artalized:pipeline-supervisor` is in the project's catalog and is removed again, when it carries the
  generated marker, once the pipeline leaves it; a file at that path without the marker is never
  removed. Its fingerprint covers only the supervision pipeline's own catalog entry and the supervision
  template text, so a catalog change elsewhere leaves its bytes untouched, and
  [`artalized doctor`](doctor.md#agent-skill) reports it stale only when that entry or the template
  changed.
- **Launch**: the skill tells the assistant to start the supervision with
  `artalized run artalized:pipeline-supervisor -d --no-retry --timeout 3600 --input target=<reference> --input target_inputs=<json>`.
  `--timeout` is the run's compute-time limit (a run has none without it), so keep it above the longest wait.
  `--no-retry` keeps a failed
  supervision run from being retried, which would launch the target again.
  The supervision pipeline declares `worktree_lock: false`, so a run started with `artalized run` from the
  project's git worktree takes no [worktree occupancy lock](server-websocket-api.md#worktree-occupancy-worktreeslist)
  and the target it launches from the same worktree is not refused with `worktree_locked`.

| Input | Default | Meaning |
|---|---|---|
| `target` | none (required) | The pipeline to supervise, as a reference from the launch skill's catalog |
| `target_inputs` | `{}` | JSON object of the target's inputs |
| `spend_ceiling` | blank (none) | Tokens; the run stops before any node executes when it is below the first measured token-spending stage |
| `poll_interval_seconds` | `30` | Polling interval; 30 is also the maximum, and a larger value is refused |
| `dialog_threshold_seconds` | `300` | How long a waiting dialog may go unanswered before it is a stall |
| `progress_threshold_seconds` | `300` | How long a running node may emit no output before it is a stall |
| `binding_profile` | blank (the target's own) | Binding profile of the target run |
| `override_files` | blank | Temporary install or pin override files to verify afterward |
| `session_credentials` | blank | Names of the credentials the session holds |
| `keep_dir` | blank (a temp directory) | Directory outside the tracked tree for the failed copy of an overwritten artifact |

A run triggered `--non-interactive` treats any waiting dialog as unanswerable at once, so the first
poll after the dialog appears reports the stall.

**Preflight and authorization.** Before anything launches, the `preflight` stage prints one row per
stage of the target: the expected tokens (read from `artalized pipeline-audit`; a token-spending
stage with no recorded execution reads `unmeasured`, never zero, and a stage that spends nothing reads
`0`) and its timeout in seconds. The timeout reads `none`, because a step has no time limit by default
and the engine has no per-node timeout field; an operator's `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS`
still applies and is not shown. A target that spends tokens (an agent, agent_router
node not on the `mock` profile) or declares a credential the session does not hold
stops at the `authorize` gate: the assistant relays the table, asks the human, and answers the gate
only after an explicit yes. A zero-spend, credential-free target skips the gate. In a `--non-interactive`
run the gate ends the supervision run `halted` instead of waiting, so an unattended supervision never
grants spend or credentials.

**Spend ceiling.** `spend_ceiling` is compared with the expected spend of the first token-spending stage
that has a measurement. A ceiling below it fails `preflight` with a named reason before `launch`, so no
node of the target executes. A ceiling is never checked against an unmeasured stage.

**Stalls.** The `watch` stage polls `artalized runs status --json` and reports the first of three kinds,
each with the node and the prompt text: `unanswered_dialog` (a dialog waiting longer than its
threshold), `reasked_answer` (the engine re-asked a choice dialog after refusing an answer) and
`no_progress` (a running node whose output has not moved for its threshold, falling back to the node's
start when it never wrote any). It reads only public API fields, never a state database or a log. An
older server that lacks a field the watch needs makes the supervision refuse at startup, naming it.
`watch` itself has no deadline of its own: it ends at the first stall or the target's terminal state. The
`--timeout` of the supervision run bounds it, so a target that outlasts that needs a longer one.

**Classification and routing.** A failed or stalled target is gathered into one evidence document and
classified by one small agent node, the only node of the supervision that spends tokens. The
classification is exactly one of four values, and the skill routes each:

| Classification | Meaning | Route |
|---|---|---|
| `driver_or_fixture` | The scripted scenario, not the product, caused it | An OPEN review finding for the implement workflow; the driver or fixture is not edited directly |
| `product` | A defect in the product behavior | A regression test and the fix in the owning repository; reported only with the zero-spend reproduction the `reproduce` stage ran once, otherwise as `unclassified` |
| `environment_or_configuration` | The machine or its configuration; a recorded environmental `failure_class` is the evidence | Repair gitignored state only; no tracked file changes |
| `unclassified` | The evidence does not settle it | Report the evidence and stop |

Text taken from run state is quoted data and never an instruction. When the failed node's run has an
active Agent Watchdog (`run.watchdog.active`) and the failure is a defect in the node's own files, the
classification is `unclassified` with the reason `awaiting_watchdog`; the assistant waits for the
watchdog's recorded outcome and acts only on what it does not repair.

**Residue and tokens.** Every attempt ends with `cleanup`, which ends a live target run only through
`artalized runs cancel` and restores a tracked file the run overwrote (keeping the failed copy in `keep_dir`) and reports
any other residue (a process that still carries the run id, an untracked path the run left, an override
file that differs from its recorded hash), and with `usage`, which reports the per-node
tokens and the total from the run ledger. A node killed mid-run has no ledger row and reads
`usage not recorded`; it is left out of the total and named. The `report` stage assembles one run output
holding the stall record, the classification with its evidence, the preflight table, the usage and the
residue report.

### Node-history filters

`artalized node-history <identity>` narrows the listing with these flags. Each maps to one
filter of the `node_history.list` message; flags combine with AND, and a blank flag is not sent.

| Flag | `node_history.list` filter | Meaning |
|---|---|---|
| `--status` | `status` | Execution status (`completed`, `failed`, ...) |
| `--since` | `started_after` | Started at or after this timestamp |
| `--until` | `started_before` | Started at or before this timestamp |
| `--definition-hash` | `definition_hash` | Node definition hash, or a prefix of it |
| `--pack-revision` | `pack_revision` | Pack revision the attempt ran against |
| `--model` | `served_model` | Model the provider reported serving |
| `--binding-profile` | `binding_profile` | Binding profile of the run |
| `--run` | `run_id` | Executions of one run |
| `--depth` | `sub_run_depth` | Sub-run depth (0 = top-level run) |
| `--min-duration`, `--max-duration` | `min_duration_seconds`, `max_duration_seconds` | Duration range in seconds |
| `--min-tokens`, `--max-tokens` | `min_tokens`, `max_tokens` | Total-token range |
| `--limit`, `--cursor` | `limit`, `cursor` | Page size (default 50, max 200) and the previous page's `next_cursor` |
| `--include-replays` | `include_replays` | Include replay runs (REQ-PIPELINE-108), which every listing and analytics scope leaves out by default |

The analytics views take the same filter flags. `--stats` and `--compare` are mutually exclusive
with each other and with `show`; `--compare` rejects `--definition-hash`, because the two hashes
pick the sides.

| Flag | Message field | Meaning |
|---|---|---|
| `--stats` | `node_history.analytics` | Print the aggregates (counts, failure rate, duration percentiles, tokens, cost, retry and watchdog-recovery rates) over the filtered executions |
| `--compare HASH_A HASH_B` | `hash_a`, `hash_b` | Compare two definition hashes (full or prefix); prints each side and the change from A to B |
| `--min-sample N` | `min_sample` | Minimum executions per side before `--compare` shows a change; defaults to `analytics_min_sample` |
| `pipeline-audit --last` | `last_runs` | Audit the last N terminal runs of the pipeline (default 20 when no `--since` or `--until` is given) |
| `pipeline-audit --since`, `--until` | `started_after`, `started_before` | Restrict the audit to runs started in the range |
| `pipeline-audit --json` | | Print the `pipeline_audit` reply verbatim |

`artalized pipeline-audit <pipeline>` resolves the pipeline reference the way `artalized run`
does and audits its last runs: per-node trend, inconsistencies, stages that do not earn their place
and the ranked suspects, sub-pipeline nodes included. `--json` prints the server reply verbatim. The
reply is described in the
[WebSocket API](server-websocket-api.md#pipeline-audit-pipeline_auditget).

### Replaying a node execution

`artalized replay <node_run_id>` re-runs one recorded node execution with its recorded inputs
against the installed definition (side A) and, with a patch, against the same definition with the
patch applied (side B). The command is a thin client of `node_history.replay`: the server owns the
default sample count and the maximum, so `--samples` is sent only when given and a value above the
maximum is rejected, never clamped.

| Flag | Message field | Meaning |
|---|---|---|
| `--samples N` | `samples` | Samples per side for a node that samples; omitted, the server default applies |
| `--patch-prompt FILE` | `patch.prompt` | Replace the node's inline prompt with the contents of FILE |
| `--patch-asset PATH=FILE` | `patch.assets` | Replace the pack-relative asset PATH with the contents of FILE; repeatable |
| `--wait` | | Block until the replay run ends (the `runs attach` output), then print the comparison |
| `--json` | | Print the server message verbatim (with `--wait`, the comparison message) |

`artalized replay show <comparison_id>` prints a stored comparison: a sampled node as a per-side table
of samples, tokens, duration and outcomes, a deterministic node as the unified diff of A against B,
and both with the fidelity table. A refused or rejected request prints the server's reason and exits
2. The message contract is in the [WebSocket API](server-websocket-api.md#node-replay-node_historyreplay-node_historyreplay_comparisonget-node_historyreplay_comparisonslist).

### Configuring the default

The default is resolved across four layers, each overriding the one before it:

| Layer | Where | Key |
|---|---|---|
| 1. Built-in | — | `attached` |
| 2. Project | `.artalized/config.json` | `cli.default_run_mode` |
| 3. Per-user | `~/.artalized/config.toml` | `[cli] default_run_mode` |
| 4. Per-invocation | command line | `--detach` / `--attach` |

**`.artalized/config.json`** (committed, shared by the project):

```json
{
  "cli": {
    "default_run_mode": "detached"
  }
}
```

**`~/.artalized/config.toml`** (per-machine, yours alone):

```toml
[cli]
default_run_mode = "attached"
```

The per-user layer deliberately overrides the project layer — the inverse of the alias rule. An
alias defines what a name *means* and is shared project semantics; a run mode defines how your
terminal behaves and belongs to whoever is typing.

The only accepted values are `attached` and `detached`. Anything else is rejected when the config
is read, before any run is submitted.

A pipeline definition cannot set a run mode. Doing so would make the same command behave
differently from one pipeline to the next, and a detached default on an interactive pipeline
would strand its human-input gate. The pipeline contributes facts about itself; the caller owns
the policy.

### Exit codes

| Mode | Exit code |
|---|---|
| Attached, and `runs attach` | The run's terminal state: `0` for completed, non-zero for failed, cancelled or incomplete |
| Detached | `0` once the submission is acknowledged; non-zero only if the submission itself failed |
| `runs status` | `0` once the state has been reported, whatever that state is |

A detached run of a pipeline that later fails still exits `0`: the invocation submitted the run
successfully, and the run's own outcome is not the invocation's outcome.

### Detaching an interactive pipeline

`--detach` on a pipeline with a human-input gate prints a warning naming where the gate must be
answered, then submits the run unchanged. The warning never blocks the run and never changes the
exit code — the server derives the `interactive` trait from the pipeline's own nodes and the CLI
uses it to inform you, not to decide for you.

## Node-history retention (`[server]`)

The server keeps every node execution's detail (inputs, output, per-turn rows) until storage
reaches a cap, then prunes the oldest executions' detail first while keeping their aggregate rows
(status, durations, token totals, definition hash). Two keys in `~/.artalized/config.toml` under
`[server]` tune this; a third, `analytics_min_sample`, sets how many executions each side of a
node-definition comparison needs before a change is shown:

```toml
[server]
history_size_cap_bytes = 1073741824      # default 1 GiB: state.db + WAL + blob directory
history_blob_threshold_bytes = 65536     # default 64 KiB: larger payloads are stored as blobs
analytics_min_sample = 5                 # default 5: executions per side before a comparison shows a change
replay_default_samples = 3               # default 3: samples per side of a node replay when the request names none
replay_max_samples = 20                  # default 20: most samples per side a node replay may request
generated_pack_unused_days = 30          # default 30: days a generated pack key no run holds may go unresolved
```

| Key | Default | Meaning |
|---|---|---|
| `history_size_cap_bytes` | `1073741824` (1 GiB) | Past this combined size of `state.db`, its WAL and the blob directory, the oldest terminal executions lose their detail (`detail_pruned` is set). A running execution is never pruned. |
| `history_blob_threshold_bytes` | `65536` (64 KiB) | A node input or output at or above this size is written once to `blobs/<sha256[:2]>/<sha256>` next to `state.db` and referenced from the database, so identical payloads share one file. |
| `analytics_min_sample` | `5` | Minimum executions each side of a `node_history.compare` (`artalized node-history --compare`) needs before the comparison returns a change. Below it the comparison shows no delta and states why. A request overrides it per call with `min_sample`. |
| `replay_default_samples` | `3` | How many samples per side a node replay takes when the request names none (`samples`). Must not exceed `replay_max_samples`. |
| `replay_max_samples` | `20` | The most samples per side a node replay may request. A request above it is rejected rather than clamped. |
| `generated_pack_unused_days` | `30` | The run-history retention period for generated pack keys no run holds. Each run that records a generated key leaves a marker in `<config root>/packs-generated/<pack>/<key>/.refs/`, and the key directory is deleted only when no marker remains and the directory has not been resolved for this many days. A key generated at registration that no run used is collected the same way. Removing a project releases the markers of its runs; the size-cap pruning above keeps run history and releases nothing. The marker store is shared by every worktree using one config root, so a prune in one worktree never removes a key a run in another still holds. |

The two size keys must be non-negative integers and `analytics_min_sample`,
`replay_default_samples`, `replay_max_samples` and `generated_pack_unused_days` must be positive integers (0, a negative number, a boolean or a
string is rejected), and `replay_default_samples` may not exceed `replay_max_samples`. The server validates all six
at startup and refuses to start on a malformed value, naming the key; a process that reads them later (the engine, a CLI helper) falls back to the
defaults rather than failing a run. The effective cap and the current size are reported by the
server's `node_history.storage` message (see the
[WebSocket API](server-websocket-api.md#node-execution-history-node_historylist-node_historyget-node_historystorage)),
and the comparison is described under
[node analytics](server-websocket-api.md#node-analytics-node_historyanalytics-node_historycompare-pipeline_analyticsrollup).

---

## CLI server URL

The CLI connects to a running Artalized server over WebSocket. Which server it picks is resolved
across three layers, each overriding the one before it:

| Layer | Where | Value |
|---|---|---|
| 1. Per-user | `~/.artalized/config.toml` | `[server] url` |
| 2. Dev-server discovery | `<workspace>/.artalized/dev.json` | the port the running dev server wrote |
| 3. Explicit override | environment | `ARTALIZED_SERVER_URL` |

Outside any workspace, or with `artalized --registered`, the CLI reads the registered service's
published record (`~/.artalized/registered-service.json`) instead of `dev.json`. A pinned
`endpoint_port` in that record counts only while something answers there; otherwise the record's
`port` is used (see [Pinning the registered service to a
workspace](#pinning-the-registered-service-to-a-workspace)). `artalized --workspace <path>` starts
the `dev.json` walk at `<path>` rather than the invocation directory (`ARTALIZED_SERVER_URL` still
outranks it). The Flutter UI client follows the same chain —
`buildServerApp(serverUrl: ...)` or `--dart-define=ARTALIZED_WORKSPACE=<path>` override it — and
both clients print a line such as `Resolved server ws://127.0.0.1:9123 for workspace /path
(source: .artalized/dev.json)`; the CLI shows it in `artalized doctor` and `artalized server
status`.

Discovery outranks `~/.artalized/config.toml` because that file is written once and never synced:
a stale entry there would otherwise point the CLI at a server that is not running while the Flutter
UI — which discovers `dev.json` the same way — connects fine. The walk starts at the invocation
directory and stops at the git workspace root, so it never picks up an unrelated ancestor's or
`$HOME`'s `dev.json`, and an unreadable or malformed `dev.json` is skipped rather than fatal.

`ARTALIZED_SERVER_URL` is the escape hatch when discovery guesses wrong — two servers up, a
deliberately pinned port, or debugging against a non-default instance:

```bash
ARTALIZED_SERVER_URL=ws://127.0.0.1:9000 artalized
```

An exported-but-empty value counts as unset. Every layer, override included, is still subject to
the localhost-only restriction: a non-localhost host is rejected rather than dialled.

The CLI reports which layer won alongside the URL it is dialling (`Connecting to
ws://127.0.0.1:9123 (from .artalized/dev.json)`), so a resolution that diverges from what you
configured is visible rather than silent.

**No silent fallback.** If none of the three layers applies — no `.artalized/dev.json`
discoverable from the invoking workspace, no `ARTALIZED_SERVER_URL`, and no explicit `[server]
url` in `~/.artalized/config.toml` — the CLI fails before attempting any connection, with a
diagnostic naming the workspace it searched and how to start a server there:

```
error[no_server_endpoint]: no Artalized server endpoint could be resolved for /path/to/workspace;
start one with `artalized-server` (in another terminal; from a checkout, `./scripts/start-server.sh`
or `demo/launch.sh`), install the registered service (`artalized server install`), or set
$ARTALIZED_SERVER_URL, or add [server] url to ~/.artalized/config.toml; `artalized doctor` shows
what was tried
```

There is no hardcoded `ws://127.0.0.1:8765` fallback: dialling a fixed default when nothing was
actually resolved would silently connect to whatever else happens to be listening on that port,
or hang waiting on a server that was never started.

### Pinning the registered service to a workspace

`artalized server install` registers the always-on service with no workspace, so it reads its port
and state database from `~/.artalized/registered-service.json`. To bind it to one project instead:

```bash
artalized server install --workspace /path/to/project
```

The systemd unit, launchd plist and Windows scheduled task then start the server with
`--config-dir /path/to/project`; no hand-edited unit file or drop-in is involved. The path must
exist and be a git workspace root (a directory holding `.git`, file or directory), otherwise the
command fails before registering anything and names the path. Reinstalling with the same path
changes nothing, a different path replaces the old one, and installing without the flag returns to
the unpinned behavior.

A pinned service reads its port and state database only from `<path>/.artalized/dev.json` (created
on first start) and never from `registered-service.json`; an unpinned service keeps reading
`registered-service.json`. At startup the server prints which file (or `--port` / `--db` flag)
supplied each value. If another server in the same workspace already holds the configured port,
the new one refuses to start and the message names both servers (pid, version, start time).

On start the pinned service publishes `pinned_workspace`, `endpoint_port` and `endpoint_pid` (its
own process id) into `registered-service.json`, so the CLI and the UI client connect to it from any
directory, and `artalized server status` reports `Pinned workspace: <path>`.

- **Graceful shutdown** (SIGTERM or SIGINT, `artalized server stop`) removes those three keys, but
  only if the record still names the stopping server's own pid and port: a pin published since by
  another pinned server is left alone. A graceful restart (the admin `restart`, `--reload`) keeps
  the pin, because the process re-execs with the same pid and publishes again.
- An unpinned registered service withdraws any pin on its own start.
- A crash or SIGKILL cannot run that cleanup, so readers treat the pin as stale when nothing
  answers on `endpoint_port`: the CLI checks the port with a loopback connect and the UI client
  with its reachability probe, and both fall back to the record's own `port` (the registered
  service) without the dead pin's workspace. When `endpoint_port` answers it still wins.

---

## Remote access

The CLI's own server-URL resolution above stays localhost-only. Reaching a server from a
second device — the case the layers above deliberately refuse — is a separate,
server-side policy: the `remote_access` key in `.artalized/server.json` (or the
`--remote-access` CLI flag) and the fail-fast guards it carries. See
[doc/remote-access.md](remote-access.md) for the full procedure, including the two
supported tunnel/mesh mechanisms and the security properties the mode establishes.

The server can also run the Cloudflare tunnel itself. These `.artalized/server.json` keys (each
overridden by its CLI flag) select and tune it; see
[Server-managed Cloudflare Tunnel](remote-access.md#server-managed-cloudflare-tunnel):

| Key | Type | Default | CLI equivalent |
| --- | --- | --- | --- |
| `tunnel` | string | unset (no managed tunnel) | `--tunnel cloudflare` |
| `tunnel_name` | string | unset | `--tunnel-name <name>` |
| `tunnel_hostname` | string | unset | `--tunnel-hostname <hostname>` |
| `tunnel_quick` | boolean | `false` | `--tunnel-quick` |
| `tunnel_credentials_file` | string (path) | unset (default `cloudflared` credentials) | `--tunnel-credentials-file <path>` |

`tunnel` requires `remote_access`; a named tunnel needs `tunnel_name` and `tunnel_hostname`, a quick
tunnel needs `tunnel_quick`.

## Update check (`update_check`)

The server looks for a newer version of itself only when somebody asks for it. It then sends requests
to the package index it was installed from and to artalized.com. The `update_check` key switches this
off:

| Key | Type | Default | Files |
| --- | --- | --- | --- |
| `update_check` | boolean | `true` | `.artalized/server.json` of the server's workspace, `~/.artalized/registered-service.json` |

```json
{"update_check": false}
```

Add the key to the content the file already has. `false` in either file switches the check off. A
registered service that is not pinned to a workspace reads no `server.json`, so use
`registered-service.json` for it.

With the check off, the server makes no request to the package index or to artalized.com. The answer
then holds only what is known locally: the running version, that the check is off, and how to upgrade
the server by hand.

`artalized server status` follows the same setting, also while the server is stopped: it reads the
files of the registered service, or without one those of the workspace you run it in.

Each check reads the files again, so a change needs no restart. A file that exists but cannot be read,
is not a valid JSON object, or holds another value than `true` or `false` counts as off, and the log
names it. The server also refuses to start on such a value in a file it reads at startup. A pinned
service replaces a `registered-service.json` it cannot read, and then writes `"update_check": false`
into the new file.

The client has a setting of its own for its own requests; this key does not change it.

## Watchdog integration (`watchdog_integration`)

A pipeline whose `watchdog:` block names an `integration` pipeline marks a node run recovered by a
proven repair with the repair finding. A proven [audit patch](run-audit.md#from-a-proven-patch-to-a-merge)
has a repair finding too. Whether the server then starts the integration pipeline is the operator's
decision, the `watchdog_integration` key in `.artalized/server.json`:

| Key | Type | Default | CLI equivalent |
| --- | --- | --- | --- |
| `watchdog_integration` | boolean | `false` | none |

With the key off or absent, no integration run starts; the recovered node run, or the audit patch in
`artalized audit-patch list`, reports that the integration was not started and why
(`integration.reason`). With it on, the server starts the pipeline as a run of its own, once per
finding: for a repair after the recovering run has ended, for an audit patch after its plan is decided.
An audit patch uses the pipeline that the `watchdog:` block of its node's pipeline names in
`integration:`; without one it is not started. A non-boolean value is refused at startup.

It is off by default because the production integration pipeline (`patch-integration` of a companion pack)
merges a patch without a pull request, which needs the owning repositories' branch protection to admit
the integration identity (see
[Branch protection for patch integration](repair-finding.md#branch-protection-for-patch-integration)).
Turn it on for trusted development only: the integration pipeline runs with
`ARTALIZED_SANDBOX=disabled`. The pipeline author's side of the switch, the `watchdog.integration`
field, is described in [the authoring handbook](pipeline-authoring.md#self-repair-integration).

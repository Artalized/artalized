# Artifact Reference

This document is the authoritative reference for every artifact type in Artalized: where it is
defined (Artalized repo or target project), where it ends up after deploy, and what survives a
redeploy. Keep this file current whenever deploy logic or path conventions change.

---

## Artifact types

| Artifact | What it is |
|----------|-----------|
| **Pipeline YAML** | DAG structure — nodes, edges, HITL gates, variables, binding profile default |
| **Binding YAML** | Maps each node contract to a workflow implementation; selects the AI tool for the run. Optional — a contract with no entry resolves to the pipeline's own pack |
| **Contract JSON** | Metadata describing a contract's input/output slots and available MCP tools |
| **Mock workflow YAML** | Scripted deterministic workflow for CI/demo runs via `artalized-mock-agent` |
| **Real workflow** | LLM instruction file executed by the AI tool (e.g. Claude's `.md` workflow files) |
| **Prefab node** | Reusable execution blueprint (type, model hint, context strategy) referenced by pipeline nodes |
| **Script** | Deterministic executable invoked by `script` nodes |
| **Manifest JSON** | Pack identity, the pack's own version, the range of platform versions it supports, and the pack's default AI tool |

---

## Source locations (Artalized repo)

All pack-owned artifacts live under `packs/<pack>/`:

```
packs/<pack>/
├── manifest.json                                       pack identity + version + supported platform range
├── pipelines/
│   ├── <pipeline>.yaml                                 pipeline DAG
│   └── <pipeline>.context.md                          optional context injected at first LLM call
├── contracts/
│   └── <contract>.json                                 contract metadata
├── bindings/                                           optional — only where the mapping is not the identity
│   ├── <pipeline>.default.binding.yaml                 production wiring (overwritten on redeploy)
│   └── <pipeline>.mock.binding.yaml                    mock wiring (overwritten on redeploy)
├── mock-workflows/
│   └── <workflow>.yaml                                 scripted mock behaviour
├── nodes/
│   ├── <node>.yaml                                     flat prefab node definition
│   └── <node>/                                        bundle form (node + siblings)
│       ├── node.yaml
│       ├── contract.json
│       └── scripts/
└── scripts/
    └── <file>                                          scripts referenced by pipeline nodes
```

Real workflows are **not** in this repo. They ship with the AI tool or framework (a framework that
ships `.claude/workflows/implement.md` into, for example, the target project's Claude directory).

---

## Deployed locations (target project)

After `artalized-engine deploy <pack>` the target workspace looks like:

```
<workspace>/
└── .artalized/
    ├── packs/<pack>/                                 pack-owned namespace — purged and rebuilt on every deploy
    │   ├── manifest.json
    │   ├── pipelines/
    │   │   ├── <pipeline>.yaml
    │   │   └── <pipeline>.context.md
    │   ├── nodes/
    │   │   └── <node>/
    │   │       ├── node.yaml
    │   │       └── contract.json
    │   ├── contracts/                                 the pack's own contracts (REQ-PLATFORM-046)
    │   │   └── <contract>.json                        resolved as `<pack>:<contract>`; never copied elsewhere
    │   ├── mock-workflows/                             the pack's own mock workflows
    │   │   └── <workflow>.yaml
    │   ├── bindings/                                   the pack's own binding profiles
    │   │   ├── <pipeline>.default.binding.yaml
    │   │   └── <pipeline>.mock.binding.yaml
    │   └── scripts/
    │       └── <file>
    │
    ├── contracts/                                      flat operator-override layer — not written by deploy
    │   └── <contract>.json                             overrides the pack-shipped file of that name for every pack
    │
    ├── mock-workflows/                                 flat operator-override layer — not written by deploy
    │   └── <workflow>.yaml                             overrides the pack-shipped file of that name for every pack
    │
    ├── bindings/                                       flat operator-override layer — not written by deploy
    │   └── <pipeline>.<custom>.binding.yaml            user-authored; overrides the pack-shipped file of that name
    │
    ├── pipelines/                                      user-authored pipelines — never touched by deploy
    │   └── <pipeline>.yaml
    │
    └── nodes/                                          user-authored prefab nodes — never touched by deploy
        └── <node>/
```

A contract, mock workflow or binding profile resolves through **one pack-scoped
namespace per pack** (REQ-PLATFORM-046), exactly like `nodes/`, `pipelines/` and
`scripts/` above: `contract: <pack>:<name>` (or a binding `resolve:` key of the
same shape) addresses the named pack's own copy directly, so two packs shipping
`contracts/review.json` install and resolve side by side with nothing to
collide. An **unqualified** `contract: <name>` resolves implicitly against the
declaring pipeline's own pack — a single-pack pipeline needs no edit. The flat
`.artalized/contracts/`, `.artalized/mock-workflows/` and `.artalized/bindings/`
directories are never written by an install; a file an operator places there by
bare filename is the one deliberate way a workspace-level file overrides the
pack-shipped artifact of that name, for every pack that ships one. No ownership
record is kept anywhere, and two packs shipping the same filename in their own
namespaces are never refused at install.

---

## Pack manifest: declaring platform compatibility

Every pack ships a `manifest.json` declaring its identity, its own version, the platform versions it
supports, and the AI tool its pipelines run on:

```json
{
  "name": "my-pack",
  "version": "1.0.0",
  "supported_artalized_version": ">=0.1.0, <1.0.0",
  "ai_tool": "claude"
}
```

Copy `packs/_templates/manifest.json` as the starting point.

`ai_tool` is the pack-level executable declaration. A binding file's own `ai_tool` wins when it
declares one; the manifest is the fallback in the two remaining cases: a pipeline that ships no
binding profile at all (see "When a pipeline ships no binding" below), and a binding profile that
exists only to carry some other value (e.g. `streaming`) and simply omits `ai_tool` — a binding
declares only what it changes, so it never has to restate an executable the manifest already
names. A pack whose pipelines each ship a binding that declares its own `ai_tool` can omit the
manifest field; any pipeline that could fall through to the manifest — no binding at all, or one
silent about `ai_tool` — needs it declared there, or that pipeline is refused at startup. A
pipeline living outside any pack has no manifest to fall back to, so its binding must always
declare `ai_tool` explicitly.

### `version`: which revision of the pack this is

`version` is the pack's own release number, not a range: a single
`MAJOR[.MINOR[.PATCH]]` string, optionally carrying a pre-release or build suffix that takes no part
in ordering. It answers "which revision am I", which a range cannot, so the comparator grammar
described below applies to `supported_artalized_version` alone — `>=1.0.0` is refused as a `version`.

It is **mandatory for any pack installed from an `origin` or `git` declaration**, and an install
that finds it missing is refused before anything is written. A pack shipping with the platform
resolves from the platform rather than being installed, so nothing forces the field on it, but every
pack the platform ships declares one anyway and every listing reports it.

The version is what an operator reads and what an upgrade report is phrased in. It never decides
what gets installed: see "Upgrades: the digest decides, the version explains" below.

### The rule

`supported_artalized_version` declares a **range**, not an exact version. It holds one or more
comma-separated comparator terms, and the install is accepted only when **every** term holds:

| Term | Meaning |
|------|---------|
| `>=0.2.0` | the platform is 0.2.0 or later |
| `>0.2.0` | the platform is past 0.2.0 — 0.2.1 and later |
| `<1.0.0` | the platform is below 1.0.0 |
| `<=0.5.0` | the platform is 0.5.0 or below |
| `0.2.0` | a bare version is read as `>=0.2.0` |

Those five forms are the whole comparator grammar. A term starting with anything else — `^0.1.0`,
`~0.1.0`, `==0.1.0` — is refused at install. Caret and tilde in particular are not supported even
though npm, Cargo and Composer make them the reflex: `^0.1.0` would mean `>=0.1.0, <0.2.0`, the
single-minor pin this field deliberately is not. Write the bounds you mean explicitly.

Three rules follow from that:

- **Bounds compare as full `major.minor.patch` versions.** Every component you write is enforced,
  so `>=0.1.5` refuses a platform running 0.1.0 — the floor you set for a fix you depend on
  actually holds. An omitted component reads as 0 (`0.1` is `0.1.0`), and a pre-release suffix
  (`0.2.0-rc1`) is ignored for ordering. A platform release candidate, which reports itself as
  `0.2.0rc1`, is compared as 0.2.0. The same precision applies to upper bounds: `<=0.5.0`
  admits 0.5.0 and refuses 0.5.9, so express "all of 0.5" as `<0.6.0` rather than `<=0.5.0`.
- **A version is `MAJOR[.MINOR[.PATCH]]` with bare-integer components.** The grammar fails closed —
  see the accepted forms below.
- **Omitting the field supports every platform version.** Absence is not an error; it is the widest
  possible declaration. A declaration that cannot be parsed *is* an error, and the pack is refused
  at install rather than silently accepted.

The version a comparator names accepts one to three dotted components, each a bare integer, plus an
optional pre-release or build suffix. Anything else is refused rather than reinterpreted under a
rule you never wrote:

| Version | Accepted | Why |
|---------|----------|-----|
| `0.1.0`, `0.1`, `1` | yes | one to three bare-integer components; an omitted component reads as 0, so `>=1` is `>=1.0.0` |
| `0.2.0-rc1`, `0.2.0+build.7` | yes | a pre-release or build suffix is permitted, and ignored for ordering |
| `v0.1.0` | no | a `v` prefix is not part of the version |
| `0.1.0.9` | no | a fourth component — write the three-component version you mean |
| `0.2x.0` | no | a component that is not a bare integer |
| `0..1` | no | an empty component |

So `^0.1.0`, `>=v0.1.0` and `>=0.1.0.9` are all refused at install; write `>=0.1.0` (adding the
upper bound you mean, if any).

A refusal stops the install command with a non-zero exit, and the refused pack is never written.
Packs installed earlier in the same invocation stay in the workspace — the install is not rolled
back — so a workspace left by a failed install is partially populated. Fix the manifest and re-run
the same install command; re-installing an already-present pack is safe.

A platform version outside the range is refused at install, naming the pack, the range it declared
and the version actually running:

```text
Pack 'my-pack' supports Artalized >=0.2.0, <1.0.0; running 0.1.0
```

### `requires`: the platform features a pack needs

A pack manifest, and the `generator` block of an extension manifest, can declare the platform
features it needs. Versions cannot tell snapshots of one platform line apart, so a pack names the
capability itself:

```json
"requires": ["edge_input.required"]
```

- The platform's feature list is the `x-artalized-features` list in `pipeline.schema.json`, exposed
  as `artalized_pipeline.authoring.platform_features()`. Each feature names a schema capability a
  pack can depend on; a test fails when a schema property carries an `x-artalized-feature`
  annotation with no entry in the list. The list currently holds `decision_form.pictures` (the
  `pictures` key of a decision form), `edge_input.required` (the
  `required: true` flag on an edge input) and `node.group` (a node's `group` and the pipeline's
  `groups` block).
- A pack whose features the platform all supports installs and generates normally.
- Installing a pack, or running a pack generator, whose `requires` names a feature the platform
  lacks is refused before any file is written or pipeline generated. One message names every
  missing feature and says to reinstall the platform tools from a newer checkout and restart the
  server. A feature name the platform has never listed counts as missing.
- A generated pack already published under its content key is served from the cache, so the
  generation refusal fires only when the generator would run.
- `artalized doctor` prints one PASS or FAIL line for each installed pack that declares `requires`.
  The FAIL text is the refusal message, from the same function, and the check needs no running
  server.

### `supported_build_identity`: the framework build a pack's pipelines accept

A pack whose pipelines are generated from another tool's deployment can declare the build range of that tool it works with:

```json
"supported_build_identity": {
  "range": ">=0.31.0, <0.33.0",
  "remedy": "Deploy the framework again at a build the pack's declared range accepts."
}
```

- `range` is required and uses the same comparator grammar as `supported_artalized_version`. Only
  the release part of the deployed build is compared, so `v0.31.0-abc1234` and `v0.31.0-def5678`
  are the same build for the range; a project deployed at another build of the same line starts.
- `remedy` is optional text a pack consumer can act on. When it is absent the refusal ends with
  "redeploy the tool that writes the manifest at a build inside the range".
- A deployed build outside the range, or no readable deployed manifest, refuses the run at startup.
  The refusal names the declared range, the deployed build (or `none`) and the manifest path, and
  ends with the remedy. It never tells a pack consumer to regenerate the pipeline, which only the
  pack author can do.
- When the pack declares no `supported_build_identity` (and for a pipeline outside any pack), the
  engine keeps the exact-equality check: the deployed build must equal the build the pipeline was
  generated from, and the refusal names both builds and the regeneration remedy.
- A malformed declaration (not an object, no `range`, an unparseable range, a non-string
  `remedy`) refuses the pack rather than being read as "no range".

The same refusal reaches a run's `validation_errors`, the run monitor and the Packs screen readiness
marker, see [Pack readiness](server-websocket-api.md#pack-readiness).

### Choosing a range

The lower bound is a fact: the earliest platform version carrying every feature the pack uses. Set
it to the version you developed against and raise it only when you start using something newer.

The upper bound is a judgment about where the platform might break you, and it is the bound that
costs your users a re-release when you get it wrong — too tight and every platform release
invalidates a pack that would have worked fine. Two defaults:

- **`>=<your version>, <1.0.0`** while the platform is pre-1.0. Breaking changes are gated on the
  1.0 boundary, so this is the recommended declaration and the one the in-tree packs use.
- **`>=<your version>, <<next major>`** after 1.0, since the major component is where breaking
  changes land.

Leave the upper bound off entirely only if the pack depends on nothing that a future major could
remove. Never pin the range to a single minor: that is the exact-version pin this field deliberately
is not, and it forces a re-release that changes nothing on every platform minor.

### Publishing a pack outside the platform tree

A pack does not have to live under `packs/` to be installable. Publish the pack directory as a
`.tar.gz` on any file hosting, or as a git repository, and a workspace installs it by declaring
where it comes from in `.artalized/dependencies.json`. The compatibility range above is checked at
that install exactly as it is for a bundled pack. See
[the worked example](addon-deployment.md#worked-example-publish-a-pack-declare-it-install-it) for
the full publish-declare-install path.

### Upgrades: the digest decides, the version explains

A workspace records, per installed pack, the version it holds and the identity of the bytes it came
from — the artifact `sha256` or the git commit SHA — in `.artalized/pack-installs.json`. That record
is what lets `artalized-engine install-packs` tell an upgrade from an already-satisfied dependency:

- Run with no `--packs` and it installs every declared pack that is **not installed at all**, and
  **reports** every declared pack whose pinned bytes differ from the record — as an upgrade, a
  downgrade, or a same-version byte change — without applying any of them.
- Name a pack on `--packs` and that comparison is applied: the pack is fetched and reinstalled, and
  the output says which of the three happened. A pack already installed from exactly the declared
  bytes is not fetched again.

The digest is authoritative in both directions. Changed bytes reinstall however the version reads,
and an unchanged digest never reinstalls however the version moved — a pack author's version string
is self-asserted, and letting it outrank the digest would make a stale version number a way to
suppress an install of changed code that executes on the host.

A declaration that has moved *behind* the installed version is reported as a downgrade rather than
silently ignored, and is applied only when `--packs` names the pack, exactly as an upgrade is. That
keeps a rollback to a known-good revision possible without a mistaken edit quietly downgrading a
workspace.

A workspace installed before revisions were recorded has nothing to compare; those packs are
reported as unrecorded, and reinstalling one from its declaration records it.

### Update safety: what an applied upgrade is allowed to change

Naming a pack on `--packs` says the upgrade is deliberate. It does not say it is safe: a pack can
move a version, stay inside the `supported_artalized_version` range it declares, and still delete an
output field every pipeline downstream of that node reads. `supported_artalized_version` guards the
platform boundary; the contracts a workspace's own pipelines resolve against are a second boundary.

So when the recorded version and the incoming manifest's `version` differ, the install diffs both
revisions' node contracts. Six differences break a consumer:

| Kind | What changed |
|------|--------------|
| `node_removed` | the pack no longer declares a contract for a node |
| `output_field_removed` | a declared output key is gone |
| `output_type_narrowed` | an output key accepts less than it did |
| `output_field_newly_required` | an output key may no longer be omitted |
| `input_declaration_changed` | a node's `input` label changed |
| `contract_unreadable` | a node's contract changed and could not be parsed, so nothing about it could be compared |

Every other difference is compatible and installs with no flag and no announcement: a reworded
description, an output field that arrives *optional*, an enum relaxed into a type that still admits
every value it permitted or given another permitted value, an added node, a change to a file that is
not a contract.

`contract_unreadable` is the fail-closed case rather than a difference of its own: the engine cannot
say a replacement is safe when it cannot read what is being replaced, so it refuses instead of
guessing. Repair the malformed `contract.json` in the pack source and republish the revision;
`--allow-breaking-update` installs it as it stands, with the same warning every other kind carries.
A contract that is equally unparseable before and after did not change and refuses nothing — a
defect that predates the update is not held against it.

A breaking update is refused **before the pack namespace is touched**, so the workspace is
byte-identical after a refusal, and the command exits non-zero — which is what makes the refusal
reach a server-driven install, where a zero exit would have arrived as a warning line in a log.
The message names every affected node and the kind of each change.
`artalized-engine install-packs <workspace> --packs <pack> --allow-breaking-update` applies it
anyway, reporting the same summary; the opt-in covers the packs that invocation names and nothing
else in the workspace.

Two consequences of the version being the *trigger* rather than the verdict: a version that did not
move is diffed against nothing, because the author is saying the revision did not move; and a
version that did move is diffed however small the bump, so a breaking change hidden behind a patch
bump is caught exactly as a major one is — while a major bump that changed no contract installs
silently.

### Generator declaration

An extension pack may declare in `manifest.json` that it generates a second pack from the
workspace's own files. The declaration is the optional `generator` object; the schema is
`pipeline/artalized_pipeline/templates/artalized/schemas/manifest.schema.json`, and
`packs/reference/manifest.json` is a working example.

```json
"generator": {
  "pack": "reference-generated",
  "command": ["python", "generator/generate.py", "--output", "{output}"],
  "inputs": {
    "paths": [".artalized/reference-generator/input.json"],
    "settings": ["reference_generator.greeting"]
  },
  "runtime_paths": [".artalized/reference-generator/runtime/greet.sh"],
  "executables": ["reference-greet"]
}
```

- `pack` (required): the name of the generated pack, one directory name, different from the
  declaring pack.
- `command` (required): the program and arguments. Exactly one argument contains `{output}`, replaced
  with the directory the generator writes the pack into. A leading `python` is the platform's own
  interpreter. The command runs with the extension's directory as its working directory.
- `inputs.paths`: workspace-relative paths or globs the generator reads, never absolute and never
  containing `..`. `inputs.settings`: dotted workspace setting names it reads (from
  the settings files the pack declares).
- `runtime_paths`: workspace-relative files or globs the generated nodes execute at run time. They
  are not generation inputs; they are checked when a node is dispatched (see below).
- `executables`: bare command names the generated pack's `script` nodes may list in
  `capabilities.executables`, beyond the platform allowlist.

**Who generates.** A workspace generates a pack only when its `.artalized/dependencies.json` declares
the extension; a workspace that declares none gets no generated pack and no file or directory for
one. The workspace then runs the generated pack's pipelines by pack address
(`reference-generated:hello`) with no further declaration.

**Key.** The generated pack is identified by a key: a digest over the content of the declared input
files and settings, the content of the generator's own files and `AUTHORING_VERSION` of the
[authoring module](authoring-module.md). Paths enter the digest relative to their declared root, so
the key and the output do not depend on where the workspace sits: two generations of one key, in
different directories, are byte-identical. A file or setting the generator reads without declaring
it is not part of the key, so declare every one.

Version-control data and nested checkouts are not content of the generator or of an input: under the
extension's pack directory and under a declared input directory, a `.git` entry (directory or file)
at any depth is skipped, and so is any directory below the root that holds a `.git` entry of its own
(a worktree, a submodule, a nested clone). A fetch or commit in the extension's checkout therefore
does not change the key. When the pack directory lies in a git work tree and `git` is available, the
generator's files in the key are the ones `git ls-files --cached --others --exclude-standard` lists
there: a file the ignore rules exclude (`.pytest_cache/`, `.ruff_cache/`, `.venv/`) leaves the key and
an uncommitted new generator file still changes it. A declared input is never filtered by ignore
rules, so an input under an ignored directory stays in the key.

The server and the engine remember the key per workspace and generated pack, in process memory, and
resolve one request's files through one key: a request computes it at most once. The memory is
guarded by a fingerprint of everything the key reads: each file's relative path, size and
modification time, the declared settings' values and `AUTHORING_VERSION`. While the fingerprint is
unchanged no file content is read, and a file modified no earlier than the moment the fingerprint was
taken is read again on the next computation. A listing may therefore serve the previous generation
until the next visible change. A run never starts on the remembered key: the generation that pins a
run's pack and the resolution of the pipeline file a run starts from compute the key from file
contents.

After a start the server brings the registrations of every generated pack whose key changed in line
with the new key, in the background and one project at a time. The scheduler does not wait for it.
Until a project's turn has come, its pipeline list shows the pipelines registered before.

While the server runs it also watches what feeds each remembered key, so a listing does not even
pay the fingerprint check (a `git ls-files` and a stat of every generator file, about 90 ms for a
large generated pack). The first time a key is remembered for a workspace and pack, the server watches the
generating extension's pack directory, recursively, and each declared input through its leading
path without glob characters (the nearest existing directory above it while it does not exist yet, so
creating it is seen). A create, modify, move or delete event that the key could read invalidates that
workspace and pack; reads do not, and neither does anything under `.git`, a bytecode cache or a
nested checkout. While an entry is valid and its watch is healthy a listing returns the remembered
key in microseconds. The declared settings' values are still read on each request, and a watched
entry is checked against the files again after five minutes.

The watcher is never what makes a key correct. Where no healthy watch covers an entry the
fingerprint check above runs, exactly as before: in the engine process and the command-line tools,
which start no watcher; when the server's watcher did not start or has stopped; when the watch limit
of 32 watched directories or the operating system's own limit is reached (the entry is offered again
after 30 seconds); when the observer or one of its watches died, a watched directory was removed, or
the kernel reported lost events.
Because an event is delivered a moment after the write, a listing made within a few milliseconds
of an edit can still serve the previous key, as the fingerprint check can for a file it cannot tell
changed.

**Store.** `<config root>/packs-generated/<pack>/<key>/`, outside version control. Linked
worktrees that share a config root and differ in inputs hold different keys side by side and never
overwrite each other. A key is generated when a run reaches it, when the pack is listed or
registered, and never otherwise.

**Sandbox.** The generator runs in the extension sandbox with the output directory as its workspace,
the declared inputs, its own files and the interpreter readable, no network, no credentials, a
600-second limit and an environment holding `ARTALIZED_GENERATOR_WORKSPACE` (the workspace
root), `ARTALIZED_GENERATOR_OUTPUT` and `ARTALIZED_GENERATOR_SETTINGS` (the declared settings as
JSON), plus a bytecode switch. A generator imports the platform only through `artalized_pipeline.authoring`. The output is
validated like any pipeline (startup validation of every generated pipeline) before it becomes
resolvable, becomes resolvable by one atomic rename, and two runs that need the same key at the same
time produce it once.

**Runs.** A run records the key it started with and resolves every file of the pack through it,
including nested, resumed, repaired and replayed runs; none of them needs the workspace's current
key. A change to the inputs alone never stops a run that has started. A node is refused at dispatch
only when a runtime path it uses differs, in the directory the node works in, from the content the
run recorded; the message names the path and the run can be resumed once the content matches.

**Executables.** A declared executable is unavailable until the operator grants the generated pack
the `generated_executables` capability, per exact pack (see [script node
capabilities](nodes/script.md#capabilities)); a grant given to any other pack never carries over.

**Retention.** A key is kept as long as the history of a run that used it is kept, through a marker
file per run in the key's `.refs/` folder, and is removed with that history. A key no run used (for
example one generated at registration) is removed once it has gone unused for
`generated_pack_unused_days` (default 30, see [configuration](configuration.md)). Markers live in the
shared store, so a prune in one worktree never removes a key another worktree's run holds.

**Refusals.** Load refuses a malformed declaration, and a generated pack name that another layer or
another extension owns, naming both owners. A failed generation refuses the runs that reach the pack
with the generator's reason and leaves every other run alone; in the packs listing the pack's entry
carries the reason as `generation_error`. The editor, vendoring, signing and any publishing of a
generated pack are refused naming the extension, because the permanent home of a generated file is
the generator input.

### Config sources declaration

A pack may declare in `manifest.json` which workspace files hold the project's own configuration
and which dotted key of them each of its pipelines' config settings
(REQ-PIPELINE-055, `<stem>.config.json`) reads. The
declaration is the optional `config_sources` object, described by the same manifest schema as the
generator; `packs/reference/manifest.json` is a working example.

```json
"config_sources": {
  "files": [".artalized/reference/config.json"],
  "settings": {
    "report_style": { "key": "report.style", "values": ["brief", "detailed"] }
  }
}
```

- `files` (required unless `resolve` is declared): the workspace files in overlay order, the later file winning per key. An entry is
  a workspace-relative path, or an object (see "Conditional files" below). Never absolute,
  never containing `..`, and each path declared once.
- `settings` (required): a map from a config setting id to its dotted `key` in those files, with an
  optional `values` list of allowed values.

**Resolve command** (REQ-PIPELINE-146). A pack whose tool
has its own command for the effective configuration declares it as `resolve`, instead of having the platform
re-implement the tool's layering from `files`:

```json
"config_sources": {
  "resolve": ".venv/bin/python .tool/resolve-config.py",
  "settings": {
    "report_style": { "key": "report.style", "values": ["brief", "detailed"] }
  }
}
```

- `resolve` is a command run the way a companion `find` command is: once per run tree at snapshot time, with
  the workspace as working directory, inside the sandbox of a script node with a bounded timeout. It prints
  one JSON object `{"<setting id>": <value>, ...}` on stdout. Each value is validated against the setting's
  declared type and allowed `values`; a key the object omits keeps the `<stem>.config.json` default, and a
  key that is no declared setting is ignored with a warning naming it.
- It is the single source of the pack's sourced settings: the declared `files` are not read for values, so
  `files` may be omitted. A pack build selection (below) still reads declared `files` in the tree, because it
  runs outside a run and never executes a command. A per-run override of a resolved setting is refused, as
  for a file-sourced one.
- A command that exits non-zero, prints anything but one JSON object, or prints a value of the wrong type
  refuses the run before any node is scheduled, naming the pack, the command and the key; it never falls
  back to reading the files.
- The snapshot is unchanged: values only, recorded on the run and reused by nested pipelines, resumes and
  retries, which never run the command again. The command must not print a secret, for the same reason a
  mapped setting must not be one: the run records values in plain text.
- Both `resolve` and a companion `find` command may use the declaring pack's own files
  (REQ-PIPELINE-147): the pack root is readable (never writable)
  inside the sandbox and `ARTALIZED_PACK_ROOT` names it, as for a script node, so a command can run a script the
  pack ships, for example `python3 "$ARTALIZED_PACK_ROOT/scripts/resolve-config.py"`.
- After a successful `resolve` the engine writes the values to `<config root>/resolved-config.json` for
  inspection, because the sandbox cannot reach the config root: `{"<pack>": {"resolved_at": "<ISO time>",
  "run_id": "<id>", "values": {"<setting id>": <value>}}}`. An entry is replaced per pack and the other packs'
  entries are kept; the file is written atomically, readable by its owner only (`0600`), and holds the snapshot's
  declared values only. A write failure logs a warning and never fails the run.

**Registration.** A malformed entry, a path that is absolute or leaves the workspace, and a setting
id that no pipeline of the pack declares in its `<stem>.config.json`, or a declared default that is not
among the setting's `values`, are rejected when the pack registers (a generator therefore maps only
settings its pipelines declare, with defaults among the allowed values): the registration reports one error whose pipeline is `(config_sources)` and whose reason
names the setting id (or the path), and none of the pack's pipelines registers.

**Resolution.** At run start the server's worker resolves every declared setting of the started
pipeline in the order workspace value, then the `<stem>.config.json` default. A key no declared file
holds, and a declared file that does not exist, fall back to the default. A declared file that exists
but does not parse, a workspace value that does not coerce to the setting's declared type and a value
outside `values` each refuse the run before any node is scheduled, naming the file, or the setting id,
key and value. A `when:` literal that is not among a setting's `values` is refused at startup naming
the node and the literal. Startup validation, including the fragment-presence exemption of a pruned
node, evaluates every `when:` gate against the run's resolved values and not against the defaults.

**Conditional files.** A `files` entry may be an object, so the pack states the layering a tool applies
and the platform reproduces it instead of reading every file unconditionally:

```json
"files": [
  { "file": ".tool/config.json", "scope": "project" },
  { "file": ".tool/worktree-overlay.json", "scope": "project" },
  {
    "file": ".tool/user-config.json",
    "scope": "user",
    "conditions": [
      { "key": "footprint", "op": "!=", "literal": "shared",
        "operand_files": [".tool/config.json"], "absent_value": "local" }
    ]
  }
]
```

- `file` (required) is the path; `scope` is an informational label recorded with the file on the run and
  never changes the resolution; `conditions` is a list of which every entry must hold for the file to be
  read (a conjunction, evaluated in order).
- A condition has `key` (a dotted key), `op` and, for `==` and `!=`, a `literal`. `op` is `==`, `!=` or
  `truthy` (takes no `literal`; it holds for any value other than an empty one, `false`, `False` and `0`). Values compare as text:
  booleans are `true` or `false`.
- `operand_files` names the earlier `files` entries (by path) the key is read from, the later one winning;
  omitted, it reads every earlier entry. A condition can therefore never read the file it guards or a later
  one, and it can read a subset: above, the overlay's `footprint` never reaches the decision. A file that is
  absent or was itself left out holds nothing.
- `absent_value` is the text a key that no named file holds reads as; omitted, the key reads as the empty
  text. The retired `from` and `default` spellings are refused.
- A file a condition leaves out is never opened, so it cannot refuse the run even when it does not parse.
- Registration refuses an `operand_files` that names no earlier entry, a malformed condition, an unknown
  operator or field, a missing or superfluous `literal`, and a path declared twice, naming the file.

The `files` entry maps one to one onto the `layering` a framework's build-level export states
(`{file, scope, external, conditions, locations}`, the conditions carrying `operand_files` and
`absent_value`): copy each entry as it is, and state the export's footprint as the `location_selector`
below.

**Locations.** A tool may keep one file in different places under different configurations, in the
repository or in a companion directory outside it (a tool that keeps its files out of the repository). A `files` entry
then carries `locations`, and `config_sources` carries the one `location_selector` that says which setting
picks the location set:

```json
"config_sources": {
  "files": [
    { "file": ".tool/config.json", "scope": "project" },
    {
      "file": ".tool/user-config.json", "scope": "user", "external": true,
      "conditions": [{ "key": "footprint", "op": "!=", "literal": "shared",
                       "operand_files": [".tool/config.json"], "absent_value": "local" }],
      "locations": [
        { "footprint": "local", "path": ".tool/user-config.json", "kind": "in-tree", "order": 1 },
        { "footprint": "none", "path": ".tool/user-config.json", "kind": "in-tree", "order": 1 },
        { "footprint": "none", "path": "~/.tool/projects/<repo-key>/user-config.json",
          "kind": "companion", "order": 2, "find": "tool companion-path" }
      ]
    }
  ],
  "location_selector": { "key": "footprint", "operand_files": [".tool/config.json"],
                         "absent_value": "local" },
  "settings": { "...": "..." }
}
```

- `location_selector` (`key`, `operand_files`, optional `absent_value`) is a generic selector, named by no
  tool: the value of the dotted `key`, read from the `operand_files` (declared entries without conditions,
  the later one winning; none holding it reads as `absent_value`), names the location set, and a location
  applies when its `footprint` member equals that value. The member is called `footprint` because the
  first framework export that used it calls it so; to the platform it is only the selector value. The operand files are read
  from their in-tree locations of any set, because the set is what is being decided, so an operand file's
  in-tree locations name one path per `order` (registration refuses two sets that disagree). It is required
  when a file declares `locations` and refused when none does. Under a configuration that keeps the file
  outside the repository the in-tree file is the link to the companion one, which is how the selector is
  found.
- Within the selected set the locations are tried by ascending `order` and the first existing file holds
  the file. A file with no location under the selected value is `absent`. Two locations of one set cannot
  share an `order`. The run records the `path` it read and its `kind` in `config_source_files`.
- `kind` is `in-tree` (`path` is workspace-relative, never starting with `~`) or `companion`. A companion
  location needs a `find` command (the platform never resolves a `~` path or knows where a tool keeps its
  companion directory): its stdout, one absolute path, is the companion directory, and the last segment of
  the location's `path` is the file name joined to it (it must name a `.json` file). A `~`-prefixed path
  without `find` is refused at registration.
- The `find` command runs at most once per run tree, at run start and only when a companion location is
  consulted (an in-tree file found first needs none), through `/bin/sh -c` with the workspace as working
  directory, inside the same sandbox as a `script` node (no network, none of the engine's environment, the
  operator's configured limits, a 30 second bound) with a scratch `HOME` that is not the user's, so the command
  computes the path from the workspace rather than through `$HOME`. A command that cannot run, exits
  non-zero, times out or prints anything but one absolute path refuses the run before any node is
  scheduled, naming the command. The command is the pack's own: the pack is trusted with saying where its
  configuration lives, the platform reads the one named JSON file there outside the sandbox and records
  only the values of the keys the pack maps, so keep the command to printing a path.
- A tool that keeps the file outside the repository links it into the tree. An in-tree file that is a
  symlink to the resolved companion location of the same file, in the selected set, is read; any other
  path that resolves outside the workspace is refused naming the file.
- Pack build selection follows the same selector and conditions but runs no `find` command: it reads the
  in-tree locations only, and reads a project's own link as the file it points to. A build setting held
  only in a companion file with no link in the tree is therefore not seen by build selection, though the
  run itself resolves it.

**Paths and the user scope.** Every `in-tree` path is relative to the workspace root the run executes in,
for a user-scoped file as for a project one, and a path never leaves the workspace. A personal file kept
outside it (a home directory, a companion repository) is named only as a `companion` location, found by
the pack's `find` command.

**Override refusal.** A per-run `config` override of a setting that has a workspace source is
refused before any node is scheduled, naming the setting and its source: the pack's own scripts read
the same files, so an override would make the gates and the scripts disagree. An exercise sets the
scratch workspace's configuration instead. An override of a setting without a source works as before.

**Once per run tree.** The mapped values of every pack in the run tree (the root's pack and the
packs of the nested pipelines startup validation walks) are read once, at the root run's start, and
recorded on the run. A nested `type: pipeline` child resolves its own declared settings from that
record, so an edit of a configuration file during the run changes nothing for it, and a resume, a
retry or a continuation (`runs.continue`, whose new run starts from the values its source run
recorded) reuses the recorded values and never reads the files again. A value a parent holds as a
plain default (for example from a pack that declares no sources) does not beat the nested
pipeline's own workspace value.

**The run record.** The run also records which declared files were read: the run API returns
`config_source_files`, `{pack: [{"file", "status", "reason"}]}` in overlay order (and the `scope` a pack
states), where `status` is `included`, `excluded` (a condition did not hold; the reason names the condition
and the value it saw, and where that value came from) or `absent` (the file does not exist). It is taken
once per run tree with the values and reused by a resume and a continuation. A file declared with
`locations` also carries the `path` it was read from (workspace-relative for an in-tree location, the
absolute path of a companion one) and its `kind`.

`runs.resolved_config` holds the recorded values, and the run API returns them as
`resolved_config`: `{pipeline id: {setting id: {"value", "origin"}}}`, where `origin` is `override`,
`workspace`, `default` or `engine`. Records are keyed by the pipeline's own id and merge per setting, the first
recorded value winning, so two invocations of one pipeline in a tree share one entry. Values are
canonical text: booleans are `true` or `false` and a whole number has no fraction, and allowed
`values` are compared in that form. The values are stored and returned as plain text, so a `config_sources`
setting must never map a secret. `IdentityStore.get_run_resolved_config(run_id, pipeline_id)` is the
accessor for the run's immutable resolved settings.

**List-valued settings.** A setting's default in `<stem>.config.json` and its workspace value may be a
JSON list of scalars (`requirements.categories`). It is a string setting whose canonical text is the
items joined by `, `, each as Python's `str` renders it, which is how the upstream workflow build
renders a list when it substitutes a `${...}` site (`flatten_config` in its `compile.py`): a
`${config.<id>}` or `${<id>}` site, a region operand, an allowed `values` entry and the recorded value
all use that text, so upstream text stays byte-identical. An empty list is the empty string.

**Engine-provided settings.** The `engine.` prefix is reserved for settings only the engine provides
(REQ-PIPELINE-144): a `<stem>.config.json` key or a `config_sources` setting id in it, and a per-run
override of one, are refused naming the id. `engine.assistant` is the name of the assistant backend
(`ai_tool`) of the binding the pipeline resolves, read-only and needing no declaration; see
[pipeline authoring](pipeline-authoring.md#platform-restricted-fragments).

**Build selection.** The `builds` setting of a pack is read through the same declaration: a build's
`setting` is a dotted key in the declared `files`, read through the same conditions. A pack that declares `builds` without
`config_sources` still reads the legacy framework files until REQ-PLATFORM-055 removes that reader.

---

## When a pipeline ships no binding

A binding file is only worth writing where the mapping is not the identity. A contract with no
binding entry resolves to `<the pipeline's own pack>:<contract name>`, so a pack whose pipelines
each have exactly one implementation ships no `bindings/` directory at all.

The rules, in the order the engine applies them:

- **An explicit entry always wins.** A pack offering real alternatives — a `default` profile against
  a live LLM and a `mock` profile against scripted workflows — behaves exactly as it always has.
- **Implicit resolution covers the whole absence.** It applies both when the pipeline ships no
  binding file and when the loaded profile simply omits one contract.
- **A requested profile that is not shipped is still refused**, naming the profile. Implicit
  resolution is for a pipeline that ships *no* profile; a pipeline shipping `default` and `mock`
  triggered with `binding_profile: staging` fails at startup rather than falling back.
- **`ai_tool` comes from the pack manifest** whenever the loaded binding does not supply it —
  because the pipeline ships no binding file at all, or because the profile it ships declares only
  some other value (e.g. `streaming`) and is silent about `ai_tool`. Either way, a pack that leaves
  a pipeline to fall through and declares no `ai_tool` in `manifest.json` is refused at startup.
- **A pipeline outside any pack is refused.** `.artalized/pipelines/` and
  `.artalized/extended/pipelines/` carry no pack identity, so there is nothing to resolve into; such
  a pipeline needs an explicit binding that declares `ai_tool` itself, since there is no manifest to
  fall back to.
- **Every implicit resolution is reported.** Startup emits one line per implicitly resolved
  contract, naming the node, the contract and the resolved reference, so which path applied is never
  a guess. A second line reports the run's effective `ai_tool`, `streaming` and
  `thinking_budget_tokens` together with the layer each came from (binding file, pack manifest, or
  built-in default).

A mock profile is the one case that must stay explicit and complete: an implicit reference is
`<pack>:<name>`, never `mock:<name>`, so a mock profile that omits a contract is refused at startup
rather than failing at the agent node.

---

## Authorship and preservation

| Artifact | Authored by | Survives redeploy? | Notes |
|----------|------------|-------------------|-------|
| Pack pipeline (fetched) | Artalized / framework | No — overwritten | Under `.artalized/packs-fetched/<pack>/pipelines/` |
| Pack pipeline (authored) | Target project | Yes — never touched by install, deploy or prune | Under `.artalized/packs/<pack>/pipelines/` (or the configured authored source) |
| User pipeline | Target project | Yes — never touched | Under `.artalized/pipelines/` |
| Pack binding (default / mock) | Artalized / framework | No — overwritten | Under `.artalized/bindings/` |
| User binding (custom profile) | Target project | Yes — never overwritten | Under `.artalized/bindings/`; any profile name not shipped by the pack |
| Contract (pack-shipped) | Artalized / framework | No — overwritten | Workspace-global; pack name wins on collision |
| Contract (user-authored) | Target project | Yes — survives if pack doesn't ship same name | Under `.artalized/contracts/` |
| Mock workflow (pack-shipped) | Artalized / framework | No — overwritten | Workspace-global; pack name wins on collision |
| Mock workflow (user-authored) | Target project | Yes — survives if pack doesn't ship same name | Under `.artalized/mock-workflows/` |
| Real workflow | AI tool / framework | External to Artalized | e.g. `.claude/workflows/<name>.md` |
| Prefab node (fetched pack) | Artalized / framework | No — pack namespace purged and rebuilt | Under `.artalized/packs-fetched/<pack>/nodes/` |
| Prefab node (authored pack) | Target project | Yes — never touched by install, deploy or prune | Under `.artalized/packs/<pack>/nodes/` (or the configured authored source) |
| Prefab node (user) | Target project | Yes — never touched | Under `.artalized/nodes/` |
| Manifest | Artalized / framework | No — overwritten | Identity enforced; pack name collision rejected |
| Script (fetched pack) | Artalized / framework | No — pack namespace purged and rebuilt | Under `.artalized/packs-fetched/<pack>/scripts/` |

---

## Scenarios

### Scenario 1: Pack pipeline, mock run

Everything comes from the Artalized repo. No user authoring required.

**Source (Artalized repo):**
```
demo/
├── pipelines/development.yaml        contract: analyse, review, decide
├── bindings/development.mock.binding.yaml
│     ai_tool: artalized-mock-agent
│     resolve: { analyse: mock:analyse, review: mock:review, decide: mock:decide }
├── contracts/analyse.json
└── mock-workflows/analyse.yaml
```

**Deployed to target project:**
```
.artalized/
├── demo/pipelines/development.yaml
├── contracts/analyse.json
├── mock-workflows/analyse.yaml
└── bindings/development.mock.binding.yaml
```

**Trigger:**
```json
{ "type": "trigger_pipeline", "pipeline_id": "<pipeline-id>", "binding_profile": "mock" }
```

**Resolution at startup:**
1. Loads `.artalized/bindings/development.mock.binding.yaml`
2. Resolves `contract: analyse` → `mock:analyse`
3. Finds `.artalized/mock-workflows/analyse.yaml`
4. Invokes `artalized-mock-agent` with that workflow

---

### Scenario 2: Pack pipeline, real LLM run

Same pipeline; binding switches to the real framework workflows.

**Source (Artalized repo):**
```
demo/
├── pipelines/development.yaml        (same)
└── bindings/development.default.binding.yaml
      ai_tool: claude
      resolve: { analyse: acme:analyse, review: acme:review, decide: acme:decide }
```

**Framework supplies (external to Artalized):**
```
.claude/
└── workflows/
    ├── analyse.md
    ├── review.md
    └── decide.md
```

**Trigger:**
```json
{ "type": "trigger_pipeline", "pipeline_id": "<pipeline-id>", "binding_profile": "default" }
```

**Resolution at startup:**
1. Loads `.artalized/bindings/development.default.binding.yaml`
2. Resolves `contract: analyse` → `acme:analyse`
3. Claude resolves `acme:analyse` to `.claude/workflows/analyse.md`
4. Invokes `claude` with that workflow

---

### Scenario 3: User-defined pipeline reusing pack contracts and mock-workflows

The target project defines its own pipeline structure but wires it to existing pack artifacts.

**Target project authors:**
```
.artalized/
├── pipelines/
│   └── my-review-flow.yaml
│         pipeline:
│           id: my-review-flow
│           binding_profile: mock
│         nodes:
│           analyse:
│             type: agent
│             contract: analyse          ← reuses the pack-deployed contract
│
└── bindings/
    └── my-review-flow.mock.binding.yaml
          binding:
            pipeline: my-review-flow
            profile: mock
            ai_tool: artalized-mock-agent
            resolve:
              analyse: mock:analyse      ← reuses the pack-deployed mock-workflow
```

**Pack artifacts already deployed (from any installed pack that ships `analyse`):**
```
.artalized/
├── contracts/analyse.json
└── mock-workflows/analyse.yaml
```

**Survives redeploy:** `.artalized/pipelines/` and `.artalized/bindings/my-review-flow.mock.binding.yaml` are never touched. Pack-shipped contracts and mock-workflows are overwritten, but with the same content.

---

### Scenario 4: Custom binding mixing pack and user workflows

The target project wants a custom profile: some contracts resolved to pack workflows, one resolved to a project-specific workflow the user has written.

**Target project authors:**
```
.artalized/
├── mock-workflows/
│   └── custom-triage.yaml             ← user-authored, not shipped by any pack
│
└── bindings/
    └── development.triage.binding.yaml   ← custom profile; never overwritten
          binding:
            pipeline: development
            profile: triage
            ai_tool: artalized-mock-agent
            resolve:
              analyse: mock:custom-triage  ← user-authored mock-workflow
              review: mock:review          ← pack-shipped mock-workflow
              decide: mock:decide          ← pack-shipped mock-workflow
```

**Trigger:**
```json
{ "type": "trigger_pipeline", "pipeline_id": "<pipeline-id>", "binding_profile": "triage" }
```

**What survives redeploy of the `demo` pack:**
- `.artalized/bindings/development.triage.binding.yaml` — preserved (not pack-shipped)
- `.artalized/mock-workflows/custom-triage.yaml` — preserved (not pack-shipped)
- `.artalized/bindings/development.default.binding.yaml` — overwritten with latest pack version
- `.artalized/mock-workflows/review.yaml` — overwritten with latest pack version

---

## Naming conventions

| Artifact | Filename pattern | Example |
|----------|-----------------|---------|
| Pipeline YAML | `<pipeline-id>.yaml` | `development.yaml` |
| Pipeline context | `<pipeline-id>.context.md` | `development.context.md` |
| Binding YAML | `<pipeline-id>.<profile>.binding.yaml` | `development.mock.binding.yaml` |
| Contract JSON | `<contract-name>.json` | `analyse.json` |
| Mock workflow YAML | `<workflow-name>.yaml` | `analyse.yaml` |
| Prefab node (flat) | `<node-name>.yaml` | `implement.yaml` |
| Prefab node (bundle) | `<node-name>/node.yaml` | `rebase/node.yaml` |
| Manifest | `manifest.json` | (fixed) |

Binding resolve references use the form `<pack>:<workflow>` (e.g. `mock:analyse`,
`acme:implement`). The bare `mock` pack name is the convention for the workspace-global
`.artalized/mock-workflows/` directory; there is no `mock/` pack — the engine resolves
`mock:<name>` directly from `.artalized/mock-workflows/<name>.yaml`.

# Pipeline exercises

A pipeline carries its own named exercises: runnable scenarios shipped and versioned with the
pipeline, each stating the inputs that drive it, the workspace it runs against, the branch or mode
it exercises and the outcome that makes it pass (REQ-PLATFORM-060). One command runs them, so
"does this pipeline still do what it should on this path" has one answer for everyone who asks --
the author, the pipeline improver, a benchmark.

Exercises are not the stub run. [stub-run.md](stub-run.md) proves a pipeline's *shape*: every
branch reachable and every node wired, with node outputs synthesized. An exercise runs the real
nodes (or the mock binding's scripted agents) against a real git workspace and checks what they
produced. The stub run's path ids (`<decision_node>=<value>`) are the vocabulary an exercise uses
to say which branch it takes.

## The file

`<pipeline>.exercises.json` sits beside `<pipeline>.yaml`. It is JSON, not YAML, so pack discovery
globs for `*.yaml` never mistake it for a pipeline. A pipeline without the file simply declares no
exercises. The engine loads and validates it whenever the pipeline starts; a malformed file, or an
exercise the pipeline cannot honor, refuses the start with a message naming the exercise.

```json
{
  "schema_version": 1,
  "exercises": {
    "urgent-request": {
      "description": "An urgent request is routed to the escalate arm.",
      "branch": "route=escalate",
      "trigger_inputs": {"request": "urgent: the service is down"},
      "workspace_snapshot": {
        "recipe": {"commits": [{"message": "seed", "files": {"README.md": "hello\n"}}]}
      },
      "checks": [
        {"type": "run_status", "equals": "completed"},
        {"type": "node_output_contains", "node": "escalate_handler", "text": "escalated"}
      ]
    }
  }
}
```

| Key | Required | Meaning |
| --- | -------- | ------- |
| `trigger_inputs` | yes | `{<input>: <value>}` handed to the run. Every key must be a declared input of the pipeline. |
| `workspace_snapshot` | yes | Exactly one of `recipe` or `path` (below). |
| `checks` | yes | A non-empty list of outcome checks (below). |
| `branch` | no | `"<decision_node>=<value>"`, the stub-run path id. The run must reach exactly the terminals that path predicts. The node must be a decision point of the pipeline and the value one of its values. |
| `mode` | no | A label for a mode decided *inside* a node rather than by a routing node (a redirect, say). It is documentation: the exercise asserts the mode through its `checks`. |
| `description` | no | One line saying what the exercise demonstrates. |
| `intent` | no | The stated user intent a simulated user answers from. Required by the pipeline improver for a pipeline with interactive or review nodes. |
| `answers` | no | `[{"match": <case-insensitive substring>, "response": <text>}]` answers to human-in-the-loop prompts, first match wins; an unmatched prompt is answered `yes` and a review gate is approved. |
| `gh_responses` | no | `[{"match": <regex over the gh argv>, "stdout": <text>, "exit": <int>, "after": <regex>, "merge": {...}}]` overrides for the `gh` stub (below); `after` and `merge` make a response depend on the calls already made and let a call change the local origin. |
| `binding_profile` | no | The profile the exercise is meant to run on, for example `default` for real agents. It applies when the caller names no `--binding-profile`, and must be a profile the pipeline ships. The stubbed CI run of a pack's exercises skips an exercise that declares a profile other than `mock`. |
| `exec_cwd` | no | A `worktrees` path of the recipe; the run's nodes execute there (the internal `run --run-id` worker's `--exec-cwd`) while the pipeline still resolves from the workspace root. |
| `non_interactive` | no | Boolean, default `false`. `true` runs the exercise as a non-interactive run (REQ-PIPELINE-126): a gate that declares a `non_interactive:` outcome takes it with no prompt instead of waiting for an answer. |
| `prepare` | no | The preparation hook (below): the base of record to record and the mock agents to override, applied in the scratch repository before the run. |
| `config` | no | `{<setting>: <value>}` trigger-time configuration overrides for the run, passed to the internal `run --run-id` worker as `--config`. Every key must be a setting the pipeline's `<pipeline>.config.json` declares; a sub-pipeline it calls resolves each setting it also declares from the caller's value, so a setting only the sub-pipeline reads must also be declared by the entry pipeline (see [Configuration across the boundary](design.md#configuration-across-the-boundary)). |

Exercise names match `^[a-z][a-z0-9-]*$`. Name an exercise for the situation it covers
(`refuses-dirty-tree`), not its position (`test-2`).

## Branch or mode

Use `branch` when a routing node (an `agent_router` node, or a script node mapping return codes) decides
the path: the run fails the exercise if it takes a different branch, and the report says which
branch it actually took. Use `mode` when the pipeline decides inside a node -- the DAG shape is the
same either way -- and assert the outcome through `checks`: the file that must exist, the text a
node's output must contain. An exercise may declare both.

## Workspace snapshot

Every exercise runs against a git repository whose `origin` is a local bare repository, never a
network remote.

- **`recipe`** is a deterministic description the engine materializes afresh for each run:
  `{"default_branch": "master", "commits": [{"message": ..., "files": {"<relative path>": "<text>"}}],
  "branches": {"<name>": {"from": "<branch>", "commits": [...]}}, "push": true,
  "worktrees": {"<relative path>": "<branch>"}}`. Commits carry a fixed identity and fixed
  timestamps, so the same recipe always yields the same history. Each `worktrees` entry becomes a
  linked worktree (`git worktree add`) of a recipe branch, so an exercise can start a run from
  inside a requirement's own checkout. A recipe branch may set `"local": false`: it is pushed to the
  origin and then dropped from the working repo, so it exists on the remote only (the shape a branch
  collision needs), and `"author_email"` sets the identity of that branch's commits, so another
  actor owns it. The recipe must push, and no worktree may check a remote-only branch out.
  A recipe branch may also set `"origin_commits": [...]` (commits in the same form): they are made
  on the branch after its own `commits`, pushed with it, and then the local branch is moved back to
  its tip before them, so the branch is behind `origin/<branch>` by those commits (the shape a stale
  checkout needs). A branch cut from it keeps them, and a `worktrees` checkout of it is clean at the
  older tip. The recipe must push and the branch must be local. The recipe's `"uncommitted":
  {"<worktree path>": {"<relative path>": "<text>"}}` writes files into a declared worktree after it is
  added, without staging or committing them: a new path is an untracked file and an existing path is a
  tracked modification, so the checkout starts dirty (the shape a dirty-target refusal needs). The
  recipe's `"checkout": "<branch>"` leaves the working repo on a local recipe branch after the
  materialization (a branch no worktree holds), while the origin's own default branch stays
  `default_branch`: a run that starts on a feature branch can then delete that branch from the origin,
  as a hosting service allows, which a feature branch used as `default_branch` would forbid (the
  bare repository refuses to delete the branch its `HEAD` names). Prefer a
  recipe: it needs no fixture checked in and cannot go stale.
- **`path`** names an existing working copy (relative to the exercises file) whose `origin` resolves
  to a local bare repository. It is cloned for each run and its origin is repointed at a throwaway
  copy, so a run never touches the original.

In the run's scratch workspace the bare origin lives at `.git/exercise/origin.git`: inside the
workspace tree, so sandboxed nodes can push to it, and never tracked.

## Checks

| Type | Fields | Passes when |
| --- | --- | --- |
| `run_status` | `equals` | the run's terminal status equals the value (for example `completed`). |
| `node_output_contains` | `node`, `text` | the named node's output contains the substring. |
| `node_output_matches` | `node`, `regex` | the named node's output matches the regular expression. |
| `file_exists` | `path` | the path exists in the run's scratch workspace. |
| `file_contains` | `path`, `text` | the file in the scratch workspace contains the substring. |
| `command` | `run`, `expect_exit` | a shell command run in the scratch workspace exits with the given status. |
| `agent_nodes_ran` | `nodes` | the set of agent node ids that ran in the run, child pipelines included, equals `nodes`; an agent node that ran and is not listed, or is listed and did not run, fails the check and is named. An empty list asserts that no agent node ran. An optional `optional` list names agent nodes that may or may not run (a branch a real agent's findings decide, such as a revise): none of them fails the check by running or by not running, and none excuses a missing `nodes` entry. |

Check evaluation lives only in the engine (`artalized_pipeline/exercises.py`); the pipeline
improver and any other consumer call the command below rather than re-implementing it.

## Executables a generating extension declares

A node naming an executable a [generating extension](artifacts.md) declares runs only for a pack
holding the `generated_executables` grant. An exercise runs on its own scratch database, which
`artalized pack grant` cannot reach, so set `ARTALIZED_EXERCISE_GENERATED_EXECUTABLES=granted` to
grant it for the run to each extension the workspace declares and to the pack it generates.

## GitHub is stubbed, the network is not reached

A pipeline that calls `gh` runs against a stub, not GitHub. Before each run the runner writes a
`gh` executable into the scratch directory and puts it first on the engine's `PATH`, so a sandboxed
node that declares `capabilities.executables: [gh]` is bound the stub. The stub records every call
(argv and working directory) to `.git/exercise/gh-calls.jsonl` and answers it. The answer comes from
the first `gh_responses` entry that matches, else from the pull requests the run has created: `pr create`
records one (number, title, head, base, draft state, placeholder URL) and prints its URL, and `pr list`,
`pr view` and the REST pull endpoints (`repos/<owner>/<repo>/pulls`, `.../pulls/<n>`) answer from the
record, with the fields a call asks for through `--json` and a `--jq` filter applied. `pr ready`
(`--undo` too), `pr edit`, `pr close`, `pr merge` and a base or body `PATCH` keep the record current, so
a merged pull request is no longer listed as open. Before anything is created `pr list` yields `[]`
and `pr view` yields `{}`; `repo view` yields the local origin; the review-thread (`api graphql`)
and repository (`api repos/<owner>/<repo>`) queries get a consistent empty or default reply. Labels are
state too: a label added by the REST `POST .../issues/<n>/labels`, `pr edit --add-label` or `pr create --label`
is returned by every later read of that pull request's labels (`api .../issues/<n>/labels`, `pr view --json
labels`, the REST pull), and one removed by the REST `DELETE .../labels/<name>` or `pr edit --remove-label`
is gone; `pr comment` and `pr close --comment` are read back from `--json comments`, `pr reopen` reopens, and
`--body-file` sets a body. The fields no run writes (`mergeable`, `mergeStateStatus`, `reviewDecision`,
`reviewRequests`, `autoMergeRequest`, `statusCheckRollup`, `changedFiles`, `author`, `isCrossRepository`) are the
declared constants `exercise_run.GH_STUB_PR_CONSTANTS`, which a caller replaces through `pr_constants`. Exit 0
unless the entry says otherwise. The calls come back in the report's `gh_calls`, so a check can assert
that a pipeline opened the pull request it should have.

A command neither an entry nor the stub answers is recorded beside the call log
(`gh-calls.jsonl.unanswered`, read with `exercise_run.read_unanswered_gh_commands`). An exercise run
keeps the old answer for it (an empty object for `api`, nothing for the rest); a strict stub, the one
the chained run uses, fails the call with the message "gh stub: no answer for" and the command, so the stage stops at
the command instead of at a later node that misreads an empty answer. A strict stub also refuses a `--json`
field that is neither recorded nor declared, naming the command and the field, and answers a pull request that
does not exist the way the hosting CLI does (exit 1, "no pull requests found").

A response is answered as written: a `--jq` filter of the call is not applied to it, so an entry that
matches a call with a filter gives the filtered text.

Two optional keys make the stub follow a pull request through a merge:

- `after` is a regular expression over the argv of an earlier call. The entry answers only once a call
  matching it has been made, so `{"match": "^pr view", "after": "^pr merge", "stdout": ...}` is how the
  pull request reads as merged after `gh pr merge` and not before. Put such an entry ahead of the entry
  it supersedes.
- `merge` is `{"head": <branch>, "into": <branch>, "message": <text>}`. When the entry answers, the stub
  merges `head` into `into` on the local bare origin (a squash merge unless the call passes `--merge`
  or `--rebase`), as the hosting service would, and records the merge commit; `${merge_commit}` in any
  response's `stdout` is replaced with that commit's id. The merge is made with Git plumbing in the
  bare repository, so it needs no checkout and touches nothing else.

The chained run also writes its stub with `merge_recorded_prs`: a `pr merge` of a recorded pull request
merges its head into its base on the local origin (unless a matching `merge` entry does it), and the
pull request then reads as `MERGED` with that merge commit, so the requirements merge mode and finalize
land what they merge.

Git itself is confined to local transports: the run's environment refuses every protocol except
`file`, so an attempt to reach a network remote fails with a protocol refusal rather than
connecting, and the runner fails the exercise if the snapshot's `origin` is no longer the local
bare path after the run.

## The command

```bash
artalized-engine exercise list <pipeline> [--pack <pack>]          # names, branch, mode, inputs
artalized-engine exercise run  <pipeline> <name> [--pack <pack>]   # one exercise
artalized-engine exercise run  <pipeline> --all [--pack <pack>]    # every exercise
```

`exercise list --format json` rows carry each exercise's declared `binding_profile` (null when
unset), so a caller can select exercises by profile without reading the exercises file.

Options for `run` (`--pack` is also accepted by `list`):

| Option | Meaning |
| ------ | ------- |
| `--binding-profile mock\|default` | Run on the mock binding (scripted agents, no LLM) or the real one. Omitted, the exercise's own `binding_profile` applies, else the pipeline's declared profile. |
| `--workspace <dir>` | The workspace whose pack and binding content the run copies (default: the pipeline's directory). |
| `--format text\|json` | `json` is the canonical structured report: status, nodes ran and skipped, branch and its assertion, every check with its detail, node outputs and usage, `gh_calls`, and, when a run could not start, the engine's own diagnostics. |
| `--keep-workspace` | Keep the scratch workspace after a passing run (a failing run is always kept). A kept run also reports `baseline`: a git-only copy of the prepared repository and its origin taken before the run, so a caller (the pipeline improver's behavior trace) can diff the run's commits, refs and pushes against the state it started from. |
| `--scratch-root <dir>` | Create the scratch workspace here instead of under `<workspace>/.temp/exercises`. |
| `--no-assert` | Run and report without asserting branch or checks, for a caller that evaluates the run itself (the improver's touched-nodes-only harness). |
| `--overlay <dir>` | Copy a directory into the scratch workspace root under its own name; repeatable. |
| `--unsigned-commits` | Set `commit.gpgsign=false` in the scratch working repo and its linked worktrees, for an operator whose own git configuration signs commits. |
| `--prepare <command>` | Run a command (an executable and optional fixed arguments, split shell-style) once with the scratch working repo path appended as its last argument and as its working directory, after the snapshot, `--overlay` copies and installed workspace content are in place and before the baseline is taken: the CLI route to the library `prepare=` callback, for a caller that must set the fixture up further (deploy a framework into it, set a git option) exactly as it would for any other run in it. The command sees `ARTALIZED_EXERCISE` (the exercise name) and `ARTALIZED_EXERCISE_PIPELINE` (the pipeline file path), so one command can prepare each exercise's own recipe. A relative program path resolves against the caller's directory. Repeatable; the commands run in the order given. A preparation that exits non-zero fails the run with an error naming the command, its exit code and its output, and no engine run starts. Without the option the run is unchanged. |
| `--pack <pack>` | Run the pipeline file under the named pack's identity when the file sits outside that pack (an improver variant). The pack's binding profiles, contracts and `$ARTALIZED_PACK_ROOT` resolve as for the installed pipeline; the file itself is never copied into any pack layer. `<pack>` is the bare pack directory name (for example `reference`), not the namespaced `pack:` key. Refused when the pack is unknown, ships no `pipelines/<pipeline.id>.yaml`, or the file already sits in a different pack. `exercise run` forwards the same `--pack <pack>` option to the `artalized-engine run --run-id` worker. |
| `--pack-pipeline-id <id>` | With `--pack`: the pipeline id the pack ships that this file stands in for, when the file's own `pipeline.id` differs (the improver's touched-nodes-only harness of a pack pipeline). The pack is validated against `pipelines/<id>.yaml` instead of the file's own id. Forwarded to the worker with `--pack`. |

The exit status is 0 only when every exercise run passes. A report lists the nodes that ran and
those that were skipped; the pipeline runs headlessly against an isolated state database, so an
exercise never touches the caller's server state.

Every run gets the caller workspace's deployed framework content too -- `.artalized/`, and the
runtime paths a declared generating extension reads at run time (`runtime_paths` of its manifest
`generator` block) -- copied into the scratch repository and listed in its `.git/info/exclude`, so a script that insists on a clean working
tree sees the tree a deployed workspace would show. The engine's stdout and stderr go to files under
the scratch workspace's `.artalized/exercise-output/`, never pipes, so a node that forwards a long tool
log cannot stall the run.

The run's `HOME` is a scratch home whose `.bashrc` puts the `gh` stub first on `PATH`: a tool that runs
`gh` through an interactive shell (`bash -i`, so a shell-function wrapper resolves) re-reads `~/.bashrc`,
which would otherwise shadow the stub with the operator's real `gh`. Git identity, `XDG_CONFIG_HOME`,
`XDG_CACHE_HOME` and `XDG_DATA_HOME` keep resolving from the operator's real home, which is read from the
account database (`pwd`), never from `$HOME`: a pipeline script node's `$HOME` names a run-scoped directory outside any workspace, so a cache
resolved from it (`uv` writes `.local/share/uv/credentials`) would land in that scratch home instead of the
operator's real one.
`ARTALIZED_EXERCISE_REAL_HOME` names the real home explicitly (a hermetic test, or an account whose home is
not the working one), a value already set for any of those variables wins, and with no account entry the
lookup falls back to `$HOME`. The stub applies a
`--jq`/`-q` filter to its canned output with `jq` when one is installed, and `gh repo view --json ...`
answers a JSON object (`nameWithOwner` is `exercise/repo`).

An exercise whose script nodes call `git`, `gh` or a package installer needs the network and the
operator's package cache, which the default sandbox withholds from a script node. Run it with
`ARTALIZED_SANDBOX=disabled`; the runner leaves the engine's sandbox setting as it finds it. The
reference pack's exercises pass under the default sandbox.

A pipeline that lives in a deployed pack under `<workspace>/.artalized/` runs from its copy there,
and one in the platform's own pack source runs in place, so each keeps resolving its pack's
contracts and bindings. A pipeline file outside its pack that is run with `--pack` also runs in
place, with that pack's identity: it is never copied into the scratch repository's
`.artalized/pipelines/`, and never into the installed pack copy. Any other pipeline is copied into
the scratch workspace's `.artalized/pipelines/` beside its exercises file.

## The preparation hook

A snapshot recipe describes files, commits and branches. It cannot write the state a framework keeps
outside them -- and a scripted mock agent edits no file and answers the same
typed outputs every time. An exercise declares that state under `prepare`, and the runner applies it
in the scratch repository the run executes in, after the caller's own `prepare` callback and before
the baseline is taken; it never touches the caller's checkout. The loader validates the field when
the pipeline starts: an unknown key, a malformed entry or a branch the recipe does not declare is
refused naming the exercise.

```json
"prepare": {
  "mock_overrides": {
    "example.finish": {"outputs": {"DONE": true}},
    "example.resolve_conflicts": {
      "files": {"${CONFLICT_WORKTREE}/greet.sh": "echo resolved\n"},
      "git": [["-C", "${CONFLICT_WORKTREE}", "add", "greet.sh"], ["-C", "${CONFLICT_WORKTREE}", "${OP}", "--continue"]]
    }
  }
}
```

| Key | Meaning |
| --- | ------- |
| `refs` | A list of `{"ref", "merge_base": [<branch>, <branch>]}` or `{"ref", "content": <text>}`. Each writes the full ref name (outside `refs/heads/`) at the merge base of the two branches, or at a blob holding the text, and publishes it to the exercise's origin. The branches must be ones the recipe declares. This is how an exercise states what a tool records in git outside branches. |
| `git_identity` | `{"name", "email"}`. Sets the scratch repository's local `user.name` and `user.email`, so the commits of the recipe and the commits the run makes share one identity. A check that every branch commit was authored by `git config user.email` (the implement completion gate's commit evidence) would otherwise compare a recipe commit with the operator's own configuration. The recipe's own commits are authored as `exercise@example.invalid`. |
| `mock_overrides` | `{<mock workflow>: {"outputs", "files", "git"}}`. The key is the mock workflow of an agent node (`<pipeline>.<node>`). For this exercise alone the runner writes an overriding mock workflow into the scratch workspace's `.artalized/mock-workflows/`, which wins over the pack's. |

A mock override holds at least one of:

- `outputs` -- `{<name>: <value>}` replaces the value of each typed output the committed mock scripts, in a
  `write_output` step or in the fenced JSON block of a final-message reply, whichever the node uses, on every
  branch of the mock. An output the committed mock does not script is refused naming the exercise rather than
  ignored. This is how an exercise reaches a branch a scripted agent never takes (an escalation, a
  documentation mismatch).
- `files` -- `{<path>: <full text>}` the agent writes before it answers; the text replaces the file. A relative
  path resolves against the directory the agent started in, and `${NAME}` resolves from the `name: value`
  lines of the node's input (`${CONFLICT_WORKTREE}`, `${OP}`).
- `git` -- a list of argument lists, each run as `git <arguments>` in the agent's directory with no editor.
  This is how a scripted resolver stages the file it wrote and continues the interrupted operation. A failing
  command fails the agent.

Both effects are applied by the mock agent (see [mock-agent.md](mock-agent.md#file-effects-mock_effect)), so
the run exercises the nodes after the agent against the state a real agent leaves.

## Mocks that follow the input

On the mock binding a scripted agent answers the same way whatever it is asked unless its mock
workflow routes on the input. To drive different branches from different `trigger_inputs`, give the
mock `branches` that `contains:` (case-insensitive substring) or `regex:` match the request text,
ahead of the `default` branch. Anchor the match on text guaranteed to reach the node -- the launch
input's own sentence -- never a bare token that upstream mock output could also contain.
`packs/reference/mock-workflows/example-exercises-router.yaml` is the minimal example.

A scripted *agent* matches its upstream output, its `additional_context` and one `name: value` line per
named input the node is wired to, so `contains: "request: urgent"` routes on the `request` input and
`(?m)^identifiers:[ ]*$` matches an input left empty. An agent_router node's routing question already
interpolates its inputs, so it needs nothing further.

## Who owns the file

- **Generated pipelines.** A pipeline emitted by an extension's generator gets its exercises
  from that generator's declaration; change the declaration and re-run the generator -- never edit
  the generated `.exercises.json` by hand.
- **Hand-authored pipelines** write the file themselves, and the mock bindings that let it run.

What an exercise should cover, and what it should not, is in [pipeline-authoring.md](pipeline-authoring.md).

## Consumers

- [The pipeline improver](pipeline-improver.md#exercises) measures every change against every
  exercise of its target.
- [The demo](demo.md#example-exercises) runs the reference and demo exercises with
  `demo/scripts/run_exercises.sh`.

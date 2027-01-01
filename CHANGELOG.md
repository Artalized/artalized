## Unreleased

### Fixes

- **Doctor after an upgrade.** For a project that keeps its settings outside the repository, `artalized doctor` now names the command that brings them to the new version.

## 0.1.1 - 2027-01-01

### Fixes

- **Dependency security updates.** The server and pipeline lock newer releases of `cryptography`, `pyasn1`, `certifi` and `urllib3`.
- **Exercises in a busy engine.** Measuring a pipeline from one of its steps no longer fails when the engine has more than about a thousand files open.

## 0.1.0 - 2027-01-01

### Features

- **A public beta.** [doc/beta.md](doc/beta.md) says what the beta promises and lists its known limits.
- **Pipelines as files.** A YAML pipeline declares its steps and the order they run in. A step is a script, an AI agent, a decision, a question for a person or another pipeline. Independent steps run in parallel. Configuration errors stop a pipeline before it starts, not halfway.
- **People stay in control.** A step can ask for an approval, a choice or a conversation. Only the work that depends on the answer waits for it.
- **A server on your own machine.** It runs every pipeline, keeps a record of every run and needs no client to be connected. It listens on this machine only, unless you allow more.
- **The `artalized` command line**, `ai` for short: install packs, start and follow runs, answer their questions, schedule pipelines and check the setup with `artalized doctor`.
- **You decide what a pack may use.** A pack from others can be used once the owner of the server allowed everything its steps ask for, such as the Claude Code login or the GitHub login of this machine. `artalized pack add` and `artalized run` ask for all of it at once. Artalized's own packs, personal packs and the project's own pipelines use the Claude Code login without a grant. (REQ-SECURITY-004)
- **No surprise halfway.** A run whose AI steps have no Claude login is refused before its first step.
- **Sessions you can end.** Signing out ends the session on the server, and withdrawing an add-on ends every session it has. (REQ-BUG-045, REQ-BUG-047)
- **Setup checks.** The installer and `artalized doctor` say when the sandbox or the system's `python3` is missing, with the install command for your distribution.
- **Token use per step.** Every AI step records the tokens it used and the model it ran on.
- **A sandbox for extension code.** Steps from packs run in a bubblewrap sandbox with only the access that was granted to them.
- **Access that you choose.** Remote access admits the owner and the accounts on your list, and a website may use the server only when you name it. No step sees the state database, the project's credentials file or a program argument with a key in it.
- **See and decide who connects.** `artalized people list` shows who may sign in and who is connected now. `add`, `remove` and `sign-out` take effect at once, without a restart. They also work on the server's own machine while remote access is on, as does every other `artalized` command. When someone without access tries to sign in, the owner sees the request and allows or ignores it. (REQ-SERVER-044, REQ-SERVER-045)
- **Several people in one run.** A client learns whether the person may answer a run's questions, and who gave each answer. (REQ-SERVER-013)
- **Packs.** Pipelines are shared as versioned packs. `reference` shows every kind of step, `noop` gives a first run without an AI model, and `artalized` helps to create and optimize pipelines.
- **A public API for add-ons.** Client applications use the same versioned server API as our own client. See [doc/addon-developer-guide.md](doc/addon-developer-guide.md).
- **One package to install.** `uv tool install artalized` or `pipx install artalized` installs the server, the pipeline engine and the command line together.
- An incident closes by itself when its step succeeds in a later run. The new call `incidents.resolve_many` closes the named incidents of a project in one step, and the server pushes `incidents_closed` when incidents stop being open. (REQ-UI-070)
- A decision form can name the row key that holds the pictures of a row (`pictures`), so a review gate shows them under the row, for looking at only; a pack names the platform feature `decision_form.pictures`. (REQ-PIPELINE-129)
- `artalized project list` prints the name, id and workspace of every registered project, or a JSON array with `--json`; the id is the one `artalized allowlist --project` takes. (REQ-CLI-040)
- `artalized runs continue`, also with `--dry-run`, lists the settings whose current value differs from the one the continuation carries over from its source run, or says why they could not be compared. (REQ-PIPELINE-155)
- An `agent` node can read its prompt from a file with `prompt_file:`, a pack address or a path in the workspace. The file is checked when the pipeline starts. (REQ-PIPELINE-074)
- A pipeline step has no CPU, wall-clock or memory limit unless you set one with `ARTALIZED_SANDBOX_CPU_SECONDS`, `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS` or `ARTALIZED_SANDBOX_MEMORY_MB`; set them when you run packs of others. (REQ-PLATFORM-087)
- `artalized pipeline-audit <pipeline>` audits a pipeline over its last runs, free of model cost, and `artalized deep-audit` judges chosen nodes with a model after you approve the plan. (REQ-PIPELINE-151, REQ-PIPELINE-152)
- When the machine runs out of memory, the kernel ends a step and not the Artalized server, and the step fails with a reason that says so where it has a control group of its own. (REQ-PLATFORM-087)
- The generated artalized skill now continues a run with `artalized runs continue <run-id> --detach` and warns the assistant that ending an attached `artalized run`, `runs attach` or `runs continue` with Ctrl-C or SIGTERM cancels the run. (REQ-CLI-039)
- Agent Watchdog repair now reaches pack-local modules a node script imports, patching a defective deep module and re-running from a shadow pack tree. (REQ-PIPELINE-148)
- artalized doctor reports a pack whose declared supported_build_identity range or recorded build commit does not match the deployed tool build, with no server needed and no repair under --fix (REQ-CLI-033)
- A folder the owner links into a project with an untracked symlink is now readable and committable by sandboxed steps, including the linked repository, from the project, its step home and linked worktrees. (REQ-PIPELINE-154)
- Added the artalized project pipelines command, with --json, to list a project's registrations with name, pipeline_config, status and registration state. (REQ-SERVER-043)
- A pack manifest or generator can declare `requires` platform features; install, generation and `artalized doctor` refuse or report a pack whose required features the platform lacks, and `platform_features()` lists the supported ones. (REQ-PLATFORM-082)
- Add an in-process `gemma` assistant backend that runs text-only agent nodes on Gemma 4 via OpenAI-compatible endpoints (Ollama, vLLM), with streaming, usage recording, persistent multi-turn session history, forks, and fail-fast endpoint errors. (REQ-PIPELINE-101)
- Each node execution now records its workspace change (files changed, commits, attribution), marked not attributable when executions overlap on one workspace. (REQ-PIPELINE-151)
- The engine runs git on the host in a step's workspace without the programs that workspace's git config names (`core.fsmonitor`, content filters, external diff), so a sandboxed step can no longer start a program outside its sandbox that way. Replaying a recorded run follows the same rule.
- Add the `example-recommended-default` reference pipeline demonstrating a gate's recommended default (REQ-CLI-037)
- Refuse a gemma-bound pipeline at startup when a node tier is unmapped, the API key variable is unset, or the endpoint is unreachable or does not serve the resolved model. (REQ-PIPELINE-102)
- The `gemma` backend runs `agent_router` nodes: it sends the full decision prompt, requests a schema-constrained answer (one plain-text retry when the endpoint answers HTTP 400 or 422), and accepts only an exact declared branch key, otherwise failing with the raw reply quoted. (REQ-PIPELINE-105)
- `artalized:review-changes` reviews your latest change with AI, asks which of the proposed fixes you want and applies those; the quick start now runs it instead of `noop:test`. (REQ-PLATFORM-076)
- `incidents.list` and `incidents.resolve` accept an optional `project_id` and then see only that project's incidents, and each incident names its run's pipeline as `run_pipeline_id`. (REQ-BUG-016)
- The reference pack ships the `example-group` pipeline, which isolates the `group` construct with one nested group. (REQ-UI-131)
- The owner can upgrade a registered server from the client with the `server.upgrade` call: it installs the newest version, restarts the service and puts the previous version back when the new one does not answer. No new run starts meanwhile. (REQ-PLATFORM-081)
- Deep-audit verdicts are stored per node definition with the executions they rest on and are reused until the definition changes or a re-judge is requested. (REQ-PIPELINE-152)
- New public server verb `runs.fix` (capability `trigger`) starts the first-party `artalized/run-fix-helper` pipeline for a failed run as a run of its own, so add-on clients get the same helper and its token usage stays off the failed run. (REQ-PLATFORM-083)
- The read-only server call `deep_audit.list` returns a pipeline's newest deep audits and, per node, the deep verdicts of its current definition. (REQ-UI-138)
- Edges in the `runs.dag` snapshot carry a `kind` (`data`, `conditional` or `retry`), with `when` on conditional edges and `max_attempts` on retry edges; the fields are additive, and `source` and `target` are unchanged. (REQ-BUG-038)
- Headless Chromium starts in a step, and a step that uses too much memory is ended as a whole with the reason `memory`, while the server and other runs continue. (REQ-BUG-041)
- A sandboxed `script` node that fails with exit code 127 now names the missing tool, the folder it is in on the host and the exact `artalized project tools approve` command. (REQ-BUG-043)

### Internal

- The CLI is commands only: the full-screen interface and its `textual` dependency are removed before the first release, and `artalized` with no command prints the help. (REQ-CLI-040)
- Everything is open source under the Apache License 2.0, the Flutter client included.
- The `script_with_context` node type is removed before the first release; an `agent` node with `prompt_file:` replaces it, see [doc/nodes/agent.md](doc/nodes/agent.md). (REQ-PIPELINE-074)

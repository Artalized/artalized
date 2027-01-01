# Assistant backends

How the pipeline engine drives a coding assistant, and how to add one. The code lives in
`pipeline/artalized_pipeline/assistant_backends/`.

## Purpose

The pipeline engine used to compare `ai_tool` names (`claude`, `noop`, `scripted`,
`artalized-mock-agent`) at many sites. An assistant backend replaces those comparisons with one
contract: a backend owns everything specific to one assistant (its CLI argv or SDK calls, session
handling, model-tier resolution, sandbox needs) and declares capability flags the engine reads.
The runner keeps the services every backend shares: sandboxed process launch, MCP config, and
chunk and usage persistence.

A Cursor backend is out of scope for this contract's first delivery; the contract exists so that
one can be added without editing the engine.

## Interface members

`AssistantBackend` (`base.py`) has a `name`, a `capabilities` value and three required entry points:

| Entry point | Returns |
| --- | --- |
| `run_agent_node(AgentInvocation)` | `(output, session_id)` |
| `run_agent_router_node(AgentRouterInvocation)` | the chosen branch key |

Optional hooks, each with a neutral default:

| Hook | Purpose |
| --- | --- |
| `validate_binding(config, workspace_root, errors)` | Append backend-specific binding problems at startup. |
| `resolve_model_id(logical, model_mapping)` | Map a logical tier (`sonnet`, `haiku`) to a model id. |
| `sandbox_runtime_paths()` | Extra host paths the assistant needs readable in the sandbox. |
| `sandbox_executables()` | Executables the sandbox must expose, by command name. |
| `credential_env(...)` / `credential_paths(env)` | Credential grant environment and the writable paths it created. |
| `thinking_env(budget)` / `cache_env(...)` / `agent_router_cache_env(...)` | Reasoning and prompt-caching environment. |

The invocation dataclasses carry the node, pipeline config, workspace, model mapping, predecessor
session id, and run identifiers. `assemble_prompt()` builds the prompt text, so an in-process
backend needs no prompt logic of its own.

## Capability flags

`BackendCapabilities` fields, and the engine behavior each drives:

| Flag | Default | Engine behavior |
| --- | --- | --- |
| `records_sessions` | `True` | The engine threads `predecessor_session_id` into `shared` and `fork` nodes and stores the returned session id. When `False`, no session is recorded or resumed. |
| `requires_agent_directory` | `True` | Startup checks that each resolved node has an agent directory in its pack. |
| `supports_session_control` | `False` | Session-control operations (resume, fork of a recorded session) are offered only to backends that set it. |
| `grants_oauth_session` | `False` | The runner grants the host OAuth session to the sandboxed process through `credential_env`. |
| `execution` | `"subprocess"` | `"in_process"` marks an SDK-style backend that launches no process. |

## Registration

`registry.py` keeps the name-to-backend map:

- `register_backend(backend, replace=False)` and `unregister_backend(name)`.
- `get_backend(name)` is strict and raises `UnknownAssistantBackendError`.
- `registered_backend_names()` returns the sorted names.
- `registered_backend(backend)` is a context manager for tests.

The built-ins (`claude`, `gemma`, `noop`, `scripted`, `artalized-mock-agent`) register when the package is
imported. The registry is engine-internal: pack-shipped backends are deferred.

Startup validation resolves `ai_tool` from the binding file, or from the pack manifest when the
binding omits it, and refuses a value naming no registered backend before any node runs:

```
pipeline '<id>': ai_tool '<value>' (from binding file) names no registered assistant backend; registered backends: artalized-mock-agent, claude, gemma, noop, scripted
```

The layer is `binding file` or `pack manifest`. Execution-time lookups for names that never pass
startup validation (direct runner calls in unit tests) use `resolve_backend_for_execution`, which
falls back to a Claude-shaped CLI backend with the Claude-only capabilities off.

## Subprocess and in-process backends

`ClaudeCodeBackend` (`claude_code.py`) is the subprocess reference: it builds the `claude` argv,
parses stream-json output, and grants the OAuth session. `ClaudeCompatibleCliBackend` reuses it for
a CLI that speaks the same argv.

`InProcessBackend` is the SDK reference. Implement one method; the base class assembles the
request and wires chunks and usage to the runner's persistence:

```python
class FakeSdkBackend(InProcessBackend):
    name = "fake-sdk"
    capabilities = BackendCapabilities(
        execution="in_process", records_sessions=True, requires_agent_directory=False
    )

    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        sink.emit_chunk("stdout", f"thinking about {request.node_id}")
        sink.record_usage(NodeUsage(input_tokens=100, output_tokens=10))
        session_id = request.predecessor_session_id or "sess-1"
        return TurnResult(output=f"done:{request.node_id}", session_id=session_id)
```

The end-to-end test `pipeline/tests/e2e/test_in_process_backend_e2e.py` runs a two-node
shared-context pipeline on such a backend without touching the engine. Chunk `kind` values are the
stream names the store accepts: `stdout`, `stderr` and `headline`.

## Messages API backend

`MessagesApiBackend` (`messages_api.py`) is a built-in `InProcessBackend` over the official
`anthropic` SDK. It serves a node that declares `single_shot: true` (REQ-FEATURE-004) as one
Messages API request carrying only the node's own prompt. It is not registered under an `ai_tool`
name: the runner reaches it only through per-node routing, so a binding never selects it for a whole
pipeline. A single-shot node routes to it only under `ai_tool: claude` with a credential; the
`mock` binding keeps the mock backend and a missing credential falls back to Claude Code with a
notice.

- **Credential**: `resolve_messages_api_key` reads `ARTALIZED_MESSAGES_API_KEY`, else
  `ANTHROPIC_API_KEY`, from the server process environment only. It never reads a workspace file,
  never grants the key to a node, and never writes it to output, errors or logs. A Claude Code node
  never sees it.
- **Billing**: the request is billed to that API key, not to the Claude subscription a Claude Code
  node runs on. Usage (input and output tokens) is recorded against the node run.
- **Errors**: an API error, a missing model or a missing key fails the node with a message that
  names the node and the cause, never the key. There is no automatic re-prompt for a malformed
  answer (output retry budget 0).
- **Record**: each routed node run stores `served_by` (`messages_api` or `claude_code_fallback`).
- **Output persistence (intended exception)**: the backend has no MCP tool channel, so
  `single_shot.persist_outputs` writes the parsed answer through `state.write_node_outputs`, the same
  helper the MCP `write_output` tool uses, and therefore depends on the state store. This is the one
  backend that persists its own outputs; the shared helper keeps the stored layout identical.

## Message Batches backend

`MessagesBatchBackend` (`messages_batch.py`) serves a node that declares `single_shot: true` and
`batch: true` (REQ-PIPELINE-131) through the Anthropic Message Batches API, which answers Messages
API requests at half price within 24 hours, most within an hour. It reuses the single-shot prompt
and output persistence of the previous section, so a batch request carries exactly the message a live
single-shot call would, and it routes the same way: only under `ai_tool: claude` with a credential.
Under the `mock` binding the node runs on the mock backend with no network call and no wait.

- **One job**: a `BatchJobCoordinator` collects every invocation of the node in a run, one request
  per invocation with the node run id as its `custom_id`, and submits them as one job. In a parallel
  fan-out a branch that reaches the node gives up its `max_parallel` slot, and the job is submitted
  once every branch has reached the node or ended. A node inside a `concurrency: sequential` fan-out
  is refused at startup.
- **The waiting run**: the job is recorded in the `batch_jobs` table with its submission time, the
  node runs go to `waiting_for_batch`, and the engine finishes the other work it can and ends. The
  run moves to `waiting`, which holds no engine worker and no run-lane slot, so a run queued on the
  same lane starts, and the wait does not count against the execution timeout. The wire reports the
  node run's `batch_submitted_at`, from which a client shows the age.
- **Polling**: a server-side poller retrieves each open job every 60 seconds (override with
  `ARTALIZED_BATCH_POLL_INTERVAL_SECONDS`). A failed status check is logged and retried at the next
  interval without failing the run. When the job has ended the run resumes with the engine respawned
  for the same run id; if its lane is at its cap it resumes first in line once a slot frees, whatever
  the lane's `on_cap_reached` policy, and never cancels another run.
- **Results**: each answer is matched to its invocation by `custom_id`, never by position. A request
  the API returns as errored, cancelled or expired fails that invocation's node run alone with the
  API's reason; every other answer is persisted, and the fan-out's `policy` decides what the region
  does next. Each succeeded request records its usage (tokens, served model, no cost figure) against
  its node run, which stores `served_by: messages_batch`, so a cost derived from the ledger applies the
  batch rate.
- **Limits**: a node whose requests exceed one batch's limit (100,000 requests or 256 MB) fails
  before submitting, naming the limit. A batch request cannot stream.
- **Restart safety**: a recorded job is never resubmitted. After a server restart the poller picks up
  the open jobs, and the engine resumes each waiting node from the answers of the job it already
  submitted.
- **Cancel**: cancelling a run cancels each of its open jobs through the batch API and ends its
  waiting node runs `cancelled`.
- **Credential**: the same server-environment-only resolution as the Messages API backend
  (`ARTALIZED_MESSAGES_API_KEY`, else `ANTHROPIC_API_KEY`); startup refuses `batch: true` under
  `ai_tool: claude` without one rather than running the node live at full price, and the key is never
  written to output, errors or logs. Under the `claude` binding the batch is billed to that API key.
- **Errors**: an SDK error on submission or retrieval fails the node with the SDK message and never
  falls back to a live call.

## Gemma backend

`gemma` (`gemma.py`) is an in-process backend for Gemma 4 served on a local OpenAI-compatible
endpoint (Ollama, vLLM). It declares `execution=in_process`, `records_sessions=True` and
`requires_agent_directory=False`, so `ai_tool: gemma` passes engine startup validation with no engine
change, and the backend's own startup check (below) then verifies the endpoint and models.

- **Request**: `POST {endpoint}/chat/completions` over plain HTTP with `stream: true`; no vendor SDK.
- **Tier resolution**: the node's effective tier is looked up in the `gemma` section of
  `.artalized/llm_model_mapping.json` (see [configuration.md](configuration.md#the-gemma-section)),
  and the Gemma id found there is sent as the request's `model`. The platform's Claude id is never
  sent. A node whose tier is missing from the section, or that declares no tier, is refused at
  startup naming the node and the tier; there is no default model.
- **Endpoint resolution**: per call, `ARTALIZED_GEMMA_ENDPOINT`, then the section's `endpoint`, then
  `http://127.0.0.1:11434/v1`. The turn requests and the startup check use the same URL.
- **Credential**: when the section names `api_key_env`, every request carries
  `Authorization: Bearer <value of that variable>`; without it, no `Authorization` header is sent.
  The key is read from the server environment only and never appears in an error, a node failure
  reason or a log line. An unset or empty variable refuses startup, naming the variable.
- **Startup check**: for a pipeline bound to `ai_tool: gemma`, `validate_binding` issues
  `GET {endpoint}/models` within the 10-second connect timeout. An unreachable endpoint or a non-2xx
  answer refuses the pipeline, naming the endpoint and the error or status. A resolved model id that
  is not among the listed ids refuses it, naming the id, the tier and the endpoint. The refusal
  happens before any node runs, so the run records no node run. The probe is skipped when a tier or
  credential error already exists, and it runs wherever the pipeline is validated (registration, pack
  readiness), one request per validation. Ids are compared exactly: write each id exactly as
  `/models` lists it (for example Ollama's `gemma4:e4b`, including any tag the endpoint lists).
- **Streaming and usage**: each delta is emitted as a stdout chunk; the endpoint's `prompt_tokens`,
  `completion_tokens` and served model are recorded on the usage ledger. A reply with no usage block
  records the invocation as usage-unreported (`usage_reported = 0`) and the node still completes.
- **Sessions**: the message history is kept in the identity store (table `assistant_session_messages`,
  engine-only) keyed by session id. A `shared` turn resumes its predecessor's id; a `fork` turn gets a
  new id seeded with a copy of the predecessor's history; a restart loses nothing.
- **`agent_router` nodes**: the prompt holds the node's `additional_context` question, every branch key and
  the node's resolved inputs (always embedded, since a Gemma turn has no `read_input` tool); the
  pipeline context is prepended only when the turn starts a new session, and a `shared` turn carries
  its predecessor's earlier messages. The request carries a `response_format` of type `json_schema`
  (an object with one required string `branch` constrained by `enum` to the declared keys). When the
  endpoint answers HTTP 400 or 422 the backend retries once without `response_format` and validates
  the whole reply text instead; any other failure fails the node with no retry. The decision is
  trimmed of whitespace and one pair of surrounding quotes and must equal one declared key exactly
  (case-sensitive, no substring match); anything else fails the node naming it, the declared keys
  and the raw reply.
- **Failures**: a non-2xx response, a refused connection or a stream idle for the read timeout
  (default 120 seconds, plus a 10-second connect timeout) fails the node with the endpoint and the
  status or error in the reason.

## Model tiers

Each backend resolves its own tiers through `resolve_model_id`. The Claude backend starts from the platform default ids and applies
`.artalized/llm_model_mapping.json` as an override; a declared tier is not proof of the model served.

## Sandbox expectations

Under the "Untrusted by Default" principle a subprocess backend runs sandboxed and
least-privilege. It declares what it needs through `sandbox_runtime_paths()` and
`sandbox_executables()`; nothing else is readable or executable. An in-process backend runs in the
engine's own process and must not perform ambient filesystem, network or secret access beyond what
its own SDK requires.

## Built-in backends

`noop`, `scripted` and `artalized-mock-agent` live in `builtin.py`. They record no real sessions
and replace the former name checks in the runner and engine. The mock agent and its workflow files
are described in [mock-agent.md](mock-agent.md).

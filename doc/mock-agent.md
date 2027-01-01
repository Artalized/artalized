# Mock Agent

`artalized-mock-agent` is a deterministic AI tool that executes YAML-configurable scenario scripts
instead of calling a real language model. It satisfies the same pipeline node interface as a real
agent — streaming output to stdout, calling MCP tools over stdio, and writing final output to a
file — while remaining reproducible and cost-free. Its primary uses are CI regression testing and
demo pipeline execution.

---

## How it fits in the pipeline

A pipeline node that would normally call a real AI tool declares:

```yaml
type: agent
skill: mock:review
ai_tool: artalized-mock-agent
```

The pipeline engine invokes:

```bash
artalized-mock-agent \
  --skill mock:review \
  --input  /path/to/input.txt \
  --output /path/to/output.txt \
  --mcp-config /path/to/mcp.json
```

The mock agent resolves `mock:review` to a scenario YAML, streams its configured stdout lines,
evaluates the input against branch conditions, and executes the matching branch's MCP tool calls —
then exits 0. The engine sees the same artifacts a real agent would produce.

---

## Installation

The mock agent is a standalone Python package under `mock/`. Install it alongside the server:

```bash
cd mock && uv pip install -e .
```

This registers the `artalized-mock-agent` entry point on `PATH`.

---

## CLI flags

| Flag | Description |
|---|---|
| `--skill mock:<name>` | Scenario to execute. Must use the `mock:` prefix. |
| `--input <path>` | Path to the input file (user message or upstream node output). |
| `--output <path>` | Path where the final output is written. |
| `--mcp-config <path>` | Path to the MCP server config JSON (same format as Claude MCP config). |

---

## Scenario YAML format

Scenarios live under `mock-workflows/<name>.yaml` in the working directory, or in the
`.artalized/mock-workflows/` of a deployed workspace. A pack ships its own in its
`mock-workflows/` directory. The `mock:` skill prefix is stripped and
`<name>` is used as the filename.

### Top-level fields

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | string | required | Human-readable name for the scenario. |
| `description` | string | `""` | Explanation of what the scenario simulates. |
| `stdout` | list of strings | `[]` | Lines printed to stdout progressively to simulate thinking output. |
| `stdout_delay_ms` | integer | `100` | Milliseconds between successive stdout lines. |
| `branches` | list of branch objects | `[]` | Conditional execution paths evaluated against the input content. |

### Branch conditions

Each branch has exactly one condition key:

| Condition | Matches when |
|---|---|
| `contains: <string>` | Input content contains the string (case-insensitive). |
| `regex: <pattern>` | Input content matches the regex pattern. |
| `default` | Always matches. Used as a fallback. |

Branches are evaluated in declaration order. The first match is executed. If no branch matches and
no `default` is present, the agent exits non-zero.

### Branch steps

Each step under a branch invokes one MCP tool:

```yaml
steps:
  - tool: write_draft
    args:
      type: variables
      variables:
        decision: "approved"
```

Supported tools: `write_draft`, `write_output`, `signal_confidence`, `write_feedback_item`,
`human_input`. These are called over the stdio MCP server exactly as a real agent would call them.

`human_input` requires the MCP server to run with `--interactive`, which the pipeline engine
passes automatically for an `interactive: true` agent node. The call blocks until a human
resolves the request through the monitor, then returns the human's reply. The reply text is
captured and exposed to later steps as the `${human_response}` template variable. A scenario may
call `human_input` multiple times to hold a multi-turn dialogue; the most recent reply wins.

### Template variables

String values in `args` support three substitution variables:

| Variable | Replaced with |
|---|---|
| `${input}` | Full content of the `--input` file. |
| `${input_preview}` | First 100 characters of the input. |
| `${human_response}` | Reply text from the most recent `human_input` call (empty before the first call). |

### Multi-turn dialogue example

```yaml
name: greet
description: Asks the human two questions and echoes their answers.
branches:
  - default: true
    steps:
      - tool: human_input
        args:
          prompt: "What is your name?"
      - tool: human_input
        args:
          prompt: "Where would you like to travel?"
      - tool: write_output
        args:
          name: "processed_output"
          value: "Planning a trip to ${human_response}."
```

---

## Complete scenario example

```yaml
name: review
description: >
  Simulates an AI code review. Supports multi-turn HITL dialogue:
  an "approve" message routes to the approved branch; other messages
  write a pending draft with notes.
stdout_delay_ms: 80
stdout:
  - "Reviewing changes..."
  - "Checking for regressions..."
  - "Review complete."
branches:
  - contains: "approve"
    steps:
      - tool: write_draft
        args:
          type: variables
          variables:
            decision: "approved"
            notes: "All checks passed. Ready to proceed."
      - tool: write_output
        args:
          name: "processed_output"
          value: "Review approved. Changes are acceptable."
  - default: true
    steps:
      - tool: write_draft
        args:
          type: variables
          variables:
            decision: "pending"
            notes: "Review in progress for: ${input_preview}"
      - tool: write_output
        args:
          name: "processed_output"
          value: "Review pending. Awaiting approval for: ${input_preview}"
```

---

## Multi-turn HITL dialogue

The mock agent is stateless — it holds no session between invocations. Each user message in a
HITL conversation causes the server to re-invoke `artalized-mock-agent` with the latest message as
`--input`. The scenario re-evaluates its branches on every invocation, so successive messages
naturally route to different branches:

1. First invocation: input is generic → default branch → writes a pending draft
2. Second invocation: input contains "approve" → approve branch → overwrites draft with approved state

No changes to the scenario file or the executable are required to support multi-turn dialogue.

---

## Agent router node scenarios

For `agent_router` node types (which route the pipeline by branch key), the scenario emits the branch key
via `write_output` or as a stdout line. No draft is needed:

```yaml
name: decide
description: Agent router node that always routes to "approved".
stdout:
  - "approved"
branches:
  - default: true
    steps: []
```

---

## Shipped mock workflows

The mock workflows of the demo pipelines are in `demo/mock-workflows/`; a pack ships its own in
`packs/<pack>/mock-workflows/`.

---

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success — matching branch found and all steps completed. |
| `1` | Error — unknown scenario, invalid skill format, no matching branch, or MCP tool failure. |

---

## Unit tests

```bash
cd mock && uv run pytest tests/ -q
```

Integration tests that exercise the full `mock-agent → MCP server → SQLite` path:

```bash
cd server && uv run pytest tests/integration/test_mock_agent_e2e.py -v
```

---

## File effects (`mock_effect`)

A scenario step whose `tool` is `mock_effect` is applied by the mock agent itself, not sent to the MCP
server, so a scripted agent can leave the file effect its real counterpart leaves. The generator emits one
for each file a flat workflow's agent unit declares under `mock_effect.files` (REQ-EXTENSION-123).

| Arg | Meaning |
| --- | --- |
| `path` | The file. `${NAME}` is resolved from the `name: value` lines of the node's input. |
| `base` | The checkout a relative `path` is resolved against (when absent, the directory the agent started in: the node's `working_directory`); ignored when it is empty or unresolved. |
| `sections` | `## <section>` headings the file gains when it lacks them (each with one placeholder line). |
| `frontmatter` | Keys set in the file's frontmatter, creating the block when absent. |
| `content` | The file's full text, replacing whatever it held (a resolved conflict). When present, `sections` and `frontmatter` are not applied. |
| `git` | Instead of a file: a list of argument lists, each run as `git <arguments>` in the directory the agent started in, with `GIT_EDITOR=true`. A failing command exits the agent non-zero with the reason on stderr. |

An exercise's `prepare.mock_overrides` (see [exercises.md](exercises.md#the-preparation-hook)) writes `content` and `git` steps
into an overriding mock workflow, so a scripted agent can leave what a real one leaves: the resolved file, staged and continued.

A `sections` or `git` value that is not a list, or a `frontmatter` value that is not a mapping, exits the agent
non-zero with the field's name on stderr; nothing is written. So does a step that names neither a `path` nor `git`
commands, with that reason.

A missing file is created; an existing file keeps every line the effect does not name.

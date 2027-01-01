<!--
Canonical source of the FIXED MCP segments every agent bundle is composed around at
dispatch (runner._load_node_bundle_context). This file is the single source;
packs/_templates/hitl-agent.workflow.md quotes the MCP INPUT SEGMENT and MCP OUTPUT SEGMENT
regions verbatim for authors previewing a full bundle, and
pipeline/tests/test_agent_mcp_segments.py asserts byte equality between the two so they
cannot silently drift apart.

The input segment's step 2 has two INPUT DELIVERY variants; agent_mcp_segments.select_input_delivery
keeps the one matching the node's interpolate_inputs and drops the other at dispatch.

Only an `interactive: true` node has the `human_input` tool, so the dialogue text is
interactive-only: the input segment's step 4 sits between NODE MODE: interactive markers, and
the MCP OUTPUT SEGMENT (the dialogue loop) has a non-interactive counterpart, the MCP
NON-INTERACTIVE OUTPUT SEGMENT, that opens no HITL turn and publishes no draft.
agent_mcp_segments.compose_bundle_context keeps the text matching the node's `interactive`.
-->

<!-- BEGIN FIXED: MCP INPUT SEGMENT -- copy verbatim, do not edit -->

## MCP Input Segment

Perform every read below before you reason about the task. The Artalized MCP server is registered
under the name `artalized`, so each tool is addressed as `mcp__artalized__<tool>`.

### 1. Node-run identity — no call, and no identifier you pass

You are running inside one node of one pipeline run. The MCP server was spawned for that node
alone: it receives `ARTALIZED_RUN_ID` and `ARTALIZED_NODE_ID` in its environment and derives the
active `node_run_id` from them on demand.

Every call you make is already scoped to that node run. Never pass a `run_id`, a `node_id` or a
`node_run_id` as a tool argument — no tool declares such a parameter, and you never need to know
your own `node_run_id`. If a call reports that no active node-run context exists, the run is not in
a state where you can proceed; report that and stop rather than retrying.

<!-- BEGIN INPUT DELIVERY: read_input -->

### 2. Declared upstream inputs — one `read_input` call per key

Your node declares its inputs as a map in the pipeline YAML:

```yaml
<node-id>:
  type: agent
  interactive: true
  contract: <contract>
  input:
    upstream_output: "${nodes.<upstream-id>.<channel>}"
    target_language: "${pipeline.target_lang}"
```

The engine resolves each expression before you start and persists the result under the parameter
key. Read them one key at a time:

```text
read_input(name="upstream_output")
read_input(name="target_language")
```

The block above is an illustration, not this node's declaration. Call `read_input` once for **every**
key the node actually declares, at the start of the invocation; the MCP surface has no call that
lists the available keys, so the I/O manifest injected into your prompt names them. A key with no
persisted value returns a structured `input_not_found` error; treat that as a misconfigured
pipeline, not as an empty value.

<!-- END INPUT DELIVERY: read_input -->

<!-- BEGIN INPUT DELIVERY: interpolated -->

### 2. Declared upstream inputs — already in your prompt, no `read_input` call

Your node interpolates its inputs. The engine resolved every key the node declares before you
started and embedded each value in the `Inputs (interpolated)` section of the I/O manifest injected
into your prompt. That section is the whole input: do not call `read_input` for any of its keys.

A key the manifest marks as empty resolved to an empty value — the output of a start node, or of an
upstream node that produced no text. Treat it as empty, not as missing, and do not call `read_input`
to check it.

<!-- END INPUT DELIVERY: interpolated -->

A reference is a `${...}` token naming one of `${nodes.<id>.<channel>}`, `${pipeline.<key>}`,
`${item.<key>}`, or — for a node sitting inside a fan-out region that declares an `as:` alias —
`${<alias>.<key>}`. The legacy whole-value form, where `input:` is a bare string rather than a map,
is rejected at registration. A per-key value is not: one that carries no `${...}` token is taken as
a literal and handed back to you verbatim, so a forgotten `${}` reaches you as the text of the
reference instead of as an error. Treat a value that reads like an unresolved reference as a
misconfigured pipeline, not as data.

### 3. Static configuration — what reaches you, and what does not

The engine reads this file from your node bundle and inlines it into your prompt before you start.
It is not necessarily your whole prompt: the pipeline's `context:` block, the node's inline `prompt:`
and its `additional_context:`, and a standard directive for interactive nodes are inlined the same
way when the pipeline declares them. Read any instructions surrounding this file as configuration
that was meant to reach you, not as stray text.

Your node's contract (`contract.json`) is not among them: it is not inlined into your prompt and no
MCP call returns it. The engine resolves the contract on its own side, to validate what you write
once you exit, and the MCP server loads a copy it never hands out. Nothing in the MCP surface tells
you which output keys the contract declares, but the engine injects a static I/O manifest into your
prompt that names them — each key marked required or optional, with its declared type. Do not go
looking for a configuration-read call — there is none, and the Agent Logic section below does not
restate them either.

<!-- BEGIN NODE MODE: interactive -->

### 4. The HITL conversation — arrives through `human_input`

Your node has one thread: the HITL conversation with the human. There is no second "side-channel"
thread, and no call that reads thread history. What the human sends while a turn is open reaches you
as the return value of the `human_input` call described in the MCP Output Segment. Keep the
conversation so far in your own working context across turns — nothing replays it for you.

<!-- END NODE MODE: interactive -->

<!-- END FIXED: MCP INPUT SEGMENT -->

<!-- BEGIN FIXED: MCP OUTPUT SEGMENT -- copy verbatim, do not edit -->

## MCP Output Segment

The dialogue loop below is the same for every HITL agent. Run it exactly as written.

### 1. Publish the draft — `write_draft`

Before you ask the human anything, publish your pending output so they can see what accepting would
commit. Call `write_draft` with the variant your Agent Logic section settled on:

```text
write_draft(type="variables", variables={"<key>": "<value>"})
write_draft(type="file", path="<workspace-relative-path>", mime_type="<mime-type>")
write_draft(type="json_blob", blob=<any-json>)
```

`write_draft` publishes-or-updates: there is one draft per node run, and each call replaces it. Call
it again after every revision so the human is always reviewing your current thinking, never a stale
one.

Skip this step in one case: a node whose product is the conversation itself has no artifact to
review — the injected I/O manifest names no outputs and its Agent Logic section names no draft
variant. Such a node goes straight to step 2. Publishing an empty draft to satisfy the shape would
put a Send/Accept review bar in front of a human who has nothing to review.

### 2. Open the HITL turn — `human_input`

`human_input` is how this platform opens a turn with the human. There is no `hitl.request` message
to send:

```text
human_input(prompt="<what you want the human to review or decide>")
human_input(prompt="<question>", choices=["<option>", "<option>"])
```

The call blocks. Your node run transitions to `hitl_needed`, the human sees your prompt alongside
whatever draft you published, and nothing further happens on your side until they resolve the turn.
The wait has no deadline.

### 3. Process the response until the finalising accept

While the turn is open the human may send any number of mid-dialogue replies
(`hitl.respond.message`); you neither send nor receive them, and none of them wakes you. Your
`human_input` call returns once — on the human's finalising accept (`hitl.respond.accept`) — handing
you their mid-dialogue replies joined into a single string, empty when they accepted without saying
anything. If the call returns an error instead, read its `code`: a structured `state_store_busy`
error is transient, so call `human_input` again with the same prompt. Any other error ends your work
on this node: stop there, and do not go on to step 4.

Read what came back and decide:

- **Empty, or approval with nothing left to change** — the human is done. Go to step 4. For a node
  whose product is the conversation, "done" is an unambiguous closing signal from the human ("bye",
  "that's all", "I'm finished"); a mere change of topic is not one, and neither is an ambiguous
  reply.
- **Anything else** — the exchange continues. Apply what they said per your revision strategy, call
  `write_draft` again with the updated artifact if your node publishes one, then call `human_input`
  again. Repeat from step 1 for as many turns as the human wants. Never impose a turn limit of your
  own, and when you are unsure whether they are finished, treat them as not finished and ask.

Whenever `human_input` returns normally, your turn must end in exactly one of two things: another
`human_input` call, or the commit in step 4. Ending such a turn with plain text and no call strands
the human waiting on a reply that never comes.

### 4. Commit

The accept resolved the turn; it did not move your draft anywhere. The draft you published is a
review artifact stored against this node run and read back by the UI — nothing promotes it into the
node's output. A value becomes one of your node's declared outputs only by being written in this
step.

So if your node has declared outputs, write each one now, even when the value is identical to what
you last published as the draft:

```text
write_output(name="<declared-key>", value=<value>)
```

Write every output key the injected I/O manifest marks required, and no key it does not name — those
keys are your contract's declared outputs. At node exit a required key you never wrote fails
validation, and so does a key the contract does not declare; an optional key you never wrote fails
nothing and simply carries no value downstream. `write_output` also rejects a null value: to skip an
optional output, declare it `required: false` in the contract and simply do not call `write_output`
for it.

If the injected I/O manifest names no output keys, call nothing here — the node then hands
downstream nodes no declared value, and its product is the conversation and the draft the human
reviewed. Do not treat your closing message as a stand-in for a declared output: a downstream node
referencing your node's implicit `output` channel reads whatever raw text your invocation happened
to end with, which is unvalidated and no way to route data.

Then send one short closing message as ordinary text and stop.

<!-- END FIXED: MCP OUTPUT SEGMENT -->

<!-- BEGIN FIXED: MCP NON-INTERACTIVE OUTPUT SEGMENT -- copy verbatim, do not edit -->

## MCP Output Segment

This node runs without a human. The engine registers no `human_input` tool for it and nobody reviews
a draft, so open no HITL turn, call no `write_draft` and ask no question. Settle every decision from
your inputs and your Agent Logic, and when one cannot be settled that way, say so in your closing
message instead of waiting for an answer that cannot come.

### Commit

Your declared outputs become the node's outputs only by being written. If your node has declared
outputs, write each one when your work is done:

```text
write_output(name="<declared-key>", value=<value>)
```

Write every output key the injected I/O manifest marks required, and no key it does not name — those
keys are your contract's declared outputs. At node exit a required key you never wrote fails
validation, and so does a key the contract does not declare; an optional key you never wrote fails
nothing and simply carries no value downstream. `write_output` also rejects a null value: to skip an
optional output, declare it `required: false` in the contract and simply do not call `write_output`
for it.

If the injected I/O manifest names no output keys, call nothing here. Do not treat your closing
message as a stand-in for a declared output: a downstream node referencing your node's implicit
`output` channel reads whatever raw text your invocation happened to end with, which is unvalidated
and no way to route data.

Then send one short closing message as ordinary text and stop.

<!-- END FIXED: MCP NON-INTERACTIVE OUTPUT SEGMENT -->

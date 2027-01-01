# example-shared-session

Shared-session preamble: what all of this pipeline's nodes need to know is sent to the model a single
time, with the first LLM call, so no node's own prompt has to repeat it.

## What this pipeline demonstrates

Two agent nodes, `describe` and `refine`, sharing one AI-tool session. `describe` starts the
session (`context: fresh` — there is no predecessor to resume). `refine` resumes `describe`'s own
session (`context: shared`) instead of starting a new one, so it can read `describe`'s prior
reasoning and turns directly rather than having them re-stated in `additional_context`.

## Why this file exists

A `context: fresh` node has this text injected into its first prompt. A `context: shared` node's
session already has it from when the session first started, so `refine` does not pay for it again —
this is the cost this sibling file removes: one load per run instead of one per node.

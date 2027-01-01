# Pipeline Improver — Default Rulebook

Generic Artalized pipeline authoring rules the improver's propose agent draws hypotheses from
when in `rulebook` mode. Each rule is numbered so a recorded hypothesis can cite the rule it
applies (e.g. `change_summary: "R3: add explicit binding_profile to demo-pipeline.yaml"`). These
rules are about the *shape* of a pipeline, never about a specific target's business logic.

R1. Every node declares a `label` distinct from its `id`, so a run monitor or review UI shows a
    human-readable name rather than a bare identifier.

R2. Prefer a `script` node over an `agent` node for any deterministic transform — parsing,
    formatting, routing on a fixed rule, file I/O. Reserve `agent` nodes for steps that genuinely
    need open-ended reasoning.

R3. `agent` nodes declare typed outputs (an `outputs:` map with `type` per key, or a `contract:`
    whose schema plays the same role) rather than leaving output untyped, so downstream nodes and
    startup validation can check compatibility.

R4. A node declares no unused inputs — every key in a node's `input` map is read by its own
    contract/context, and every value it produces that nothing downstream consumes is either
    removed or is the pipeline's own terminal output.

R5. A pipeline intended for demo or reference use sets `binding_profile` explicitly rather than
    relying on the implicit default, so its wiring is legible from the YAML alone.

R6. A node that can prompt a human (a `human_input` call, a HITL gate) states its prompt text
    plainly in its own `context.md` or contract description, rather than leaving the human-facing
    wording to be inferred at run time.

R7. Edges route on a `branch_key` or `agent_router` node output the reader can trace back to a concrete
    upstream value — no edge condition should require guessing what triggers it.

R8. A pipeline's `id` and each node's `id` are stable, descriptive slugs — never a placeholder
    left over from a template (`node-1`, `todo`, `example`).

R9. A node that declares no output and states rules other nodes are bound by (principles,
    prohibitions) is never removed or emptied unless its text is carried onto the nodes it binds;
    a variant that drops such text without carrying it is reverted whatever its category.

# development

Run-level overview for the `development` demo pipeline — the single reference pipeline exercising
every supported Artalized node type (see the topology comment at the top of `development.yaml`).

## Scope

This pipeline is triggered manually and walks the full describe -> analyse -> validate -> sub-check
-> approve -> review -> decide flow, with two human-in-the-loop gates (`describe`, `approve`) and a
choice-based approval gate feeding an `agent_router` node's branch decision.

## Variables

`environment` (`${pipeline.environment}`, default `"production"`) is referenced by the `analyse`
agent node's `headline:` and by the `decide` agent_router node's `additional_context` — this file is what
a `context: shared` node in this chain would load once, at the first LLM call, instead of this
overview being restated per node.

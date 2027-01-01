# Architecture

## System map

[system-map.html](system-map.html) is the canonical, living whole-framework architecture diagram —
one view of what runs on a user's device, on the platform host, in external services, and in the
cloud/ecosystem, plus the public contracts (seams) everything integrates across. Open it in a
browser (it is a self-contained, theme-aware HTML document with no external dependencies).

It is a living document: keep it in sync when components, boundaries, or the core-versus-ecosystem
split change. Color coding distinguishes core (first-party), ecosystem (add-ons and packs),
target workspace, external services, and planned-not-yet-built elements.

Related references:

- [../design.md](../design.md) — full design, module trees, component responsibilities.
- [../assistant-backends.md](../assistant-backends.md) — the assistant-backend contract and registry.
- [../server-websocket-api.md](../server-websocket-api.md) — the client-to-server contract.
- PRD principles "Open, Governed Add-on Ecosystem" / "Accessible to Everyone, on Any Device" and TRD
  principles "Untrusted by Default" / "Extensions Ship Independently" that the map reflects.

## Two layers

Two cooperating layers.

**Platform layer** (this repo) owns deterministic infrastructure:

| Component | Responsibility |
|-----------|---------------|
| Pipeline engine | Reads YAML DAG configs, resolves bindings, invokes the AI tool CLI at `agent` nodes, confines every host-executing node in a bubblewrap sandbox, persists state to SQLite (`~/.artalized/state.db`) |
| Server | Pipeline registration, cron scheduling, human-in-the-loop routing, authentication and allowlists, add-on admission and capability grants, pack installation, WebSocket API |
| CLI / UI clients | Supervision, administration, HITL interaction |
| Marketplace catalog | Standalone, metadata-only discovery index for packs and add-ons. Never consulted while installing |

**Framework layer** (pluggable) owns agent logic:

| Component | Responsibility |
|-----------|---------------|
| Workflows | LLM instruction files the AI tool executes at each node (e.g. `.claude/workflows/implement/agent.md`) |
| Pack | Artalized's knowledge of a framework: manifest, contracts, pipeline YAMLs, mock workflows, prefab node definitions, and optionally client-facing capabilities |

The layers meet only at declarative seams — pack addresses (`<pack>:<relative/path>`), contract
files, binding files, the workspace's `dependencies.json`, and manifest compatibility ranges.
Neither reads the other's internals.

## Pipelines, bindings, and workflows

Every pipeline run resolves three kinds of artifact:

| Artifact | Role | Who defines it |
|----------|------|---------------|
| **Pipeline** | DAG structure — nodes, edges, HITL gates, variables | Pack or target project |
| **Binding** | Maps each node contract to a concrete workflow; selects the AI tool for the run. Optional — a contract with no entry resolves to the pipeline's own pack | Pack (shipped profiles) or target project (custom profiles) |
| **Workflow** | The execution logic — an LLM instruction file or a scripted mock | Framework (real workflows) or pack (mock workflows) |

Agent and agent_router node declare `contract: <name>` rather than naming a workflow directly (an
agent node may instead, or additionally, carry an inline `prompt:`). At startup the active
binding resolves every contract to a `<pack>:<workflow>` reference. Switching between a mock run
and a live LLM run is a `binding_profile` change; the pipeline YAML is unchanged, and a
trigger-time override applies to the whole run tree including subpipelines.

A binding file is only needed where the mapping is not the identity: a contract with no entry
resolves to `<the pipeline's own pack>:<contract name>`, with the AI tool taken from the pack's
`manifest.json`. A pack offering real alternatives ships profiles; one with a single
implementation ships none (a generated pack is the example).

These three are the artifacts a *run* resolves. The full authoring surface — contracts, prefab
nodes, scripts, manifests, capabilities — is cataloged in
[doc/artifacts.md](../artifacts.md).

## Repository layout

```text
packs/            first-party packs — resolve from the platform, never installed into a workspace
  _templates/       authoring scaffolds (manifest and HITL agent-context templates), not a pack
  artalized/        the platform's own native content: an open-ended chat pipeline
  noop/             minimal passthrough pipeline; canonical pack-address example
  reference/        one minimal pipeline per node construct, plus example pack capabilities
packs-dist/       the `artalized-packs` development distribution and the SHIPPABLE_PACKS allowlist
                  (git-ops and github-ops live in Artalized/git-ops and Artalized/github-ops and
                  install as signed release artifacts, REQ-PACK-024)
platform-dist/    the one released distribution, `artalized`: server, engine, CLI and allowlisted packs
pipeline/         pipeline engine, `artalized-engine` (Python)
server/           orchestration server, `artalized-server` (Python)
cli/              CLI clients, `ai` and `artalized` (Python)
mock/             `artalized-mock-agent` — the scripted stand-in every mock binding executes
catalog/          marketplace catalog, `artalized-catalog` (Python)
demo/             canonical end-to-end validation workspace (consumes packs; not a pack)
tests/            repo-level tests for the release and packaging machinery
tools/            developer tooling (public API reference generator, pipeline generators)
scripts/          dev launchers, sandbox probe, release automation
doc/              documentation
```

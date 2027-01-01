# Documentation

Every Artalized document, by topic. New here? Start with the repository [README](../README.md),
then [installation.md](installation.md).

| Document | Purpose |
|----------|---------|
| [installation.md](installation.md) | Installing Artalized, starting the server, preparing a workspace and running a first pipeline; deployment, configuration files, upgrades and releases |
| [authentication.md](authentication.md) | Which credentials the AI tool uses — a Claude subscription or an API key — and what each means for cost and collaboration |
| [development.md](development.md) | Working on Artalized itself: the unified dev venv, per-package tests, installing a local checkout |
| [beta.md](beta.md) | What the public beta promises, its known limits, and what has to be true before 1.0 |
| [architecture/](architecture/README.md) | Living system architecture diagram, the two layers, what a run resolves, and the repository layout — clients, platform host, external services, ecosystem, and the public contracts between them |
| [doc/design.md](design.md) | Full system design — components, vocabulary, contracts between layers |
| [doc/configuration.md](configuration.md) | Operator settings — model mapping, run mode, server URL resolution, extension sandbox |
| [doc/artifacts.md](artifacts.md) | Artifact reference — every source and deployed path, all authoring combinations |
| [doc/demo.md](demo.md) | Walkthrough of every demo and reference pipeline |
| [doc/mock-agent.md](mock-agent.md) | Mock agent protocol |
| [doc/catalog.md](catalog.md) | Marketplace catalog — discovery for packs and add-ons |
| [doc/public-addon-api.md](public-addon-api.md) | Versioned public add-on API contract |
| [doc/addon-developer-guide.md](addon-developer-guide.md) | Building an add-on against the public API |
| [doc/addon-deployment.md](addon-deployment.md) | Getting an add-on and its pack into a running deployment |
| [doc/server-websocket-api.md](server-websocket-api.md) | Server WebSocket API reference |
| [doc/home-project.md](home-project.md) | The home project: the fixed registration for pipelines that belong to no other project |
| [doc/release.md](release.md) | Publishing a release: coordinated versioning, build, and checkout-free install verification |
| [doc/test.md](test.md) | Test strategy and layout |
| [doc/pipeline-authoring.md](pipeline-authoring.md) | Decision guide for pipeline authors and the generator: node type, granularity, session mode, model tier, fan-out, gating, and their measured cost |
| [doc/run-audit.md](run-audit.md) | Auditing a pipeline: the free pipeline audit, the paid deep audit with its plan, approval gate and token cap, and patching its findings with proof by replay |

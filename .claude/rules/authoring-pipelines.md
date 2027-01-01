# Authoring pipelines

Work that creates a pipeline, or structurally changes one, routes through the pipeline generator workflow (`/pipeline-generator`, source `packs/artalized/sources/pipeline.generator.workflow.md`). The generator reads [doc/pipeline-authoring.md](../../doc/pipeline-authoring.md) before proposing; that handbook holds the criteria.

## Structural changes

A change is structural when it does any of the following:

- adds or removes a node
- rewires an edge
- changes a `model` tier
- changes `context` or `base_session`
- adds, removes or moves a fan-out boundary
- adds, removes or changes a `when:` gate

## Direct-edit threshold

Edit the pipeline directly when the change touches none of the above: prompt or description wording, a label, or a structure-neutral input rename.

## Generated pipelines

Pipelines emitted by a generator script are changed by changing and re-running that script, never by hand-editing its output. The script's defaults must cite the handbook.

A pack generated for a workspace by an extension is changed in the extension's repository, never by editing the pack it wrote; this repository holds none of that generator. The pack this repository does generate, `artalized`, projects its node bundles from the workflow sources under `packs/artalized/sources/` with `tools/project_node_bundle.py`: change the source and re-run the tool, never the bundle.

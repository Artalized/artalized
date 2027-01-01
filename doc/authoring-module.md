# Authoring module

`artalized_pipeline.authoring` is the one import surface a pack generator, or any other authoring
tool, uses to reach the platform. It re-exports names that live in other `artalized_pipeline` modules and adds
no behavior of its own, so a generator and the engine that runs its output cannot drift apart.
The source is `pipeline/artalized_pipeline/authoring.py`.

## Names

| Category | Names |
| --- | --- |
| Pipeline validation | `validate_pipeline_startup` |
| Efficiency check | `check_pipeline_file`, `EfficiencyFinding`, `HANDBOOK_PATH`, `PIPELINE_SCOPE`, `RULE_ANCHORS`, `RULE_NOTHING_TO_DO`, `SEVERITY_ERROR`, `WAIVABLE_RULES` |
| Exercises | `parse_exercises`, `ExerciseError`, `SCHEMA_VERSION` |
| `when` expressions | `parse_when_expression`, `WhenExpressionError` |
| Output and shim rendering | `render_final_message_block`, `VALID_OUTPUT_TYPES`, `quoted_output_line`, `INPUT_DECODE` |
| Node capability table | `NODE_EXECUTABLE_ALLOWLIST` |
| Model mapping | `DEFAULT_MODEL_IDS` |
| Pack source variables | `PACK_SOURCE_ENV_VAR`, `AUTHORED_PACK_SOURCE_ENV_VAR` |
| Launch metadata | `launch_metadata_problems` |

`authoring.__all__` is the authoritative list; `pipeline/tests/test_authoring_module.py` asserts that each
name is the object its home module defines.

## `AUTHORING_VERSION`

`authoring.AUTHORING_VERSION` is a semantic version string. Removing or changing the meaning of a name
bumps the major version; adding a name bumps the minor version. The version is an input to the
[generation key](artifacts.md#generator-declaration) of every generated pack, so any change to the
surface regenerates each generated pack once, and a generator written against one major version is
regenerated, not silently reused, after an incompatible change.

`platform_features()` returns the platform feature list a pack or generator can name in `requires`
(see [`requires`](artifacts.md#requires-the-platform-features-a-pack-needs)). Adding it took the
version to 1.1.0.

## Installing without the server

The module lives in the `artalized-pipeline` distribution, which does not depend on the server
distribution. A generator's environment needs `artalized-pipeline` and nothing from `artalized_server`;
`test_authoring_module.py` imports the module in a subprocess where the server package is made
unimportable. Keep it that way: a new re-export must come from a module that imports no server code.

## The import-boundary rule for generators

A generator imports from `artalized_pipeline.authoring` and from no other `artalized_pipeline` or
`artalized_server` module. A generator also runs in the extension sandbox with the platform's own
interpreter, which is why the engine and the generator always see the same authoring version. The
reference generator, `packs/reference/generator/generate.py`, follows the rule and
`pipeline/tests/test_reference_generator_imports.py` parses its imports and fails on any other platform
module, on an import of a name missing from `authoring.__all__`, and on a generator that imports none.

Test tooling that reaches further (parity and exercise tools, an extension's tests) is not a
generator; it may depend on the engine package at a pinned version.

## Related

- [Generator declaration](artifacts.md#generator-declaration): the manifest object that points the platform at a generator.
- [Generated packs in the demo](demo.md#generated-packs-reference-generator-req-platform-077): the reference generator end to end.
- [Pipeline authoring handbook](pipeline-authoring.md): the efficiency rules `check_pipeline_file` applies.

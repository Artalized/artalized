# The home project

The home project is the server's fixed registration for pipelines that belong to no other project:
a personal pipeline you want to run from any directory, or one an add-on triggers without a
repository to point at. Every other project is a workspace you registered; the home project is
always there.

## What it is

| Property | Value |
| --- | --- |
| Name | `home` |
| Workspace | `~/.artalized/home/workspace/` |
| Marker | `"home": true` on its entry in every `projects_list` reply |
| Registered | When the server starts, whether or not the directory exists yet |

The location and the name are fixed; neither is configurable. The workspace is a dedicated
directory below your home directory, never the home directory itself.

## Lazy workspace

The directory is not created at server start. The first use creates it through the same path
`add_project` uses for a new workspace: the directory is made, git-initialized and given the base
deployment. Until then the project reports status `idle` rather than `orphaned`.

The first use is the first `install_packs` into the home project or the first `trigger_pipeline` of
a pipeline registered under it. Creating the workspace again is a no-op.

A new home workspace has no packs installed. A pipeline reaches it in one of two ways:

- `install_packs` with the home project id and the packs you want, or a personal pack source.
- Writing a pipeline YAML into `~/.artalized/home/workspace/.artalized/pipelines/` and registering it
  with `register_pipeline`.

The [demo script](demo.md#the-home-project) shows the second route.

## Running from outside a project

`artalized run <name>` (and the `ai <name>` shorthand) falls back to the home project when, and only
when, the working directory is outside every registered project and outside any git repository.
Inside a git repository the fallback never applies: the repository's own project is used. When it
has none, `ai` now offers to register the repository (on a terminal, after a prompt; `--register`
for scripts) instead of only failing, and a declined or non-interactive run is refused with
`error[no_project]`. See
[Registering a repository from the CLI](configuration.md#registering-a-repository-from-the-cli). When the fallback applies, the command prints one line before it starts:

```text
no project here; running in the home project (/home/you/.artalized/home/workspace)
```

The pipeline name is looked up among the home project's pipelines, and project aliases do not apply.

## The marker and triggering without a working directory

An add-on or other client reads `home` on a `projects_list` entry to tell the home project from the
rest, for example to hide rename and remove. A server that predates the field omits it, which reads
as `false`.

A run in the home project is triggered like any other, with `trigger_pipeline` and no
`invocation_context`. It carries no working directory, so a client with no repository can start it.
See [Home project](server-websocket-api.md#home-project) for the wire contract.

## What is refused

- **`workspace_refused`.** `add_project` refuses a workspace that would expose your home directory:
  the home directory itself, `/`, and any ancestor of the home directory, in any spelling that
  resolves to them, such as a symlink or a trailing slash. Descendants of your home directory are
  accepted. Registrations that already exist at such a path are left untouched.
- **`home_project_immutable`.** `rename_project` and `remove_project` on the home project are
  refused and the project, its pipelines and its schedules are unchanged. The first-party client
  hides both actions for it.

Both codes are documented in [the server API](server-websocket-api.md).

## Isolation

A run in the home project is sandboxed exactly like a run in any other project: its nodes start
with zero filesystem capabilities beyond the home workspace. A node cannot read your home directory
or another registered project's workspace. A test runs a node in a home-project run and asserts
both. The refusal of your home directory as a workspace exists for the same reason: registering it
would put everything in it inside the sandbox boundary.

## Schedules

A schedule declared on a home-project pipeline works unchanged. The scheduler is keyed on the
pipeline id, so the pipeline is armed when it is registered and again at each server start, and a
tick runs it in the home workspace with `trigger_source: scheduler`. See
[Pipeline schedule](pipeline-schedule.md#the-home-project).

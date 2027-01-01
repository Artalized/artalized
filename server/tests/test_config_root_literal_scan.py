# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""REQ-CLI-026 AC-002: no writer builds a path from a literal `.artalized` segment.

A project's configuration lives under `config_root()`, which may be outside the
repository. A path built from a literal `.artalized` segment assumes the in-repo
location, so every such construction in production code must either go through
the resolver or be named here with the reason it is exempt. Adding a writer that
bypasses the resolver fails this test.
"""

from pathlib import Path

from tests.config_root_literal_scan import LiteralHit, scan_source, scan_tree

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_DIRS = ["server/artalized_server", "pipeline/artalized_pipeline", "cli/artalized_cli"]

_RESOLVER = "the config-root resolver itself: derives the default root"
_HOME_STATE = "home-level `~/.artalized/` state, not project configuration"
_SERVER_STATE = "the server's own state file, not project configuration"
_MARKER = "locates the in-repo `.artalized/` marker that identifies a project; the root is resolved by `resolve_project_config_root`"
_MESSAGE = "user-facing message string naming the logical file, not a path built for I/O"
_LOGICAL = "logical `.artalized/` address handed to the shared mapper (`resolve_logical_config_path`), not an on-disk path"

# (file, enclosing scope) -> why this literal `.artalized` construction is exempt.
ALLOWLIST: dict[tuple[str, str], str] = {
    ("pipeline/artalized_pipeline/config_root.py", "default_config_root"): _RESOLVER,
    ("cli/artalized_cli/config.py", "<module>"): _HOME_STATE,
    ("pipeline/artalized_pipeline/server_discovery.py", "<module>"): (
        "the dev server's `dev.json` and the home-level registered-service file: server state, not project configuration"
    ),
    ("cli/artalized_cli/project_registration.py", "default_config_root"): (
        "the home-level default for an external config root (`~/.artalized/projects/`): user-level state, not a project's in-repo configuration"
    ),
    ("server/artalized_server/home_project.py", "<module>"): _HOME_STATE,
    ("cli/artalized_cli/project_config.py", "<module>"): _MARKER,
    ("cli/artalized_cli/project_scope.py", "walk_up_workspace"): _MARKER,
    ("cli/artalized_cli/first_use_registration.py", "own_pipeline_address"): (
        "finds the pipeline file the repository itself holds beside an external root; reads only"
    ),
    ("cli/artalized_cli/dev_server_discovery.py", "local_state_db_path"): _HOME_STATE,
    ("pipeline/artalized_pipeline/tool_folders.py", "approvals_path"): _HOME_STATE,
    ("pipeline/artalized_pipeline/tool_folders.py", "_protected_paths"): _HOME_STATE,
    ("cli/artalized_cli/service/environment.py", "default_service_env_path"): _HOME_STATE,
    ("pipeline/artalized_pipeline/cli.py", "<module>"): _HOME_STATE,
    ("server/artalized_server/local_credential.py", "local_credential_path"): _HOME_STATE,
    ("cli/artalized_cli/local_access.py", "read_local_credential"): _HOME_STATE,
    ("pipeline/artalized_pipeline/engine_config.py", "_load_server_local_oauth_session"): (
        "the per-host `server.local.json` stays with the server, outside the relocated configuration (doc/configuration.md)"
    ),
    ("cli/artalized_cli/commands/doctor.py", "_check_engine_oauth_session"): (
        "names the per-host `server.local.json` in a remedy; the file stays with the server (doc/configuration.md)"
    ),
    ("cli/artalized_cli/server_updates.py", "_directory_with_settings"): _SERVER_STATE,
    ("cli/artalized_cli/server_updates.py", "_find_server"): _SERVER_STATE,
    ("pipeline/artalized_pipeline/history_config.py", "default_user_config_path"): _HOME_STATE,
    ("pipeline/artalized_pipeline/runner.py", "<module>"): _HOME_STATE,
    ("pipeline/artalized_pipeline/pack_dependencies.py", "read_declared_packs"): _MESSAGE,
    ("pipeline/artalized_pipeline/pack_dependencies.py", "_parse_entry"): _MESSAGE,
    ("pipeline/artalized_pipeline/pack_dependencies.py", "_parse_referenced_entry"): _MESSAGE,
    (
        "pipeline/artalized_pipeline/pack_dependencies.py",
        "_refuse_shared_referenced_names",
    ): _MESSAGE,
    ("pipeline/artalized_pipeline/pack_dependencies.py", "_validate_pack_name"): _MESSAGE,
    ("pipeline/artalized_pipeline/pack_resolution.py", "_pack_pipeline_layer_labels"): (
        "layer label shown in a not-found message"
    ),
    ("pipeline/artalized_pipeline/pack_resolution.py", "_user_owned_pipeline_layer_labels"): (
        "layer label shown in a not-found message"
    ),
    ("pipeline/artalized_pipeline/pack_resolution.py", "resolve_pipeline_reference"): (
        "layer label shown in a not-found message"
    ),
    ("server/artalized_server/api.py", "WebSocketAPI._handle_add_project"): _MESSAGE,
    ("server/artalized_server/api.py", "WebSocketAPI._handle_addon_register"): (
        "the platform installation's own trust policy, not any project's configuration"
    ),
    ("server/artalized_server/api.py", "WebSocketAPI._handle_workspace_artalized_config"): _MESSAGE,
    (
        "server/artalized_server/api.py",
        "WebSocketAPI._maybe_auto_provision_dev_workspace",
    ): _LOGICAL,
    ("server/artalized_server/api.py", "_plan_pack_binding_copies"): _LOGICAL,
    ("server/artalized_server/api.py", "_resolve_removable_pack_dir"): _LOGICAL,
    ("server/artalized_server/dev_config.py", "<module>"): (
        "home-level state and the server's own fallback state database"
    ),
    ("server/artalized_server/dev_config.py", "find_artalized_dir"): _MARKER,
    ("server/artalized_server/dev_config.py", "resolve_dev_config"): (
        "the server's own `dev.json`, `state.db` and the pinned-workspace marker directory: server state, not project configuration"
    ),
    ("server/artalized_server/pack_dependencies_file.py", "_read_document"): _MESSAGE,
    ("server/artalized_server/pack_resolution.py", "_pack_pipeline_layer_labels"): (
        "layer label shown in a not-found message"
    ),
    ("server/artalized_server/pack_resolution.py", "_user_owned_pipeline_layer_labels"): (
        "layer label shown in a not-found message"
    ),
    ("server/artalized_server/pack_resolution.py", "resolve_pipeline_reference"): (
        "layer label shown in a not-found message"
    ),
    ("server/artalized_server/capped_pack_run.py", "work_list_file"): (
        "run data hand-off file, not project configuration (REQ-CLI-026 D-4)"
    ),
    ("server/artalized_server/run_fix_helper.py", "failure_context_file"): (
        "run data hand-off file, not project configuration (REQ-CLI-026 D-4)"
    ),
    ("server/artalized_server/server_config.py", "server_config_location"): _SERVER_STATE,
    ("server/artalized_server/store.py", "<module>"): _HOME_STATE,
    ("server/artalized_server/store.py", "_migrate_pack_pipeline_config_addresses"): _LOGICAL,
}


def _describe(hits: list[LiteralHit]) -> str:
    return "\n".join(f"  {hit.path}:{hit.line} in {hit.scope}" for hit in hits)


def test_no_production_path_is_built_from_a_literal_artalized_segment_unreviewed():
    hits = scan_tree(REPOSITORY_ROOT, PACKAGE_DIRS)

    unreviewed = [hit for hit in hits if hit.key not in ALLOWLIST]

    assert not unreviewed, (
        "A path is built from a literal `.artalized` segment, which assumes the in-repo "
        "config root. Resolve it through `config_root()` (or "
        "`resolve_logical_config_path` for a logical address), or add it to ALLOWLIST "
        "with the reason it is exempt:\n" + _describe(unreviewed)
    )


def test_every_allowlist_entry_still_matches_a_construction():
    live_keys = {hit.key for hit in scan_tree(REPOSITORY_ROOT, PACKAGE_DIRS)}

    stale = sorted(set(ALLOWLIST) - live_keys)

    assert not stale, f"Remove allowlist entries that no longer match any construction: {stale}"


def test_every_allowlist_entry_states_a_reason():
    assert all(reason.strip() for reason in ALLOWLIST.values())


def test_scan_flags_a_writer_that_joins_a_literal_segment():
    source = (
        "from pathlib import Path\n"
        "def write_pipeline(workspace: Path) -> None:\n"
        '    (workspace / ".artalized" / "pipelines" / "x.yaml").write_text("a")\n'
    )

    assert [hit.scope for hit in scan_source(source, "m.py")] == ["write_pipeline"]


def test_scan_flags_path_calls_join_fstrings_and_resolved_constants():
    source = (
        "import os\n"
        "from pathlib import Path\n"
        'DIRNAME = ".artalized"\n'
        "def a(w): return Path(w, '.artalized/nodes')\n"
        "def b(w): return os.path.join(w, '.artalized', 'x')\n"
        "def c(w, n): return f'{w}/.artalized/bindings/{n}'\n"
        "def d(w): return w / DIRNAME\n"
    )

    assert [hit.scope for hit in scan_source(source, "m.py")] == ["a", "b", "c", "d"]


def test_scan_ignores_docstrings_and_unrelated_paths():
    source = (
        "def a(w):\n"
        '    """Reads `.artalized/config.json` from the workspace."""\n'
        "    return w / 'config' / 'not.artalized'\n"
    )

    assert scan_source(source, "m.py") == []

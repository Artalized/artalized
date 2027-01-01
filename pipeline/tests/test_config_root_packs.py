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
"""Pack resolution and read grants under an external config root."""

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.pack_resolution import (
    authored_pack_source,
    fetched_pack_source,
    pack_read_grants,
    platform_read_root,
    resolve_workspace_artifact,
)


@pytest.fixture
def external(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg"
    root.mkdir()
    bind_config_root(workspace, root)
    yield workspace, root
    unbind_config_root(workspace)


def test_pack_sources_resolve_under_external_root(external):
    workspace, root = external
    assert authored_pack_source(workspace) == root / "packs"
    assert fetched_pack_source(workspace) == root / "packs-fetched"


def test_workspace_artifact_resolves_under_external_root(external):
    workspace, root = external
    (root / "bindings").mkdir()
    (root / "bindings" / "x.yaml").write_text("a: 1")
    assert (
        resolve_workspace_artifact(workspace, "bindings", "x.yaml") == root / "bindings" / "x.yaml"
    )


def test_grant_is_the_owning_pack_directory_only(external):
    workspace, root = external
    script = root / "packs" / "a" / "scripts" / "run.sh"
    script.parent.mkdir(parents=True)
    script.write_text("")
    assert pack_read_grants(workspace, script) == ((root / "packs" / "a").resolve(),)


def test_grant_never_covers_config_root_or_non_pack_paths(external):
    workspace, root = external
    config = root / "config.json"
    config.write_text("{}")
    (root / "packs").mkdir()
    assert platform_read_root(workspace, config) is None
    assert platform_read_root(workspace, root / "packs") is None
    assert platform_read_root(workspace, root) is None
    assert root.resolve() not in pack_read_grants(workspace, config, root)


def test_default_root_inside_workspace_needs_no_grant(tmp_path):
    script = tmp_path / ".artalized" / "packs" / "a" / "run.sh"
    script.parent.mkdir(parents=True)
    script.write_text("")
    assert pack_read_grants(tmp_path, script) == ()

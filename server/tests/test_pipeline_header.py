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

"""What a pipelines listing remembers between requests, and what it must not."""

import os
from pathlib import Path

from artalized_server.api import read_pack
from artalized_server.pack_resolution import (
    authored_pack_root,
    pack_roots,
    remembered_pack_roots_scope,
)


def test_an_edited_pipeline_file_is_read_again(tmp_path: Path) -> None:
    pipeline_file = tmp_path / "p.yaml"
    pipeline_file.write_text("pipeline:\n  id: p\n  pack: first/pack\n  nodes: {}\n")
    assert read_pack(pipeline_file) == "first/pack"

    pipeline_file.write_text("pipeline:\n  id: p\n  pack: other/pack\n  nodes: {}\n")
    # Same size; only the modification time tells the two versions apart.
    later = pipeline_file.stat().st_mtime_ns + 1_000_000_000
    os.utime(pipeline_file, ns=(later, later))

    assert read_pack(pipeline_file) == "other/pack"


def test_pack_layers_are_remembered_only_inside_one_listing(tmp_path: Path) -> None:
    pack_name = "late-pack"
    with remembered_pack_roots_scope():
        assert pack_roots(tmp_path, pack_name) == []
        authored_pack_root(tmp_path, pack_name).mkdir(parents=True)
        assert pack_roots(tmp_path, pack_name) == []

    assert pack_roots(tmp_path, pack_name) == [authored_pack_root(tmp_path, pack_name)]

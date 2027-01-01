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

"""The server-owned edit surface for `.artalized/dependencies.json`.

Unlike `pipeline/tests/test_pack_dependencies.py` (a strict reader, never
writes), these tests exercise the one place the server writes the file --
in response to an explicit `install_third_party_pack`/`remove_pack` request,
never as an install side effect.
"""

import json
from pathlib import Path

import pytest

from artalized_server.pack_dependencies_file import (
    PackDependencyDeclarationError,
    add_required_pack_entry,
    declared_pack_names,
    remove_required_pack_entry,
)


def _write_dependencies(workspace: Path, data: dict) -> None:
    deps_dir = workspace / ".artalized"
    deps_dir.mkdir(parents=True, exist_ok=True)
    (deps_dir / "dependencies.json").write_text(json.dumps(data))


def _read_dependencies(workspace: Path) -> dict:
    return json.loads((workspace / ".artalized" / "dependencies.json").read_text())


class TestAddRequiredPackEntry:
    def test_creates_file_when_none_exists(self, tmp_path):
        entry = {"name": "widgets", "origin": "https://example.com/w.tar.gz", "sha256": "a" * 64}

        added = add_required_pack_entry(tmp_path, entry)

        assert added is True
        assert _read_dependencies(tmp_path) == {"packs": [entry]}

    def test_appends_to_existing_declarations(self, tmp_path):
        _write_dependencies(tmp_path, {"packs": ["git-ops"]})
        entry = {"name": "widgets", "git": "https://example.com/w.git", "ref": "a" * 40}

        added = add_required_pack_entry(tmp_path, entry)

        assert added is True
        assert _read_dependencies(tmp_path) == {"packs": ["git-ops", entry]}

    def test_refuses_duplicate_name_already_declared_as_bare_string(self, tmp_path):
        _write_dependencies(tmp_path, {"packs": ["widgets"]})
        entry = {"name": "widgets", "git": "https://example.com/w.git", "ref": "a" * 40}

        added = add_required_pack_entry(tmp_path, entry)

        assert added is False
        # Nothing was rewritten -- the file is untouched.
        assert _read_dependencies(tmp_path) == {"packs": ["widgets"]}

    def test_refuses_duplicate_name_already_declared_as_object(self, tmp_path):
        existing = {
            "name": "widgets",
            "origin": "https://example.com/old.tar.gz",
            "sha256": "b" * 64,
        }
        _write_dependencies(tmp_path, {"packs": [existing]})
        entry = {"name": "widgets", "git": "https://example.com/w.git", "ref": "a" * 40}

        added = add_required_pack_entry(tmp_path, entry)

        assert added is False
        assert _read_dependencies(tmp_path) == {"packs": [existing]}

    def test_raises_on_malformed_existing_file(self, tmp_path):
        deps_dir = tmp_path / ".artalized"
        deps_dir.mkdir(parents=True)
        (deps_dir / "dependencies.json").write_text("not json")

        with pytest.raises(PackDependencyDeclarationError):
            add_required_pack_entry(tmp_path, {"name": "widgets"})

    def test_raises_on_existing_file_using_the_previous_key(self, tmp_path):
        """REQ-PLATFORM-047 AC-003: refused, not silently edited into two keys."""
        _write_dependencies(tmp_path, {"required_packs": ["git-ops"]})

        with pytest.raises(PackDependencyDeclarationError) as excinfo:
            add_required_pack_entry(tmp_path, {"name": "widgets"})

        message = str(excinfo.value)
        assert "required_packs" in message
        assert "'packs'" in message

    def test_written_file_is_valid_indented_json_with_trailing_newline(self, tmp_path):
        entry = {"name": "widgets", "origin": "https://example.com/w.tar.gz", "sha256": "a" * 64}

        add_required_pack_entry(tmp_path, entry)

        raw = (tmp_path / ".artalized" / "dependencies.json").read_text()
        assert raw.endswith("\n")
        assert "  " in raw  # indented, not minified


class TestRemoveRequiredPackEntry:
    def test_no_op_when_no_dependencies_file(self, tmp_path):
        removed = remove_required_pack_entry(tmp_path, "widgets")
        assert removed is False
        assert not (tmp_path / ".artalized" / "dependencies.json").exists()

    def test_no_op_when_pack_not_declared(self, tmp_path):
        _write_dependencies(tmp_path, {"packs": ["git-ops"]})

        removed = remove_required_pack_entry(tmp_path, "widgets")

        assert removed is False
        assert _read_dependencies(tmp_path) == {"packs": ["git-ops"]}

    def test_removes_bare_string_entry(self, tmp_path):
        _write_dependencies(tmp_path, {"packs": ["git-ops", "widgets"]})

        removed = remove_required_pack_entry(tmp_path, "widgets")

        assert removed is True
        assert _read_dependencies(tmp_path) == {"packs": ["git-ops"]}

    def test_removes_object_entry(self, tmp_path):
        entry = {"name": "widgets", "origin": "https://example.com/w.tar.gz", "sha256": "a" * 64}
        _write_dependencies(tmp_path, {"packs": ["git-ops", entry]})

        removed = remove_required_pack_entry(tmp_path, "widgets")

        assert removed is True
        assert _read_dependencies(tmp_path) == {"packs": ["git-ops"]}

    def test_raises_on_malformed_existing_file(self, tmp_path):
        deps_dir = tmp_path / ".artalized"
        deps_dir.mkdir(parents=True)
        (deps_dir / "dependencies.json").write_text("[]")  # not an object

        with pytest.raises(PackDependencyDeclarationError):
            remove_required_pack_entry(tmp_path, "widgets")


class TestDeclaredPackNames:
    def test_empty_set_when_no_file(self, tmp_path):
        assert declared_pack_names(tmp_path) == set()

    def test_mixed_bare_and_object_entries(self, tmp_path):
        entry = {"name": "widgets", "origin": "https://example.com/w.tar.gz", "sha256": "a" * 64}
        _write_dependencies(tmp_path, {"packs": ["git-ops", entry]})

        assert declared_pack_names(tmp_path) == {"git-ops", "widgets"}

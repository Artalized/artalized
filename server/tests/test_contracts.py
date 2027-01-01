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

"""Discovery of the contracts deployed in a workspace's flat `.artalized/contracts/`."""

import json
from pathlib import Path

from artalized_server.contracts import list_workspace_contracts


def _write_contract(workspace: Path, file_stem: str, data: dict) -> None:
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{file_stem}.json").write_text(json.dumps(data))


class TestListWorkspaceContracts:
    def test_lists_contracts_by_name_and_description(self, tmp_path):
        _write_contract(
            tmp_path,
            "concierge",
            {"name": "concierge", "description": "Interactive travel-concierge agent."},
        )

        assert list_workspace_contracts(tmp_path) == [
            {"name": "concierge", "description": "Interactive travel-concierge agent."},
        ]

    def test_sorted_alphabetically_by_name(self, tmp_path):
        _write_contract(tmp_path, "zeta", {"description": "Z"})
        _write_contract(tmp_path, "alpha", {"description": "A"})

        assert [c["name"] for c in list_workspace_contracts(tmp_path)] == ["alpha", "zeta"]

    def test_name_derived_from_file_stem_not_internal_name_field(self, tmp_path):
        # Mirrors the noop pack's pass.json/echo.json, which ship no internal
        # `name` field at all -- the file stem is the only identifier a `contract:`
        # field can reference (per binding.py's contract_file_path convention).
        _write_contract(tmp_path, "pass", {"input": "raw_text"})

        assert list_workspace_contracts(tmp_path) == [
            {"name": "pass", "description": ""},
        ]

    def test_missing_description_defaults_to_empty_string(self, tmp_path):
        _write_contract(tmp_path, "no-desc", {"name": "no-desc"})

        assert list_workspace_contracts(tmp_path) == [
            {"name": "no-desc", "description": ""},
        ]

    def test_non_string_description_defaults_to_empty_string(self, tmp_path):
        _write_contract(tmp_path, "bad-desc", {"name": "bad-desc", "description": 42})

        assert list_workspace_contracts(tmp_path) == [
            {"name": "bad-desc", "description": ""},
        ]

    def test_malformed_json_is_skipped(self, tmp_path):
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True)
        (contracts_dir / "broken.json").write_text("{not json")
        _write_contract(tmp_path, "ok", {"description": "fine"})

        assert list_workspace_contracts(tmp_path) == [
            {"name": "ok", "description": "fine"},
        ]

    def test_non_object_json_is_skipped(self, tmp_path):
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True)
        (contracts_dir / "list.json").write_text("[1, 2, 3]")

        assert list_workspace_contracts(tmp_path) == []

    def test_non_json_siblings_are_ignored(self, tmp_path):
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True)
        (contracts_dir / "README.md").write_text("not a contract")
        _write_contract(tmp_path, "ok", {"description": "fine"})

        assert list_workspace_contracts(tmp_path) == [
            {"name": "ok", "description": "fine"},
        ]

    def test_empty_for_absent_contracts_dir(self, tmp_path):
        assert list_workspace_contracts(tmp_path) == []

    def test_empty_for_empty_contracts_dir(self, tmp_path):
        (tmp_path / ".artalized" / "contracts").mkdir(parents=True)

        assert list_workspace_contracts(tmp_path) == []

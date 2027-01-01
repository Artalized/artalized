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

"""Unit tests for the pure parts of scripts/verify-built-install.py.

The live path (install the built wheels, start the server, list packs, run a reference pipeline)
is slow and spawns processes, so it is exercised by running the script against built artifacts
(test-plan AC-004), not here. These tests cover the allowlist read, the pack-listing comparison
and the install command construction.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_VERIFY_SCRIPT = _REPO_ROOT / "scripts" / "verify-built-install.py"
_HATCH_BUILD = _REPO_ROOT / "packs-dist" / "hatch_build.py"

_spec = importlib.util.spec_from_file_location("verify_built_install", _VERIFY_SCRIPT)
verify_built_install = importlib.util.module_from_spec(_spec)
sys.modules["verify_built_install"] = verify_built_install
_spec.loader.exec_module(verify_built_install)


def _write_hatch_build(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "hatch_build.py"
    path.write_text(body, encoding="utf-8")
    return path


class TestReadShippablePacks:
    def test_reads_a_tuple_literal(self, tmp_path):
        path = _write_hatch_build(tmp_path, 'SHIPPABLE_PACKS = ("noop", "reference")\n')

        assert verify_built_install.read_shippable_packs(path) == frozenset({"noop", "reference"})

    def test_reads_a_frozenset_literal_with_an_annotation(self, tmp_path):
        path = _write_hatch_build(
            tmp_path, 'SHIPPABLE_PACKS: frozenset[str] = frozenset({"git-ops", "noop"})\n'
        )

        assert verify_built_install.read_shippable_packs(path) == frozenset({"git-ops", "noop"})

    def test_does_not_import_the_module(self, tmp_path):
        path = _write_hatch_build(
            tmp_path,
            'import hatchling_missing_on_purpose\nSHIPPABLE_PACKS = ("noop",)\n',
        )

        assert verify_built_install.read_shippable_packs(path) == frozenset({"noop"})

    def test_missing_constant_is_an_error(self, tmp_path):
        path = _write_hatch_build(tmp_path, "OTHER = ()\n")

        with pytest.raises(verify_built_install.VerificationError, match="SHIPPABLE_PACKS"):
            verify_built_install.read_shippable_packs(path)

    def test_non_literal_value_is_an_error(self, tmp_path):
        path = _write_hatch_build(tmp_path, "SHIPPABLE_PACKS = compute()\n")

        with pytest.raises(verify_built_install.VerificationError, match="literal"):
            verify_built_install.read_shippable_packs(path)

    def test_missing_file_is_an_error(self, tmp_path):
        with pytest.raises(verify_built_install.VerificationError, match="hatch_build.py"):
            verify_built_install.read_shippable_packs(tmp_path / "hatch_build.py")

    def test_repository_allowlist_is_readable_once_declared(self):
        if "SHIPPABLE_PACKS" not in _HATCH_BUILD.read_text(encoding="utf-8"):
            pytest.skip("SHIPPABLE_PACKS is added by the allowlist task of this requirement")

        shippable = verify_built_install.read_shippable_packs(_HATCH_BUILD)

        assert shippable
        assert not any(name.startswith("acme") for name in shippable)


class TestCompareListedPacks:
    def test_exact_match_passes(self):
        verify_built_install.compare_listed_packs(["reference", "noop"], {"noop", "reference"})

    def test_extra_pack_fails_and_is_named(self):
        with pytest.raises(verify_built_install.VerificationError) as raised:
            verify_built_install.compare_listed_packs(
                ["noop", "reference", "acme"], {"noop", "reference"}
            )

        assert "acme" in str(raised.value)
        assert "unexpected" in str(raised.value)

    def test_missing_pack_fails_and_is_named(self):
        with pytest.raises(verify_built_install.VerificationError) as raised:
            verify_built_install.compare_listed_packs(["noop"], {"noop", "reference"})

        assert "reference" in str(raised.value)
        assert "missing" in str(raised.value)

    def test_extra_and_missing_are_both_reported(self):
        with pytest.raises(verify_built_install.VerificationError) as raised:
            verify_built_install.compare_listed_packs(["noop", "intruder"], {"noop", "reference"})

        message = str(raised.value)
        assert "intruder" in message
        assert "reference" in message

    def test_empty_listing_fails(self):
        with pytest.raises(verify_built_install.VerificationError):
            verify_built_install.compare_listed_packs([], {"noop"})


class TestInstallCommands:
    def test_install_names_only_the_artalized_wheel(self, tmp_path):
        wheel = tmp_path / "artalized-0.1.0-py3-none-any.whl"
        wheel.write_bytes(b"")

        command = verify_built_install.install_command(tmp_path, "0.1.0")

        assert command == ["uv", "tool", "install", "--force", str(wheel)]

    def test_missing_wheel_is_an_error(self, tmp_path):
        (tmp_path / "artalized_server-0.1.0-py3-none-any.whl").write_bytes(b"")
        with pytest.raises(verify_built_install.VerificationError, match=r"artalized-0\.1\.0"):
            verify_built_install.install_command(tmp_path, "0.1.0")

    def test_the_server_runs_from_the_one_artalized_tool_environment(self, tmp_path):
        assert verify_built_install.tool_python(tmp_path) == tmp_path / "tools" / "artalized" / "bin" / "python"


class TestReferenceRunSuccess:
    def test_completed_output_is_success(self):
        assert verify_built_install.run_completed(
            "triggered reference:example-merge (run r1)\nrun r1 completed\n"
        )

    def test_failed_output_is_not_success(self):
        assert not verify_built_install.run_completed("run r1 failed\n")

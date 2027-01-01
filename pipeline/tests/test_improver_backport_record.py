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

"""REQ-EXTENSION-154 AC-003: the improver record reads applied only for an exact regeneration.

The handler is stubbed, so these tests run without the acme-ops checkout: they hold the record the
improver builds from a handler result, whatever handler produced it.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts")
)

import improver_backport  # noqa: E402

_BEFORE = "pipeline:\n  id: p\n  label: before\n"
_IMPROVED = "pipeline:\n  id: p\n  label: after\n"
_GENERIC_REASON = "neither an overlay nor a fragment patch can express the change"


def _backport(
    workspace: Path,
    monkeypatch: pytest.MonkeyPatch,
    outputs: dict[str, str],
    provenance: dict[str, Any] | None = None,
) -> dict[str, Any]:
    monkeypatch.setattr(improver_backport, "invoke_handler", lambda *_arguments: outputs)
    return improver_backport.backport(
        workspace,
        provenance or {"backport_handler": "stub:handler"},
        before_text=_BEFORE,
        improved_text=_IMPROVED,
        label="p.yaml",
        findings_entry={},
    )


def _regenerating(workspace: Path, text: str) -> dict[str, Any]:
    script = workspace / "regenerate.py"
    script.write_text(f"import sys\nsys.stdout.write({text!r})\n")
    return {"backport_handler": "stub:handler", "regenerate": f"{sys.executable} regenerate.py"}


@pytest.mark.parametrize("status", ["backported", "overlay-only"])
class TestAHandlerResultIsAppliedOnlyWhenTheRegenerationMatches:
    def test_a_matching_regeneration_records_the_handler_status(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
    ) -> None:
        record = _backport(
            tmp_path, monkeypatch, {"status": status}, _regenerating(tmp_path, _IMPROVED)
        )

        assert (record["status"], record["regeneration"]) == (status, "matched")

    def test_a_differing_regeneration_is_failed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
    ) -> None:
        record = _backport(
            tmp_path, monkeypatch, {"status": status}, _regenerating(tmp_path, _BEFORE)
        )

        assert (record["status"], record["regeneration"]) == ("failed", "mismatch")
        assert "differs" in record["reason"]

    def test_an_unverified_regeneration_is_failed_with_a_reason_saying_nothing_verified_the_change(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
    ) -> None:
        record = _backport(tmp_path, monkeypatch, {"status": status})

        assert (record["status"], record["regeneration"]) == ("failed", "unverified")
        assert "no regeneration verified the carried change" in record["reason"]
        assert status in record["reason"]

    def test_a_regenerated_pipeline_output_of_the_handler_verifies_when_no_command_is_named(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
    ) -> None:
        record = _backport(
            tmp_path, monkeypatch, {"status": status, "regenerated_pipeline": _IMPROVED}
        )

        assert (record["status"], record["regeneration"]) == (status, "matched")


class TestAnInexpressibleResultCarriesTheHandlersReasons:
    def test_the_reasons_of_the_fragment_format_gap_are_joined(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gaps = [
            "a.model: model 'fable' is not one of ['haiku', 'opus', 'sonnet']",
            "b.context: not carried back",
        ]
        record = _backport(
            tmp_path,
            monkeypatch,
            {
                "status": "inexpressible",
                "source_changes": json.dumps({"fragment_format_gap": gaps}),
            },
        )

        assert record["status"] == "inexpressible" and record["fragment_format_gap"] is True
        assert record["reason"] == "; ".join(gaps)

    @pytest.mark.parametrize(
        "source_changes",
        [
            "",
            "not json",
            json.dumps({}),
            json.dumps({"fragment_format_gap": []}),
            json.dumps(["a list"]),
        ],
    )
    def test_a_handler_that_names_no_reason_gets_the_generic_one(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_changes: str
    ) -> None:
        record = _backport(
            tmp_path, monkeypatch, {"status": "inexpressible", "source_changes": source_changes}
        )

        assert record["reason"] == _GENERIC_REASON

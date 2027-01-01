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

"""Sixteen requirements each individually decided the five-surface demo rule
did not apply to their own pipeline (REQ-EXTENSION-030's own scope analysis)
-- that is what an unenforced rule produces. This module is the gate that
ends it: it reads the committed reference pipelines from disk and the
generated SDLC pipelines from a named list, and fails with an actionable message the moment a shipped
pipeline has no `doc/demo.md` entry.

`packs/reference/pipelines/example-*.yaml` -- each must be named (via a
backtick-quoted filename) somewhere in `doc/demo.md`.
"""

from __future__ import annotations

from pathlib import Path

PIPELINE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = PIPELINE_ROOT.parent
DEMO_DOC = REPO_ROOT / "doc" / "demo.md"
REFERENCE_PIPELINES = REPO_ROOT / "packs" / "reference" / "pipelines"


def find_undocumented_reference_pipelines(filenames: list[str], demo_doc_text: str) -> list[str]:
    """Return the subset of reference-pack pipeline filenames (e.g.
    `example-script.yaml`) that is never named, backtick-quoted, in
    `demo_doc_text`.
    """
    return [filename for filename in filenames if f"`{filename}`" not in demo_doc_text]


def _shipped_reference_filenames() -> list[str]:
    return sorted(path.name for path in REFERENCE_PIPELINES.glob("example-*.yaml"))


def test_every_reference_pipeline_is_named_in_the_demo_doc() -> None:
    """AC-005: every `packs/reference/pipelines/example-*.yaml` file is named,
    backtick-quoted, somewhere in `doc/demo.md` -- the reference pack's own
    reachability invariant, enforced in this same module.
    """
    filenames = _shipped_reference_filenames()
    assert filenames, "expected at least one shipped reference pipeline to check coverage against"

    demo_doc_text = DEMO_DOC.read_text(encoding="utf-8")
    missing = find_undocumented_reference_pipelines(filenames, demo_doc_text)

    assert not missing, (
        "doc/demo.md never names these shipped reference-pack pipelines: "
        f"{missing}. Add a backtick-quoted `<filename>.yaml` mention under "
        "`## Reference Pack` (or a dedicated section) for each."
    )


def test_coverage_check_is_not_vacuous() -> None:
    """Negative check: a coverage function asserted only against the passing
    tree cannot be distinguished from one that always passes. Call the pure
    coverage function with a document that omits one known name and confirm it
    reports exactly that name.
    """
    filenames = ["example-alpha.yaml", "example-beta.yaml"]
    demo_doc_text_missing_example_beta = "See `example-alpha.yaml` for details.\n"

    missing_reference = find_undocumented_reference_pipelines(
        filenames, demo_doc_text_missing_example_beta
    )
    assert missing_reference == ["example-beta.yaml"]

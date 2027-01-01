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

"""REQ-PIPELINE-133 AC-003: the documents describe the final verdict and the exit-code input."""

import pytest

from artalized_pipeline.watchdog_repair import REPAIR_VERDICT_FINAL, REPAIR_VERDICT_OUTPUT
from tests.test_demo_pack_pipelines import REPO_ROOT

_DOCUMENTS = ["doc/nodes/script.md", "doc/repair-finding.md", "doc/pipeline-authoring.md"]


@pytest.mark.parametrize("relative_path", _DOCUMENTS)
def test_the_document_names_the_verdict_output_the_ending_value_and_the_exit_code(
    relative_path,
):
    text = (REPO_ROOT / relative_path).read_text(encoding="utf-8")

    assert f"`{REPAIR_VERDICT_OUTPUT}`" in text
    assert f"`{REPAIR_VERDICT_FINAL}`" in text
    assert "`exit_code`" in text
    assert "any other value" in text.lower() or "Any other value" in text


@pytest.mark.parametrize("relative_path", ["doc/nodes/script.md", "doc/repair-finding.md"])
def test_the_exit_code_is_documented_as_input_and_evidence_key(relative_path):
    text = (REPO_ROOT / relative_path).read_text(encoding="utf-8")

    assert "`exit_code` repair input" in text or "`exit_code` key of the evidence file" in text

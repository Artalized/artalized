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

"""REQ-PIPELINE-095 AC-002/AC-003: served-model mismatch warning helper."""

from artalized_pipeline.model_mapping import served_model_mismatch_warning


def test_match_returns_none() -> None:
    assert served_model_mismatch_warning("opus", "claude-opus-5-5", "claude-opus-5-5") is None


def test_mismatch_names_tier_requested_and_served() -> None:
    message = served_model_mismatch_warning("sonnet", "claude-sonnet-4-6", "claude-opus-5-5")
    assert message is not None
    assert "sonnet" in message
    assert "claude-sonnet-4-6" in message
    assert "claude-opus-5-5" in message


def test_nothing_requested_or_served_returns_none() -> None:
    assert served_model_mismatch_warning(None, None, "claude-opus-5-5") is None
    assert served_model_mismatch_warning("opus", "claude-opus-5-5", None) is None

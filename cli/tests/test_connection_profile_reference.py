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

"""The published connection-profile shape, checked against the emitter.

``doc/public-addon-api.md`` is the contract an add-on developer builds a pairing
step against without reading the CLI's source, so the document and the emitted
profile must agree in both directions: an emitted field the reference omits is
undocumented surface, and a documented field the emitter never produces is a
promise nothing keeps. These tests parse the reference's field table and compare
it with a profile built by ``build_connection_profile``. When they disagree, the
reference is wrong.
"""

import inspect
import re
from pathlib import Path

import pytest

from artalized_cli.addon import (
    CONNECTION_PROFILE_OPTIONAL_FIELDS,
    CONNECTION_PROFILE_REQUIRED_FIELDS,
    CONNECTION_PROFILE_VERSION,
    build_connection_profile,
)
from artalized_cli.commands import addon as addon_command

REFERENCE_PATH = Path(__file__).resolve().parent.parent.parent / "doc" / "public-addon-api.md"

_SECTION_HEADING = "## The connection profile"

# A registration reply from a current server: every field the emitter can draw on.
_COMPLETE_REPLY = {
    "type": "addon_registered",
    "identity": "branch-atlas",
    "label": "Branch Atlas",
    "added_at": "2026-01-01T00:00:00Z",
    "manifest": None,
    "credential": "opaque-token",
    "public_api_version": "1.0.0-alpha",
    "public_api_major": 1,
}

_ENDPOINT = "ws://127.0.0.1:8765"


def _profile_section() -> str:
    document = REFERENCE_PATH.read_text(encoding="utf-8")
    sections = document.split(_SECTION_HEADING)
    assert len(sections) == 2, (
        f"expected exactly one '{_SECTION_HEADING}' section in {REFERENCE_PATH}"
    )
    return sections[1].split("\n## ", 1)[0]


def _documented_fields() -> dict[str, str]:
    """Map each documented field name to its ``Required`` column value."""
    rows = re.findall(r"^\| `([a-z_]+)` \| (yes|no) \|", _profile_section(), re.MULTILINE)
    assert rows, f"no profile field table found in {REFERENCE_PATH}"
    return dict(rows)


class TestPublishedProfileShape:
    def test_the_reference_documents_every_emitted_field(self):
        profile = build_connection_profile(_COMPLETE_REPLY, _ENDPOINT)
        assert set(profile) <= set(_documented_fields())

    def test_the_reference_documents_no_field_the_emitter_never_produces(self):
        profile = build_connection_profile(_COMPLETE_REPLY, _ENDPOINT)
        assert set(_documented_fields()) <= set(profile)

    def test_the_required_column_matches_the_declared_optionality(self):
        documented = _documented_fields()
        assert {name for name, required in documented.items() if required == "yes"} == set(
            CONNECTION_PROFILE_REQUIRED_FIELDS
        )
        assert {name for name, required in documented.items() if required == "no"} == set(
            CONNECTION_PROFILE_OPTIONAL_FIELDS
        )

    def test_every_required_field_is_always_emitted(self):
        # Even from a server that carries none of the optional fields.
        minimal = {
            key: value
            for key, value in _COMPLETE_REPLY.items()
            if key not in CONNECTION_PROFILE_OPTIONAL_FIELDS
        }
        profile = build_connection_profile(minimal, _ENDPOINT)
        assert set(profile) == set(CONNECTION_PROFILE_REQUIRED_FIELDS)

    def test_the_documented_example_matches_an_emitted_profile(self):
        section = _profile_section()
        example = re.search(r"```json\n(\{.*?\})\n```", section, re.DOTALL)
        assert example is not None, "the profile section shows no example document"
        assert set(re.findall(r'"([a-z_]+)":', example.group(1))) == set(
            build_connection_profile(_COMPLETE_REPLY, _ENDPOINT)
        )

    def test_the_documented_profile_version_matches_the_constant(self):
        section = _profile_section()
        for literal in re.findall(r'"profile_version":\s*(\d+)', section):
            assert int(literal) == CONNECTION_PROFILE_VERSION
        assert f"currently `{CONNECTION_PROFILE_VERSION}`" in section


class TestTheEndpointIsNeverMissing:
    """A profile pairs a credential with the endpoint that issued it.

    A blank endpoint would still be a well-formed, exit-0 document, so nothing
    downstream could tell an operator the credential points nowhere. The
    endpoint is therefore load-bearing at both ends: no call site may omit it,
    and the builder refuses to render one without it.
    """

    def test_no_call_site_can_omit_the_endpoint(self):
        for function in (addon_command.cmd_register, addon_command._orchestrate):
            parameter = inspect.signature(function).parameters["endpoint"]
            assert parameter.default is inspect.Parameter.empty, (
                f"{function.__name__} defaults its endpoint, so a caller that "
                "forgets it emits a profile paired with nothing"
            )

    def test_the_builder_refuses_to_emit_a_profile_without_an_endpoint(self):
        with pytest.raises(ValueError, match="endpoint"):
            build_connection_profile(_COMPLETE_REPLY, "")

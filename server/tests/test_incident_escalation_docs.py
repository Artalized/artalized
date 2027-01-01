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

"""The incident escalation contract is documented where AC-001 requires.

AC-001 constrains *where* the contract lives as tightly as
what it says: it extends the incident surfaces REQ-SERVER-028 already published
instead of opening a parallel contract document, and it is reachable from the
add-on developer guide. These are executable assertions rather than a manual
review step, so the contract cannot quietly drift out of the place a pack author
looks for it.
"""

import re
from pathlib import Path

DOC_DIR = Path(__file__).resolve().parent.parent.parent / "doc"
WEBSOCKET_API = DOC_DIR / "server-websocket-api.md"
ADDON_API = DOC_DIR / "public-addon-api.md"
DEVELOPER_GUIDE = DOC_DIR / "addon-developer-guide.md"

CONTRACT_ANCHOR = "incident-escalation-contract"
CONTRACT_HEADING = "Incident escalation contract"

# The trackers a consumer might escalate into. None may appear on the platform
# side of the contract (AC-003): naming one in the prose would turn a
# vendor-neutral contract into a documented preference.
TRACKER_TOKENS = (
    "jira",
    "github",
    "gitlab",
    "asana",
    "trello",
    "servicenow",
    "zendesk",
    "bugzilla",
    "shortcut",
)


def _unwrapped(prose: str) -> str:
    """Collapse markdown line wrapping so a phrase assertion survives reflow.

    The contract's phrases are what the assertions pin; where the author's
    editor happened to break the line is not.
    """
    return re.sub(r"\s+", " ", prose)


def _section(document: str, heading: str) -> str:
    """Return the body of a markdown section, up to the next same-or-higher heading."""
    match = re.search(rf"^(#+) {re.escape(heading)}\s*$", document, re.MULTILINE)
    assert match is not None, f"section {heading!r} not found"
    level = len(match.group(1))
    rest = document[match.end() :]
    end = re.search(rf"^#{{1,{level}}} ", rest, re.MULTILINE)
    return rest[: end.start()] if end else rest


def test_the_contract_extends_the_existing_incident_section():
    """AC-001: the contract lives inside the incident section, not beside it."""
    document = WEBSOCKET_API.read_text(encoding="utf-8")
    incident_messages = _section(document, "Incident Messages")

    assert CONTRACT_HEADING in incident_messages
    # The signal, the detail, and the consume procedure are all named there.
    assert "incident_created" in incident_messages
    assert "incidents.list" in incident_messages
    assert "incident_key" in incident_messages


def test_no_parallel_contract_document_was_introduced():
    """AC-001: exactly one document defines the contract."""
    defining = [
        path
        for path in sorted(DOC_DIR.rglob("*.md"))
        if re.search(
            rf"^#+ {re.escape(CONTRACT_HEADING)}\s*$",
            path.read_text(encoding="utf-8"),
            re.MULTILINE,
        )
        and path != ADDON_API
    ]
    assert defining == [WEBSOCKET_API]


def test_the_documented_wire_object_carries_the_stable_identity():
    """AC-002: the identity is documented as part of the contract."""
    wire_object = _section(WEBSOCKET_API.read_text(encoding="utf-8"), "Incident wire object")
    assert "incident_key" in wire_object
    assert "failure_signature" in wire_object
    # And the row id is documented as *not* being a substitute for it — a
    # consumer that keys on `id` breaks on the next store rebuild.
    assert "incidents.resolve" in wire_object


def test_the_contract_documents_the_catch_up_path():
    """AC-005: the reconnect procedure is part of the contract, not folklore."""
    contract = _section(WEBSOCKET_API.read_text(encoding="utf-8"), CONTRACT_HEADING)
    assert "incidents.list" in contract
    assert "disconnected" in contract.lower()


def test_the_contract_is_reachable_from_the_add_on_surfaces():
    """AC-001: a pack author reaches the contract from where they start."""
    addon_api = ADDON_API.read_text(encoding="utf-8")
    guide = DEVELOPER_GUIDE.read_text(encoding="utf-8")

    assert f"server-websocket-api.md#{CONTRACT_ANCHOR}" in addon_api
    assert f"public-addon-api.md#{CONTRACT_ANCHOR}" in guide
    # The anchor the guide points at resolves to a real heading.
    assert re.search(rf"^#+ {re.escape(CONTRACT_HEADING)}\s*$", addon_api, re.MULTILINE)


def test_the_contract_prose_names_no_tracker():
    """AC-003: no consumer's destination leaks into the contract."""
    contract = _section(WEBSOCKET_API.read_text(encoding="utf-8"), CONTRACT_HEADING)
    addon_contract = _section(ADDON_API.read_text(encoding="utf-8"), CONTRACT_HEADING)

    for prose in (contract, addon_contract):
        lowered = prose.lower()
        for token in TRACKER_TOKENS:
            assert token not in lowered, f"tracker-specific token {token!r} in the contract"


def test_the_contract_names_the_grant_each_delivery_path_needs():
    """bug-001: an add-on consumer is told what its grants must cover.

    The contract is published to add-on authors, and add-on egress filtering is
    silent — a withheld broadcast produces no error frame. Documenting only the
    happy path would leave an author debugging an absence.
    """
    contract = _section(WEBSOCKET_API.read_text(encoding="utf-8"), CONTRACT_HEADING)
    lowered = contract.lower()

    # The broadcast: the frame's top-level run id is what resolves the scope.
    assert "run_id" in contract
    assert "grant" in lowered
    # The catch-up: an unscoped `incidents.list` fails closed to global scope.
    assert "pipeline_id" in contract
    assert "global scope" in lowered


def test_the_add_on_surface_repeats_the_grant_requirement():
    """bug-001: the author who starts at the add-on API is told there too."""
    addon_contract = _section(ADDON_API.read_text(encoding="utf-8"), CONTRACT_HEADING)
    lowered = addon_contract.lower()

    assert "grant" in lowered
    assert "fails closed" in lowered


def test_the_contract_names_the_catch_up_blind_spot():
    """bug-002: the resolved filter's loss window is documented, not implied.

    An incident created *and* resolved during a disconnect is in neither
    delivery path, and the consumer holds no cursor with which to notice.

    bug-004: the assertion pins the *remedy the prose prescribes*, not the bare
    presence of a word. Asserting on "unfiltered" alone passed while the prose
    used that one word for two different axes — scope and the `resolved`
    filter — and so prescribed a remedy an add-on had just been told it was not
    authorized to make.
    """
    contract = _section(WEBSOCKET_API.read_text(encoding="utf-8"), CONTRACT_HEADING)
    prose = _unwrapped(contract)

    assert "blind spot" in prose.lower()
    # The remedy moves the filter axis: omit `resolved`, keep the scope.
    assert "without the `resolved` filter" in prose
    assert "omit `resolved` entirely" in prose
    assert '`{"pipeline_id": "<registry id>"}`' in prose
    # And the reconciliation the consumer is pointed at.
    assert "incident_key" in prose


def test_the_contract_separates_the_scope_axis_from_the_resolved_filter():
    """bug-004: one term per axis, so the two notes cannot read as contradictory.

    The scope axis owns "unscoped" (a call carrying neither `pipeline_id` nor
    `run_id`); the filter axis is always spelled out as omitting `resolved`.
    Reusing one word for both is what made step 2 self-contradicting.
    """
    contract = _section(WEBSOCKET_API.read_text(encoding="utf-8"), CONTRACT_HEADING)

    prose = _unwrapped(contract).lower()

    assert "unscoped" in prose
    # The overloaded term is gone: it named both axes at once.
    assert "unfiltered" not in prose
    # The two axes are named as independent before either note moves one.
    assert "two independent axes" in prose


def test_the_contract_names_the_pipeline_id_the_catch_up_must_carry():
    """bug-005: the catch-up handle is the registry id, not the incident's own.

    Authorization dereferences the `pipeline_id` through the server's pipeline
    registry; an incident's stored `pipeline_id` is the producer's, which for a
    headless run or a sub-pipeline is the engine-config id the registry cannot
    resolve. Following the procedure with that id yields `not_authorized` for
    incidents the add-on is genuinely granted to read.
    """
    document = WEBSOCKET_API.read_text(encoding="utf-8")
    contract = _section(document, CONTRACT_HEADING)
    wire_object = _section(document, "Incident wire object")

    procedure = _unwrapped(contract)
    warning = _unwrapped(wire_object)

    # The procedure names the id and where it comes from.
    assert "registry pipeline id" in procedure.lower()
    assert "list_pipelines" in procedure
    assert "not_authorized" in procedure
    # The wire object warns that its own field is not that handle.
    assert "not an authorization handle" in warning.lower()
    assert "list_pipelines" in warning


def test_the_add_on_surface_repeats_the_registry_id_requirement():
    """bug-005: the author who starts at the add-on API is told there too."""
    addon_contract = _section(ADDON_API.read_text(encoding="utf-8"), CONTRACT_HEADING)

    assert "list_pipelines" in addon_contract
    assert "registry" in addon_contract.lower()


def test_the_contract_does_not_claim_the_incident_id_is_ever_the_registry_id():
    """bug-006: the wire object's `pipeline_id` is the config id on every run.

    The server creates the run row under its registry id but invokes the engine
    with `--run-id` alone, so the engine stamps incidents with the pipeline
    YAML's own `id`. The two therefore diverge on *every* run, including the
    server-triggered shape a pack author is almost certainly in. The earlier
    prose said they coincide there, which invited exactly the `not_authorized`
    reuse the paragraph exists to prevent.
    """
    document = WEBSOCKET_API.read_text(encoding="utf-8")
    warning = _unwrapped(_section(document, "Incident wire object"))
    procedure = _unwrapped(_section(document, CONTRACT_HEADING))

    # The wire-object note states the always-diverges rule positively.
    assert "always the producing engine config's id" in warning
    assert "never the server's registry id" in warning
    assert "server-triggered ones included" in warning
    # The step-2 note agrees rather than contradicting it.
    assert "always diverge" in procedure
    assert "server-triggered ones included" in procedure
    # And the retracted claim is gone from both.
    assert "coincide" not in warning
    assert "coincide" not in procedure


def test_the_contract_qualifies_run_id_scoping():
    """bug-007: `run_id` resolves through the registry too, so it can fail closed.

    `_scope_for_run` reads `runs.pipeline_id` and hands it to the same registry
    lookup a `pipeline_id` goes through, returning the global scope for any id
    the registry cannot dereference. Calling `run_id` scoping unconditionally
    'equally valid' promised a consumer an authorization outcome the server does
    not deliver.
    """
    document = WEBSOCKET_API.read_text(encoding="utf-8")
    procedure = _unwrapped(_section(document, CONTRACT_HEADING))
    warning = _unwrapped(_section(document, "Incident wire object"))

    assert "and then through the pipeline registry" in procedure
    assert "only when the owning run itself carries a registry id" in procedure
    assert "falls through to the global scope exactly like an unscoped call" in procedure
    # The wire-object note carries the same qualification, not the old absolute.
    assert "and then through the registry" in warning
    assert "always resolves through the run record" not in warning
    assert "equally valid" not in procedure


def test_the_contract_bounds_what_registry_id_scoping_returns():
    """bug-007: registry-id matching is not complete, and the boundary is stated.

    The filter's OR-join reaches an incident stamped with the config id only
    through its owning run row. A headless run's row carries the config id, and
    a sub-pipeline's incidents carry a composite `<run id>/<invocation node>`
    scope that names no run row at all, so neither leg matches — silently. The
    prose must name that set and say where it stands, because the same scope
    resolution also gates the broadcast: those incidents are out of reach for a
    workspace-scoped add-on rather than lost on reconnect.
    """
    document = WEBSOCKET_API.read_text(encoding="utf-8")
    procedure = _unwrapped(_section(document, CONTRACT_HEADING))

    # The retracted absolute is gone.
    assert "Matching is unaffected by the choice" not in procedure
    # The guarantee is stated with its precondition.
    assert (
        "as long as the incident's `run_id` names a run row created under "
        "that registry id" in procedure
    )
    # The excluded set is enumerated, both members named.
    assert "are **not** returned" in procedure
    assert "a hermetic test run executed by the internal worker" in procedure
    assert "`<run id>/<invocation node>`" in procedure
    # And the boundary is stated rather than left to inference.
    assert "outside every workspace-scoped handle" in procedure
    assert "the same resolution gates broadcast egress" in procedure


def test_the_add_on_surface_carries_the_corrected_pipeline_id_rule():
    """bug-006 / bug-007: the add-on-first reader gets the same rule, not the old one."""
    addon_document = ADDON_API.read_text(encoding="utf-8")
    addon_contract = _unwrapped(_section(addon_document, CONTRACT_HEADING))

    assert "always the producing engine config's id, never the registry id" in addon_contract
    assert "when its own run row carries a registry id" in addon_contract
    assert "does not always dereference" not in addon_contract

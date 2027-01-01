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

"""Assistant-backend registry and contract (REQ-PIPELINE-093 AC-001/AC-004)."""

import pytest

from artalized_pipeline.assistant_backends import (
    AssistantBackend,
    BackendCapabilities,
    UnknownAssistantBackendError,
    get_backend,
    register_backend,
    registered_backend,
    registered_backend_names,
    registry,
    resolve_backend_for_execution,
    set_execution_fallback,
    unregister_backend,
)


class _Stub(AssistantBackend):
    capabilities = BackendCapabilities()

    def __init__(self, name: str) -> None:
        self.name = name

    def run_agent_node(self, inv):
        return "", None

    def run_agent_router_node(self, inv):
        return ""


@pytest.fixture(autouse=True)
def _clean_fallback():
    # Restore (not clear): importing the Claude backend installs the process-wide fallback.
    original = registry._execution_fallback
    yield
    set_execution_fallback(original)


def test_register_and_get_round_trip():
    backend = _Stub("unit-one")
    register_backend(backend)
    try:
        assert get_backend("unit-one") is backend
        assert "unit-one" in registered_backend_names()
    finally:
        unregister_backend("unit-one")


def test_duplicate_registration_is_refused_unless_replaced():
    first, second = _Stub("unit-dup"), _Stub("unit-dup")
    register_backend(first)
    try:
        with pytest.raises(ValueError, match="already registered"):
            register_backend(second)
        register_backend(second, replace=True)
        assert get_backend("unit-dup") is second
    finally:
        unregister_backend("unit-dup")


def test_unknown_name_error_names_the_value_and_lists_registered():
    with registered_backend(_Stub("unit-known")):
        with pytest.raises(UnknownAssistantBackendError) as excinfo:
            get_backend("no-such-tool")

    assert "no-such-tool" in str(excinfo.value)
    assert "unit-known" in str(excinfo.value)


def test_context_manager_unregisters_on_exit_and_on_error():
    with pytest.raises(RuntimeError):
        with registered_backend(_Stub("unit-ctx")):
            raise RuntimeError
    assert "unit-ctx" not in registered_backend_names()


def test_capability_defaults():
    caps = BackendCapabilities()

    assert caps.records_sessions is True
    assert caps.requires_agent_directory is True
    assert caps.supports_session_control is False
    assert caps.grants_oauth_session is False
    assert caps.execution == "subprocess"


def test_fallback_applies_only_to_execution_resolution():
    fallback = _Stub("fallback")
    set_execution_fallback(lambda name: fallback)

    assert resolve_backend_for_execution("never-registered-tool") is fallback
    with pytest.raises(UnknownAssistantBackendError):
        get_backend("never-registered-tool")


def test_execution_resolution_without_fallback_is_strict():
    set_execution_fallback(None)
    with pytest.raises(UnknownAssistantBackendError):
        resolve_backend_for_execution("never-registered-tool")


def test_default_resolve_model_id_maps_tier_and_passes_through_none():
    backend = _Stub("unit-model")

    assert backend.resolve_model_id(None, {"sonnet": "m-1"}) is None
    assert backend.resolve_model_id("sonnet", {"sonnet": "m-1"}) == "m-1"

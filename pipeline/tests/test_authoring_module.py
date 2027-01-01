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

"""The authoring module is a pure, versioned, server-free re-export surface."""

import importlib
import re
import subprocess
import sys

import pytest

from artalized_pipeline import authoring

SEMVER = re.compile(r"^\d+\.\d+\.\d+$")

# One representative name per category REQ-PLATFORM-077 AC 7 requires.
REQUIRED_CATEGORY_NAMES = {
    "validation": "validate_pipeline_startup",
    "efficiency check": "check_pipeline_file",
    "exercises": "parse_exercises",
    "when expressions": "parse_when_expression",
    "output rendering": "render_final_message_block",
    "shim rendering": "quoted_output_line",
    "node capability table": "NODE_EXECUTABLE_ALLOWLIST",
    "model mapping": "DEFAULT_MODEL_IDS",
    "pack source variable": "AUTHORED_PACK_SOURCE_ENV_VAR",
}

HOME_MODULE_BY_NAME = {
    "validate_pipeline_startup": "engine",
    "EfficiencyFinding": "efficiency_check",
    "HANDBOOK_PATH": "efficiency_check",
    "PIPELINE_SCOPE": "efficiency_check",
    "RULE_ANCHORS": "efficiency_check",
    "RULE_NOTHING_TO_DO": "efficiency_check",
    "SEVERITY_ERROR": "efficiency_check",
    "WAIVABLE_RULES": "efficiency_check",
    "check_pipeline_file": "efficiency_check",
    "ExerciseError": "exercises",
    "SCHEMA_VERSION": "exercises",
    "parse_exercises": "exercises",
    "WhenExpressionError": "when_expr",
    "parse_when_expression": "when_expr",
    "INPUT_DECODE": "command_node_shim",
    "quoted_output_line": "command_node_shim",
    "VALID_OUTPUT_TYPES": "output_schema",
    "render_final_message_block": "output_schema",
    "NODE_EXECUTABLE_ALLOWLIST": "node_capabilities",
    "DEFAULT_MODEL_IDS": "model_mapping",
    "AUTHORED_PACK_SOURCE_ENV_VAR": "pack_resolution",
    "PACK_SOURCE_ENV_VAR": "pack_resolution",
    "launch_metadata_problems": "agent_skill",
    "platform_features": "platform_features",
}


def test_authoring_version_is_semver():
    assert SEMVER.match(authoring.AUTHORING_VERSION)


@pytest.mark.parametrize("category,name", sorted(REQUIRED_CATEGORY_NAMES.items()))
def test_every_required_category_is_exported(category, name):
    assert name in authoring.__all__, f"{category}: {name} missing from authoring.__all__"


def test_all_names_resolve_to_the_home_module_object():
    for name in authoring.__all__:
        home = importlib.import_module(f"artalized_pipeline.{HOME_MODULE_BY_NAME[name]}")
        assert getattr(authoring, name) is getattr(home, name), name


def test_all_lists_exactly_the_documented_surface():
    assert set(authoring.__all__) == set(HOME_MODULE_BY_NAME)
    assert len(authoring.__all__) == len(set(authoring.__all__))


def _run_isolated(code: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=False
    )


def test_imports_with_the_server_package_blocked():
    result = _run_isolated(
        "import sys; sys.modules['artalized_server']=None; import artalized_pipeline.authoring"
    )
    assert result.returncode == 0, result.stderr


def test_clean_import_does_not_load_the_server_package():
    result = _run_isolated(
        "import sys; import artalized_pipeline.authoring; "
        "sys.exit(1 if any(m == 'artalized_server' or m.startswith('artalized_server.') "
        "for m in sys.modules) else 0)"
    )
    assert result.returncode == 0, result.stderr

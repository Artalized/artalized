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

"""Versioned import surface for pack generators and authoring tools.

A generator runs in the platform's own environment and imports everything it
needs from this one module, so a generator and the engine cannot drift. Every
name is a plain re-export of its home module: this module adds no behaviour.

Compatibility rule for `AUTHORING_VERSION` (semver): removing or changing a
name bumps the major version; adding a name bumps the minor version. The
version is an input to the generated-pack content key, so changing the surface
invalidates every generated pack.

The pipeline distribution does not depend on the server; this module must stay
importable without it.
"""

from artalized_pipeline.agent_skill import launch_metadata_problems
from artalized_pipeline.command_node_shim import INPUT_DECODE, quoted_output_line
from artalized_pipeline.efficiency_check import (
    HANDBOOK_PATH,
    PIPELINE_SCOPE,
    RULE_ANCHORS,
    RULE_NOTHING_TO_DO,
    SEVERITY_ERROR,
    WAIVABLE_RULES,
    EfficiencyFinding,
    check_pipeline_file,
)
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.exercises import SCHEMA_VERSION, ExerciseError, parse_exercises
from artalized_pipeline.model_mapping import DEFAULT_MODEL_IDS
from artalized_pipeline.node_capabilities import NODE_EXECUTABLE_ALLOWLIST
from artalized_pipeline.output_schema import VALID_OUTPUT_TYPES, render_final_message_block
from artalized_pipeline.pack_resolution import AUTHORED_PACK_SOURCE_ENV_VAR, PACK_SOURCE_ENV_VAR
from artalized_pipeline.platform_features import platform_features
from artalized_pipeline.when_expr import WhenExpressionError, parse_when_expression

AUTHORING_VERSION = "1.1.0"

__all__ = [
    "AUTHORED_PACK_SOURCE_ENV_VAR",
    "DEFAULT_MODEL_IDS",
    "HANDBOOK_PATH",
    "INPUT_DECODE",
    "NODE_EXECUTABLE_ALLOWLIST",
    "PACK_SOURCE_ENV_VAR",
    "PIPELINE_SCOPE",
    "RULE_ANCHORS",
    "RULE_NOTHING_TO_DO",
    "SCHEMA_VERSION",
    "SEVERITY_ERROR",
    "VALID_OUTPUT_TYPES",
    "WAIVABLE_RULES",
    "EfficiencyFinding",
    "ExerciseError",
    "WhenExpressionError",
    "check_pipeline_file",
    "launch_metadata_problems",
    "parse_exercises",
    "parse_when_expression",
    "platform_features",
    "quoted_output_line",
    "render_final_message_block",
    "validate_pipeline_startup",
]

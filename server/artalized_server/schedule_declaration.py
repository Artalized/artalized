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

"""Reads the schedule a pipeline declares in its own YAML.

The pipeline's ``schedule: {cron: ...}`` block is the single source of its schedule: the server
registers it with the scheduler whenever it registers the pipeline and again on every start,
and nothing a client sends can arm one. This module is the one place the declaration is read,
so registration and startup agree on what a pipeline's schedule is.
"""

from pathlib import Path

import yaml

from artalized_pipeline.cron import validate_cron


def read_schedule_cron(yaml_path: Path) -> str | None:
    """Return the pipeline's declared ``schedule.cron``, or ``None`` when it declares none.

    A file that is missing, unreadable or not a pipeline mapping declares no schedule, mirroring
    ``read_auto_start``: registration tolerates a path registered before its YAML is written.

    Raises:
        ValueError: The ``schedule:`` block is present but is not ``{cron: <valid 5-field
            expression>}``. A pipeline that asked for a schedule is refused rather than
            registered without one.
    """
    try:
        parsed = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    pipeline_section = parsed.get("pipeline") if isinstance(parsed, dict) else None
    if not isinstance(pipeline_section, dict) or pipeline_section.get("schedule") is None:
        return None
    return _declared_cron(pipeline_section["schedule"])


def _declared_cron(schedule_block: object) -> str:
    """Return the validated cron expression of a ``schedule:`` block."""
    if not isinstance(schedule_block, dict):
        raise ValueError("'schedule' must be a mapping with a 'cron' expression")
    unknown_keys = sorted(str(key) for key in schedule_block if key != "cron")
    if unknown_keys:
        raise ValueError(f"'schedule' accepts only 'cron'; got {unknown_keys}")
    cron_expression = schedule_block.get("cron")
    if not isinstance(cron_expression, str) or not cron_expression.strip():
        raise ValueError("'schedule.cron' must be a non-empty 5-field cron expression")
    validate_cron(cron_expression)
    return cron_expression.strip()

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

"""A retry budget that follows a declared setting (REQ-PIPELINE-145).

``retry.max_attempts`` is a whole number, or ``{setting: <id>, offset: <int>}``: the run's
value of the integer setting ``<id>`` plus ``offset``. The object form is data, not an
expression: the schema validates it, an editor round-trips it, and the engine learns no
arithmetic grammar. The id is a bare setting id, as in a region condition
(REQ-PIPELINE-143) and in ``<stem>.config.json``, so a generator copies the upstream key
without a prefix.

The budget is read from the run's resolved settings (REQ-PIPELINE-141), which are immutable
for the run, so a retry, a resume and a nested pipeline resolve the same number.
"""

import re
from collections.abc import Mapping

from .models import ConfigSettingDeclaration, ConfigValueType, PipelineConfig, RetryBudget

_INTEGER_TEXT = re.compile(r"^[+-]?\d+$")


class RetryBudgetError(ValueError):
    """A retry budget cannot resolve to a non-negative whole number."""


def run_budget_values(config: PipelineConfig) -> dict[str, str]:
    """The canonical text of each declared setting for this run: declared defaults overlaid by resolved values."""
    values = {key: declaration.value for key, declaration in config.declared_config.items()}
    values.update({key: setting.value for key, setting in config.resolved_config.items()})
    return values


def resolve_budget(
    budget: RetryBudget,
    declared: Mapping[str, ConfigSettingDeclaration],
    values: Mapping[str, str],
) -> int:
    """The number of additional attempts *budget* grants for the run whose settings are *values*.

    Raises:
        RetryBudgetError: the setting is not declared by the pipeline's ``<stem>.config.json``
            (an engine-provided setting is not), is not declared as a number, holds a value that
            is not a whole number, or the sum with the offset is negative.
    """
    declaration = declared.get(budget.setting)
    if declaration is None:
        raise RetryBudgetError(
            f"'retry.max_attempts' names setting '{budget.setting}', which is not declared in "
            f"the pipeline's configuration file"
        )
    if declaration.type != ConfigValueType.NUMBER:
        raise RetryBudgetError(
            f"'retry.max_attempts' names setting '{budget.setting}', which is declared "
            f"as {declaration.type.value}; a budget needs an integer setting"
        )
    text = values.get(budget.setting, declaration.value)
    if not _INTEGER_TEXT.match(text.strip()):
        raise RetryBudgetError(
            f"'retry.max_attempts' names setting '{budget.setting}', whose value {text!r} "
            f"is not a whole number"
        )
    attempts = int(text) + budget.offset
    if attempts < 0:
        raise RetryBudgetError(
            f"'retry.max_attempts' resolves to {attempts} ({text} + {budget.offset} from "
            f"setting '{budget.setting}'); a budget must be at least 0"
        )
    return attempts


def budget_record(budget: RetryBudget, config: PipelineConfig) -> dict:
    """What the run records for one resolved budget: its inputs and the number of additional attempts."""
    values = run_budget_values(config)
    return {
        "setting": budget.setting,
        "offset": budget.offset,
        "value": values.get(budget.setting, ""),
        "max_attempts": resolve_budget(budget, config.declared_config, values),
    }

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

"""A pipeline's `schedule:` block is validated when the pipeline starts.

The server registers the cron expression a pipeline declares, so a malformed block must refuse
the pipeline at startup rather than leave one that never fires.
"""

from datetime import datetime
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.cron import cron_matches, validate_cron
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import ScheduleConfig

_NODES = {"step": {"type": "script", "script": "echo ok"}}


def _pipeline_path(tmp_path: Path, **declarations: object) -> Path:
    return h.write_yaml(tmp_path, h.minimal_pipeline(_NODES, **declarations))


class TestScheduleBlock:
    def test_a_valid_cron_expression_is_parsed_onto_the_config(self, tmp_path: Path) -> None:
        pipeline_path = _pipeline_path(tmp_path, schedule={"cron": " 0 * * * * "})

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.schedule == ScheduleConfig(cron="0 * * * *")

    def test_a_pipeline_without_a_schedule_has_none(self, tmp_path: Path) -> None:
        config = validate_pipeline_startup(tmp_path, _pipeline_path(tmp_path))

        assert config.schedule is None

    @pytest.mark.parametrize(
        "cron",
        [
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "0 24 * * *",
            "0 0 * * 7",
            "*/0 * * * *",
            "every hour",
        ],
    )
    def test_an_invalid_cron_expression_refuses_the_pipeline(
        self, tmp_path: Path, cron: str
    ) -> None:
        pipeline_path = _pipeline_path(tmp_path, schedule={"cron": cron})

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "schedule" in str(refusal.value)
        assert "cron" in str(refusal.value)

    @pytest.mark.parametrize(
        "schedule",
        [{}, {"cron": ""}, {"cron": 5}, {"cron": "0 * * * *", "timezone": "UTC"}, "0 * * * *", []],
    )
    def test_a_malformed_schedule_block_refuses_the_pipeline(
        self, tmp_path: Path, schedule: object
    ) -> None:
        pipeline_path = _pipeline_path(tmp_path, schedule=schedule)

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "schedule" in str(refusal.value)


class TestCronGrammar:
    def test_the_hourly_default_matches_the_top_of_every_hour_only(self) -> None:
        assert cron_matches("0 * * * *", datetime(2026, 10, 23, 14, 0))
        assert not cron_matches("0 * * * *", datetime(2026, 10, 23, 14, 1))

    def test_day_of_week_zero_is_sunday(self) -> None:
        assert cron_matches("0 9 * * 0", datetime(2026, 10, 25, 9, 0))
        assert not cron_matches("0 9 * * 0", datetime(2026, 10, 26, 9, 0))

    def test_a_valid_expression_passes_validation(self) -> None:
        validate_cron("*/15 0-6 1,15 * 1-5")


class TestTheReferenceExample:
    def test_example_schedule_declares_an_hourly_schedule_and_drops_overlapping_ticks(self) -> None:
        example = (
            Path(__file__).resolve().parents[2] / "packs/reference/pipelines/example-schedule.yaml"
        )

        config = load_pipeline_config(example)
        begin = next(node for node in config.nodes if node.id == "begin")

        assert config.schedule == ScheduleConfig(cron="0 * * * *")
        assert begin.start_config.max_concurrent_runs == 1
        assert begin.start_config.on_cap_reached == "drop"

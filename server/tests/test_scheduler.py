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

from datetime import datetime, timezone

import pytest

from artalized_pipeline.cron import cron_matches, validate_cron
from artalized_server.scheduler import Scheduler

# ---------------------------------------------------------------------------
# Cron expression validation
# ---------------------------------------------------------------------------


class TestValidateCron:
    def test_valid_every_minute(self):
        validate_cron("* * * * *")

    def test_valid_specific_time(self):
        validate_cron("30 2 * * *")

    def test_valid_with_ranges(self):
        validate_cron("0-30 9-17 * * 1-5")

    def test_valid_with_steps(self):
        validate_cron("*/15 * * * *")

    def test_valid_with_lists(self):
        validate_cron("0,15,30,45 * * * *")

    def test_rejects_too_few_fields(self):
        with pytest.raises(ValueError, match="5 fields"):
            validate_cron("* * *")

    def test_rejects_too_many_fields(self):
        with pytest.raises(ValueError, match="5 fields"):
            validate_cron("* * * * * *")

    def test_rejects_out_of_range_minute(self):
        with pytest.raises(ValueError):
            validate_cron("60 * * * *")

    def test_rejects_out_of_range_hour(self):
        with pytest.raises(ValueError):
            validate_cron("0 24 * * *")

    def test_rejects_out_of_range_day_of_week(self):
        with pytest.raises(ValueError):
            validate_cron("0 0 * * 7")

    def test_rejects_invalid_step(self):
        with pytest.raises(ValueError):
            validate_cron("*/0 * * * *")


# ---------------------------------------------------------------------------
# Cron matching
# ---------------------------------------------------------------------------


class TestCronMatches:
    def test_wildcard_matches_any_time(self):
        dt = datetime(2026, 4, 18, 14, 30, tzinfo=timezone.utc)
        assert cron_matches("* * * * *", dt) is True

    def test_specific_minute_matches(self):
        dt = datetime(2026, 4, 18, 14, 30, tzinfo=timezone.utc)
        assert cron_matches("30 * * * *", dt) is True

    def test_specific_minute_no_match(self):
        dt = datetime(2026, 4, 18, 14, 31, tzinfo=timezone.utc)
        assert cron_matches("30 * * * *", dt) is False

    def test_specific_hour_and_minute(self):
        dt = datetime(2026, 4, 18, 2, 0, tzinfo=timezone.utc)
        assert cron_matches("0 2 * * *", dt) is True

    def test_day_of_week_match(self):
        # 2026-04-18 is a Saturday (Python weekday=5, cron dow=6)
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("0 0 * * 6", dt) is True

    def test_day_of_week_no_match(self):
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("0 0 * * 1", dt) is False

    def test_range_match(self):
        dt = datetime(2026, 4, 18, 10, 0, tzinfo=timezone.utc)
        assert cron_matches("0 9-17 * * *", dt) is True

    def test_range_no_match(self):
        dt = datetime(2026, 4, 18, 20, 0, tzinfo=timezone.utc)
        assert cron_matches("0 9-17 * * *", dt) is False

    def test_step_match(self):
        dt = datetime(2026, 4, 18, 0, 15, tzinfo=timezone.utc)
        assert cron_matches("*/15 * * * *", dt) is True

    def test_step_no_match(self):
        dt = datetime(2026, 4, 18, 0, 7, tzinfo=timezone.utc)
        assert cron_matches("*/15 * * * *", dt) is False

    def test_list_match(self):
        dt = datetime(2026, 4, 18, 0, 45, tzinfo=timezone.utc)
        assert cron_matches("0,15,30,45 * * * *", dt) is True

    def test_month_match(self):
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("0 0 * 4 *", dt) is True

    def test_month_no_match(self):
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("0 0 * 6 *", dt) is False

    def test_day_of_month_match(self):
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("0 0 18 * *", dt) is True

    def test_malformed_returns_false(self):
        dt = datetime(2026, 4, 18, 0, 0, tzinfo=timezone.utc)
        assert cron_matches("bad expression", dt) is False


# ---------------------------------------------------------------------------
# Scheduler registration
# ---------------------------------------------------------------------------


class TestSchedulerRegistration:
    def test_register_creates_entry(self):
        s = Scheduler()
        s.register("pipe-1", "0 2 * * *")

        assert "pipe-1" in s._entries
        assert s._entries["pipe-1"].cron == "0 2 * * *"

    def test_unregister_removes_entry(self):
        s = Scheduler()
        s.register("pipe-1", "0 2 * * *")
        s.unregister("pipe-1")

        assert "pipe-1" not in s._entries

    def test_unregister_nonexistent_is_noop(self):
        s = Scheduler()
        s.unregister("pipe-1")

    def test_register_rejects_invalid_cron(self):
        s = Scheduler()
        with pytest.raises(ValueError):
            s.register("pipe-1", "bad")

    def test_register_overwrites_existing(self):
        s = Scheduler()
        s.register("pipe-1", "0 2 * * *")
        s.register("pipe-1", "30 3 * * *")

        assert s._entries["pipe-1"].cron == "30 3 * * *"


# ---------------------------------------------------------------------------
# Scheduler trigger loop
# ---------------------------------------------------------------------------


class TestSchedulerTrigger:
    async def test_start_stop_lifecycle(self):
        s = Scheduler(poll_interval=1)
        assert not s.running

        await s.start()
        assert s.running

        await s.stop()
        assert not s.running

    async def test_triggers_on_matching_cron(self):
        triggered: list[str] = []

        async def on_trigger(pipeline_id: str) -> None:
            triggered.append(pipeline_id)

        s = Scheduler(poll_interval=0, on_trigger=on_trigger)
        # Register with wildcard so it always matches
        s.register("pipe-1", "* * * * *")
        # Clear last_fired so it triggers immediately
        s._last_fired.clear()

        await s._check_schedules()

        assert "pipe-1" in triggered

    async def test_does_not_trigger_on_non_matching_cron(self):
        triggered: list[str] = []

        async def on_trigger(pipeline_id: str) -> None:
            triggered.append(pipeline_id)

        s = Scheduler(poll_interval=0, on_trigger=on_trigger)
        # Register with a cron that only fires at minute 99 (impossible)
        # Use Feb 30 which never exists -- day 30 in month 2
        s.register("pipe-1", "0 0 30 2 *")

        await s._check_schedules()

        assert triggered == []

    async def test_fires_at_most_once_per_minute(self):
        triggered: list[str] = []

        async def on_trigger(pipeline_id: str) -> None:
            triggered.append(pipeline_id)

        s = Scheduler(poll_interval=0, on_trigger=on_trigger)
        s.register("pipe-1", "* * * * *")

        await s._check_schedules()
        await s._check_schedules()

        assert len(triggered) == 1

    async def test_no_trigger_when_no_callback(self):
        s = Scheduler(poll_interval=0, on_trigger=None)
        s.register("pipe-1", "* * * * *")

        # Should not raise
        await s._check_schedules()

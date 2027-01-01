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

"""A second server on a state database in use refuses to start instead of ending the first one's runs."""

from pathlib import Path

import pytest

from artalized_server.state_database_lock import (
    StateDatabaseInUseError,
    lock_state_database,
    record_lock_holder,
)


def test_a_state_database_has_one_server_at_a_time(tmp_path: Path) -> None:
    database = tmp_path / "state.db"
    first = lock_state_database(database)
    assert first is not None
    record_lock_holder(first, 4242)

    with pytest.raises(StateDatabaseInUseError, match=r"pid 4242.*--db"):
        lock_state_database(database)

    first.close()
    second = lock_state_database(database)
    assert second is not None
    second.close()

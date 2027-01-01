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
"""A blocking call a test holds open, to prove by order that nothing waits on it."""

import threading

# How long a held call blocks when the code under test wrongly waits on it. It only
# bounds that failure: a passing test releases the call and never waits this long.
GIVE_UP_SECONDS = 10


class HeldCall:
    """Blocks the thread that calls `hold` until the test calls `release`.

    A test that compares elapsed time with a fixed delay fails on a busy machine. With a
    held call it asserts `not held.gave_up` after the reply: a server that waited on the
    call could only have replied once the call gave up.
    """

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.gave_up = False
        self._released = threading.Event()

    def hold(self) -> None:
        self.entered.set()
        if not self._released.wait(GIVE_UP_SECONDS):
            self.gave_up = True

    def release(self) -> None:
        self._released.set()

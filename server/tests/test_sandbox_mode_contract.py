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

"""Contract test: the sandbox-mode vocabulary must be identical in both packages.

`artalized_server.dev_config` re-declares the engine's `ARTALIZED_SANDBOX` env
var name and its legal mode values instead of importing them, because
`artalized-pipeline` is a *dev-only* dependency of `artalized-server` (see
`server/pyproject.toml`): the server never imports the engine at runtime, and
`dev_config` runs on the code path every server start executes, so a runtime
import there would fail outright on a published, checkout-free install.

That leaves the copy enforced by nothing -- the same convention-only sync that
already drifted once in `pack_resolution.py` and is now mechanically checked
there. This is the equivalent check for the sandbox vocabulary. If the engine
renames the variable or adds a third mode, the server would keep validating
against the old vocabulary and either reject a mode the engine accepts or
export one it does not. This is the test that catches it.
"""

from artalized_pipeline import engine_config
from artalized_server import dev_config


class TestTheSandboxVocabularyIsMirrored:
    def test_the_env_var_name_matches_the_engine(self) -> None:
        assert dev_config.SANDBOX_MODE_ENV_VAR == engine_config.SANDBOX_MODE_ENV_VAR

    def test_the_legal_mode_values_match_the_engine(self) -> None:
        assert set(dev_config.SANDBOX_MODES) == set(engine_config.SANDBOX_MODES)

    def test_the_enforced_mode_literal_matches_the_engine(self) -> None:
        """The server's warning threshold keys off this exact value."""
        assert dev_config.SANDBOX_MODE_ENFORCED == engine_config.SANDBOX_MODE_ENFORCED

    def test_the_disabled_mode_literal_matches_the_engine(self) -> None:
        assert dev_config.SANDBOX_MODE_DISABLED == engine_config.SANDBOX_MODE_DISABLED

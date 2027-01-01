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

"""REQ-BUG-041 AC-001: a step can start headless Chromium under the default memory limit.

Chromium reserves over a TiB of address space and uses well under a GiB, so under the
address-space cap it crashed at start.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from tests.delegated_unit import requires_delegated_unit, run_in_unit

_CANDIDATES = ("google-chrome", "google-chrome-stable", "chromium")
_SYSTEM_DIRECTORIES = (Path("/usr"), Path("/opt"))


def _installed_browser() -> str | None:
    """Return a browser the sandbox can see. A snap launcher is not one: snaps live elsewhere."""
    for name in _CANDIDATES:
        found = shutil.which(name)
        resolved = Path(found).resolve() if found else None
        if resolved and any(resolved.is_relative_to(root) for root in _SYSTEM_DIRECTORIES):
            return found
    return None


@pytest.fixture
def browser() -> str:
    found = _installed_browser()
    if found is None:
        message = f"none of {', '.join(_CANDIDATES)} is installed under /usr or /opt"
        if os.environ.get("ARTALIZED_SANDBOX_TESTS") == "required":
            pytest.fail(message)
        pytest.skip(message)
    return found


# The page writes its text with JavaScript, so reading it proves that the page process ran.
_SETUP = """
import json, os
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.runner import execute_agent_node, execute_node

assert "ARTALIZED_SANDBOX_MEMORY_MB" not in os.environ
workspace = Path("workspace").resolve()
workspace.mkdir()
(workspace / "page.html").write_text(
    "<p id=text></p><script>text.textContent = 'sum ' + (40 + 2)</script>"
)
browse = (
    f"{os.environ['BROWSER']} --headless --no-sandbox --disable-gpu --disable-dev-shm-usage "
    f"--user-data-dir=$HOME/profile --dump-dom file://{workspace}/page.html"
)
"""

_SCRIPT_NODE = """
node = PipelineNode(id="browse", type=NodeType.SCRIPT, script=browse)
config = PipelineConfig(id="p", nodes=[node])
result = execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")[0]
"""

_AGENT_NODE = """
tools = Path("tools").resolve()
tools.mkdir()
stub = tools / "claude"
stub.write_text(f'''#!/usr/bin/python3
import json, subprocess
page = subprocess.run({browse!r}, shell=True, stdout=subprocess.PIPE, text=True).stdout
event = {{"type": "result", "subtype": "success", "is_error": False}}
print(json.dumps({{**event, "result": page, "session_id": "s"}}))
''')
stub.chmod(0o755)
os.environ["PATH"] = f"{tools}:{os.environ['PATH']}"
node = PipelineNode(id="browse", type=NodeType.AGENT, prompt="read the page")
config = PipelineConfig(id="p", ai_tool="claude", nodes=[node])
result = execute_agent_node(node, config, workspace, {}, "p")[0]
"""


@requires_delegated_unit
@pytest.mark.parametrize("mode", ["enforced", "disabled"])
@pytest.mark.parametrize("node", [_SCRIPT_NODE, _AGENT_NODE], ids=["script", "agent"])
def test_a_node_reads_a_page_in_headless_chromium(tmp_path, browser, node, mode):
    page = run_in_unit(
        tmp_path,
        _SETUP + node,
        environment={
            "ARTALIZED_SANDBOX": mode,
            "BROWSER": browser,
            "ANTHROPIC_API_KEY": "artalized-test-placeholder",
        },
    )

    assert "sum 42" in page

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

"""REQ-PIPELINE-148: a real-engine repair of a defect two imports deep.

The node script imports a sibling module, which appends a pack-local directory to
``sys.path`` and imports the defective module from there. Only the Agent Watchdog's
recovery skill invocation is replaced (by a function that writes the patched copy as
node-repair would); every node execution is the real ``runner.execute_node``.
"""

import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import tests._helpers as h
from artalized_pipeline import runner
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.patched_assets import patched_copy_directory

PIPELINE_ID = "test-pipeline"
RECOVERY_SUFFIX = "__agent_watchdog_recovery"
NODE_SCRIPT = """#!/usr/bin/env python3
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from node_support import run
print(run())
"""
NODE_SUPPORT = """import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parents[1] / "projection" / "scripts"))
import deep_module
import sibling_module

def run():
    return deep_module.value() + "+" + sibling_module.value()
"""
SIBLING = "def value():\n    return 'sibling-ok'\n"
DEEP_BROKEN = "def value():\n    raise RuntimeError('deep-broken')\n"
DEEP_FIXED = "def value():\n    return 'deep-repaired'\n"

_real_execute_node = runner.execute_node


def _write(path: Path, body: str, mode: int = 0o644) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(mode)
    return path


def _install_pack(workspace: Path) -> Path:
    pack_root = workspace / ".artalized" / "packs" / "testpack"
    _write(
        pack_root / "manifest.json",
        json.dumps({"name": "testpack", "ai_tool": "artalized-mock-agent"}),
    )
    _write(pack_root / "scripts" / "node.py", NODE_SCRIPT, 0o755)
    _write(pack_root / "scripts" / "node_support.py", NODE_SUPPORT)
    _write(pack_root / "scripts" / "sibling_module.py", SIBLING)
    _write(pack_root / "projection" / "scripts" / "deep_module.py", DEEP_BROKEN)
    (pack_root / "pipelines").mkdir(parents=True, exist_ok=True)
    return pack_root


def _write_pipeline(workspace: Path, pack_root: Path) -> Path:
    h.write_contract(workspace, "recovery-skill")
    return h.write_pipeline(
        pack_root / "pipelines",
        h.minimal_pipeline(
            {
                "node": {
                    "type": "script",
                    "script": "testpack:scripts/node.py",
                    "outputs": {"output": "stdout"},
                },
                "after": {
                    "type": "script",
                    "script": "cat",
                    "input": {"upstream_output": "${nodes.node.output}"},
                },
            },
            watchdog={"skill": "recovery-skill"},
        ),
    )


def _supply_patched_copy(tmp_path: Path, files: dict[str, str]):
    def side_effect(node, *args, **kwargs):
        if node.id != f"node{RECOVERY_SUFFIX}":
            return _real_execute_node(node, *args, **kwargs)
        directory = patched_copy_directory(tmp_path, kwargs["run_id"], "node")
        for name, body in files.items():
            _write(directory / name, body, 0o755)
        return ("", None)

    return side_effect


def _run(tmp_path: Path, pipeline_path: Path, files: dict[str, str]):
    store = h.make_store(tmp_path)
    h.register(store, PIPELINE_ID)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    with patch(
        "artalized_pipeline.engine.execute_node",
        side_effect=_supply_patched_copy(tmp_path, files),
    ):
        result = run_pipeline(
            PIPELINE_ID,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return result, store, run["id"]


def _installed_digests(pack_root: Path) -> dict[str, str]:
    return {
        path.relative_to(pack_root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(pack_root.rglob("*.py"))
    }


def test_a_defect_two_imports_deep_is_repaired_and_an_unpatched_sibling_still_imports(tmp_path):
    pack_root = _install_pack(tmp_path)
    pipeline_path = _write_pipeline(tmp_path, pack_root)
    before = _installed_digests(pack_root)

    result, store, run_id = _run(tmp_path, pipeline_path, {"deep_module.py": DEEP_FIXED})

    assert "deep-repaired+sibling-ok" in result
    assert store.get_pipeline(PIPELINE_ID)["status"] != "failed"
    assert store.list_incidents(run_id=run_id) == []
    assert _installed_digests(pack_root) == before
    assert (pack_root / "projection/scripts/deep_module.py").read_text() == DEEP_BROKEN

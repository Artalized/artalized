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
"""REQ-UI-118: the read-only script.read verb (AC-002, AC-003, AC-004, AC-005 server half).

Set REGENERATE_UI_FIXTURES=1 to rewrite ``artalized_server/wire_fixtures/script_wire.json``; the
default run fails when the checked-in fixture has drifted from the real replies.
"""

# ruff: noqa: F811

import hashlib
import json
import os
import re
from pathlib import Path

import pytest

from artalized_pipeline.generated_packs import (
    compute_generation_key,
    generated_pack_directory,
    generated_pack_store,
)
from artalized_pipeline.pack_generator import generating_extensions
from artalized_server.capabilities import (
    Capability,
    ScopeSource,
    Stability,
    classified_verbs,
    required_capability,
    scope_sources,
    verb_stability,
)
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR
from tests.test_skill_verbs import _call, server  # noqa: F401  (fixtures are consumed by name)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
FIXTURE_PATH = WIRE_FIXTURE_DIR / "script_wire.json"
SCRIPT_BODY = "#!/bin/sh\necho hello\n"


def _hash(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _read(workspace, ref) -> dict:
    return {"type": "script.read", "workspace": str(workspace), "script_ref": ref}


def _write_script(path: Path, body: str = SCRIPT_BODY) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


@pytest.fixture
def platform_packs(tmp_path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    return pack_source


@pytest.fixture
def workspace(tmp_path, platform_packs) -> Path:
    root = tmp_path / "ws"
    root.mkdir()
    return root


async def test_workspace_owned_script_reads_with_its_content_and_path(server, workspace):
    _write_script(workspace / "demo" / "scripts" / "check.sh")

    reply = await _call(server, _read(workspace, "demo/scripts/check.sh"))

    assert reply["type"] == "script.read_ok"
    assert reply["content"] == SCRIPT_BODY
    assert reply["content_hash"] == _hash(SCRIPT_BODY)
    assert reply["path"] == "demo/scripts/check.sh"
    assert reply["read_only"] is True
    assert reply["pack"] is None


async def test_authored_pack_script_reads_and_names_its_pack(server, workspace):
    _write_script(workspace / ".artalized" / "packs" / "flowpack" / "scripts" / "run.sh")

    reply = await _call(server, _read(workspace, "flowpack:scripts/run.sh"))

    assert reply["type"] == "script.read_ok"
    assert reply["content"] == SCRIPT_BODY
    assert reply["pack"] == "flowpack"
    assert reply["path"] == ".artalized/packs/flowpack/scripts/run.sh"
    assert reply["read_only"] is True


async def test_platform_pack_script_reads_without_leaking_the_host_path(
    server, workspace, platform_packs, tmp_path
):
    _write_script(platform_packs / "reference" / "scripts" / "greet.sh")

    reply = await _call(server, _read(workspace, "reference:scripts/greet.sh"))

    assert reply["type"] == "script.read_ok"
    assert reply["pack"] == "reference"
    assert reply["path"] == "reference:scripts/greet.sh"
    assert str(platform_packs) not in json.dumps(reply)


async def test_generated_pack_script_reads_from_the_generated_layer(server, workspace, monkeypatch):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    (workspace / ".artalized").mkdir(exist_ok=True)
    (workspace / ".artalized" / "reference-generator").mkdir()
    (workspace / ".artalized" / "reference-generator" / "input.json").write_text("{}")
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": ["reference"]})
    )
    name = "reference-generated"
    owner = generating_extensions(workspace)[name]
    published = generated_pack_directory(workspace, name, compute_generation_key(workspace, owner))
    _write_script(published / "scripts" / "greet.sh")
    (published / "manifest.json").write_text(json.dumps({"name": name}))

    reply = await _call(server, _read(workspace, f"{name}:scripts/greet.sh"))

    assert reply["type"] == "script.read_ok"
    assert reply["content"] == SCRIPT_BODY
    assert reply["pack"] == name
    assert reply["path"].startswith(f".artalized/packs-generated/{name}/")
    assert reply["path"].endswith("/scripts/greet.sh")


@pytest.mark.parametrize(
    "ref",
    [
        "../secret.sh",
        "demo/../../secret.sh",
        "flowpack:../secret.sh",
        "flowpack:scripts/../../secret.sh",
        "demo\\scripts\\check.sh",
        "flowpack:scripts\\run.sh",
        "demo//check.sh",
        "./check.sh",
        "   ",
    ],
)
async def test_malformed_or_traversing_reference_is_refused_without_reading(
    server, workspace, tmp_path, ref
):
    (tmp_path / "secret.sh").write_text("hunter2", encoding="utf-8")
    _write_script(workspace / ".artalized" / "packs" / "flowpack" / "scripts" / "run.sh")

    reply = await _call(server, _read(workspace, ref))

    assert reply["type"] == "script.read_error"
    assert reply["code"] == "invalid_reference"
    assert "hunter2" not in json.dumps(reply)


async def test_absolute_path_outside_the_workspace_is_refused(server, workspace, tmp_path):
    secret = _write_script(tmp_path / "elsewhere" / "secret.sh", "hunter2")

    reply = await _call(server, _read(workspace, str(secret)))

    assert (reply["type"], reply["code"]) == ("script.read_error", "outside_workspace")
    assert "hunter2" not in json.dumps(reply)


async def test_symlink_pointing_outside_workspace_and_pack_is_refused(server, workspace, tmp_path):
    secret = _write_script(tmp_path / "elsewhere" / "secret.sh", "hunter2")
    link = workspace / ".artalized" / "packs" / "flowpack" / "scripts" / "run.sh"
    link.parent.mkdir(parents=True)
    link.symlink_to(secret)

    pack_reply = await _call(server, _read(workspace, "flowpack:scripts/run.sh"))
    plain = workspace / "demo" / "scripts" / "link.sh"
    plain.parent.mkdir(parents=True)
    plain.symlink_to(secret)
    workspace_reply = await _call(server, _read(workspace, "demo/scripts/link.sh"))

    assert pack_reply["code"] == "outside_workspace"
    assert workspace_reply["code"] == "outside_workspace"
    assert "hunter2" not in json.dumps([pack_reply, workspace_reply])


async def test_missing_script_is_not_found_and_names_the_reference(server, workspace):
    for ref in ("demo/scripts/ghost.sh", "flowpack:scripts/ghost.sh"):
        reply = await _call(server, _read(workspace, ref))

        assert (reply["type"], reply["code"]) == ("script.read_error", "not_found")
        assert ref in reply["message"]
        assert reply["script_ref"] == ref


async def test_inline_script_body_has_no_file_to_open(server, workspace):
    reply = await _call(server, _read(workspace, "echo hello"))

    assert reply["code"] == "not_found"


async def test_directory_reference_is_not_found(server, workspace):
    (workspace / "demo" / "scripts").mkdir(parents=True)

    reply = await _call(server, _read(workspace, "demo/scripts"))

    assert reply["code"] == "not_found"


async def test_missing_fields_are_refused(server, workspace):
    no_ref = await _call(server, {"type": "script.read", "workspace": str(workspace)})
    no_workspace = await _call(server, {"type": "script.read", "script_ref": "a.sh"})

    assert (no_ref["type"], no_ref["code"]) == ("script.read_error", "missing_fields")
    assert no_workspace["code"] == "missing_fields"


async def test_non_text_script_reports_io_error(server, workspace):
    binary = workspace / "demo" / "scripts" / "blob.bin"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"\xff\xfe\x00")

    reply = await _call(server, _read(workspace, "demo/scripts/blob.bin"))

    assert reply["code"] == "io_error"


def test_script_read_is_registered_with_skill_read_parity():
    assert required_capability("script.read") is Capability.READ
    assert scope_sources("script.read") == scope_sources("skill.read")
    assert scope_sources("script.read") == (ScopeSource.WORKSPACE_PATH,)
    assert verb_stability("script.read") is Stability.PUBLIC
    assert required_capability("script.read") is required_capability("skill.read")


def test_no_script_write_verb_exists(server):
    assert "script.write" not in classified_verbs()
    assert "script.write" not in server._handlers
    for path in (REPOSITORY_ROOT / "server" / "artalized_server").glob("*.py"):
        assert "script.write" not in path.read_text(encoding="utf-8"), path
    reference = REPOSITORY_ROOT / "doc" / "public-addon-api.md"
    assert "script.write" not in reference.read_text(encoding="utf-8")


def test_script_read_is_documented_in_the_public_addon_reference():
    reference = (REPOSITORY_ROOT / "doc" / "public-addon-api.md").read_text(encoding="utf-8")

    assert "| `script.read` | public | read |" in reference
    assert "`script.read`" in reference.split("## Node replay", 1)[1]


def _generated_script_candidates() -> list[tuple[str, Path]]:
    """Every script a generated acme pack already published for this repository."""
    store = generated_pack_store(REPOSITORY_ROOT)
    found = []
    name = "acme"
    found.extend((name, path) for path in sorted((store / name).glob("*/scripts/**/*.sh")))
    return found


async def test_real_server_reads_a_generated_acme_pack_script(server):
    candidates = _generated_script_candidates()
    if not candidates:
        pytest.skip("no generated acme pack has been published for this repository")
    name, script = candidates[0]
    pack_directory = generated_pack_store(REPOSITORY_ROOT) / name
    key_directory = pack_directory / script.relative_to(pack_directory).parts[0]
    reference = f"{name}:{script.relative_to(key_directory).as_posix()}"

    reply = await _call(server, _read(REPOSITORY_ROOT, reference))

    assert reply["type"] == "script.read_ok", reply
    assert reply["pack"] == name
    assert reply["content"] == script.read_text(encoding="utf-8")


async def test_ui_script_wire_fixture_matches_the_real_replies(server, workspace):
    """artalized_server/wire_fixtures/script_wire.json holds the real handler's replies."""
    _write_script(
        workspace / ".artalized" / "packs" / "flowpack" / "scripts" / "run.sh",
        "#!/bin/sh\necho flow\n",
    )
    _write_script(workspace / "demo" / "scripts" / "check.py", "print('check')\n")
    captured = {
        "read_ok_pack_shell": await _call(server, _read(workspace, "flowpack:scripts/run.sh")),
        "read_ok_workspace_python": await _call(server, _read(workspace, "demo/scripts/check.py")),
        "read_error_not_found": await _call(server, _read(workspace, "flowpack:scripts/ghost.sh")),
    }
    normalised = json.loads(json.dumps(captured).replace(str(workspace), "/workspace"))
    rendered = json.dumps(normalised, indent=2) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        FIXTURE_PATH.write_text(rendered)

    assert json.loads(FIXTURE_PATH.read_text()) == normalised
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", normalised["read_ok_pack_shell"]["content_hash"])

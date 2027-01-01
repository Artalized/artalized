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

"""A registered project gets the pipeline a typed name means, when it lacks it."""

from __future__ import annotations

import asyncio
import io
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_cli.first_use_registration import add_missing_pipeline, included_pack_of
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from tests.fakes import FakeServerClient


@pytest.fixture
def repository(tmp_path: Path) -> Iterator[Path]:
    root = tmp_path / "repository"
    pipelines = root / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "changelog.yaml").write_text("pipeline: {}\n", encoding="utf-8")
    yield root
    unbind_config_root(root)


def _add(repository: Path, reference: str, replies: dict) -> tuple[bool, list[dict], str]:
    client = FakeServerClient(replies)
    stderr = io.StringIO()

    async def add() -> bool:
        await client.connect()
        return await add_missing_pipeline(
            client, "project-1", repository, reference, stdout=io.StringIO(), stderr=stderr
        )

    return asyncio.run(add()), client.sent_requests, stderr.getvalue()


_REGISTERED = {"register_pipeline": lambda _m: {"type": "pipeline_registered", "pipeline_id": "p"}}
_INSTALLED = {"install_packs": lambda _m: {"type": "packs_installed", "packs_installed": []}}


def test_own_pipeline_is_registered_by_its_address(repository: Path) -> None:
    added, sent, _stderr = _add(repository, "changelog", _REGISTERED)

    assert added
    assert sent[-1]["workspace"] == str(repository.resolve())
    assert sent[-1]["pipeline_config"] == ".artalized/pipelines/changelog.yaml"


def test_own_pipeline_beside_an_external_config_root_is_named_in_the_repository(
    repository: Path, tmp_path: Path
) -> None:
    bind_config_root(repository, tmp_path / "configuration")

    added, sent, _stderr = _add(repository, "changelog", _REGISTERED)

    assert added
    assert sent[-1]["pipeline_config"] == "./.artalized/pipelines/changelog.yaml"


@pytest.mark.parametrize("reference", ["review-changes", "artalized:review-changes"])
def test_included_pack_is_added(repository: Path, reference: str) -> None:
    added, sent, _stderr = _add(repository, reference, _INSTALLED)

    assert added
    assert sent[-1]["packs"] == ["artalized"]
    assert sent[-1]["project_id"] == "project-1"


def test_a_refused_registration_names_the_cause(repository: Path) -> None:
    refused = {"register_pipeline": lambda _m: {"type": "error", "message": "no nodes"}}

    added, _sent, stderr = _add(repository, "changelog", refused)

    assert not added
    assert "changelog.yaml: no nodes" in stderr


def test_an_unknown_name_asks_the_server_for_nothing(repository: Path) -> None:
    added, sent, _stderr = _add(repository, "no-such-pipeline", {})

    assert not added
    assert sent == []


def test_a_name_of_another_pack_is_not_an_included_one() -> None:
    assert included_pack_of("git-ops:review-changes") is None

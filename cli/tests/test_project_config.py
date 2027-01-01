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

"""Coverage for the project ``.artalized/config.json`` reader and validator.

Exercises the parse-time validation that REQ-CLI-013 requires: the aliases
section maps short names to pipeline references (TC-001), reserved-word
shadowing is rejected (TC-004), and duplicate / conflicting short names are
rejected (TC-005). REQ-CLI-020 adds parse-time rejection of a malformed
reference target and replaces the pass-through ``resolve`` accessor with
``alias_target``. All validation is eager so configuration errors fail fast at
load time rather than mid-invocation.
"""

import json
from pathlib import Path

import pytest

from artalized_cli.project_config import (
    RESERVED_VERBS,
    ProjectConfig,
    ProjectConfigError,
    load_project_config,
)


def _write_config(workspace: Path, payload: dict | str) -> Path:
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True, exist_ok=True)
    config_path = artalized / "config.json"
    text = payload if isinstance(payload, str) else json.dumps(payload)
    config_path.write_text(text)
    return config_path


class TestAliasSection:
    """TC-001: an aliases object maps short names to full pipeline identifiers."""

    def test_aliases_are_parsed(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"commit": "team.git.commit"}})

        config = load_project_config(start=tmp_path)

        assert config.aliases == {"commit": "team.git.commit"}

    def test_alias_target_is_returned_raw(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"commit": "team.git.commit"}})

        config = load_project_config(start=tmp_path)

        assert config.alias_target("commit") == "team.git.commit"

    def test_non_alias_has_no_target(self, tmp_path: Path) -> None:
        # A ``None`` target is what tells the caller to resolve the typed token
        # directly as a bare or qualified pipeline reference (REQ-CLI-020).
        _write_config(tmp_path, {"aliases": {"commit": "team.git.commit"}})

        config = load_project_config(start=tmp_path)

        assert config.alias_target("development") is None

    def test_qualified_alias_target_is_accepted(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"c": "acme:git-commit"}})

        config = load_project_config(start=tmp_path)

        assert config.alias_target("c") == "acme:git-commit"

    def test_models_section_is_ignored(self, tmp_path: Path) -> None:
        _write_config(
            tmp_path,
            {"models": {"sonnet": "claude-sonnet-4-6"}, "aliases": {}},
        )

        config = load_project_config(start=tmp_path)

        assert config.aliases == {}

    def test_config_is_discovered_from_subdirectory(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"commit": "team.git.commit"}})
        nested = tmp_path / "src" / "deep"
        nested.mkdir(parents=True)

        config = load_project_config(start=nested)

        assert config.aliases == {"commit": "team.git.commit"}


class TestNoConfig:
    def test_missing_config_yields_empty_aliases(self, tmp_path: Path) -> None:
        config = load_project_config(start=tmp_path)

        assert isinstance(config, ProjectConfig)
        assert config.aliases == {}

    def test_missing_aliases_section_yields_empty(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"models": {"sonnet": "x"}})

        config = load_project_config(start=tmp_path)

        assert config.aliases == {}


class TestReservedWordShadowing:
    """TC-004: an alias shadowing a built-in CLI verb is rejected at parse time."""

    @pytest.mark.parametrize("reserved", sorted(RESERVED_VERBS))
    def test_reserved_alias_rejected(self, tmp_path: Path, reserved: str) -> None:
        _write_config(tmp_path, {"aliases": {reserved: "team.git.commit"}})

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "reserved_alias"
        assert reserved in str(exc_info.value)

    def test_run_is_reserved(self) -> None:
        # ``run`` is reserved because REQ-CLI-012 resolved OQ-001 to the
        # explicit ``artalized run`` verb.
        assert "run" in RESERVED_VERBS

    def test_runs_is_reserved(self) -> None:
        # The re-attach surface adds exactly one top-level token.
        assert "runs" in RESERVED_VERBS

    def test_worktrees_is_reserved(self) -> None:
        assert "worktrees" in RESERVED_VERBS

    def test_project_is_reserved(self) -> None:
        # REQ-CLI-029 AC-001: ``artalized project add`` registers a repository.
        assert "project" in RESERVED_VERBS

    @pytest.mark.parametrize("name", ["attach", "status"])
    def test_attach_and_status_remain_usable_as_aliases(self, tmp_path: Path, name: str) -> None:
        # Grouping re-attach under ``runs`` keeps exactly the short names a
        # user would want as pipeline aliases out of the reserved set.
        assert name not in RESERVED_VERBS
        _write_config(tmp_path, {"aliases": {name: "team.git.commit"}})

        config = load_project_config(start=tmp_path)

        assert config.alias_target(name) == "team.git.commit"


class TestDuplicateAndConflicting:
    """TC-005: duplicate / conflicting short names are rejected at parse time."""

    def test_duplicate_key_rejected(self, tmp_path: Path) -> None:
        # JSON keeps only the last value for a duplicated key; the reader's
        # object_pairs_hook surfaces the conflict instead of silently
        # collapsing it.
        raw = '{"aliases": {"commit": "team.git.commit", "commit": "team.git.other"}}'
        _write_config(tmp_path, raw)

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "duplicate_alias"

    def test_duplicate_key_outside_aliases_is_not_rejected_as_alias(self, tmp_path: Path) -> None:
        # Duplicate-key detection is scoped to the ``aliases`` section the CLI
        # owns. A duplicate key in the server-owned ``models`` section must NOT
        # surface as ``duplicate_alias`` — it follows standard JSON last-value
        # semantics, since the CLI does not validate that section.
        raw = '{"models": {"sonnet": "a", "sonnet": "b"}, "aliases": {"commit": "team.git.commit"}}'
        _write_config(tmp_path, raw)

        config = load_project_config(start=tmp_path)

        assert config.aliases == {"commit": "team.git.commit"}

    def test_non_object_aliases_rejected(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": ["commit", "team.git.commit"]})

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "invalid_aliases"

    def test_empty_target_rejected(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"commit": ""}})

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "invalid_aliases"

    def test_non_string_target_rejected(self, tmp_path: Path) -> None:
        _write_config(tmp_path, {"aliases": {"commit": 42}})

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "invalid_aliases"

    @pytest.mark.parametrize("target", ["a:b:c", ":git-commit", "acme:"])
    def test_malformed_reference_target_rejected(self, tmp_path: Path, target: str) -> None:
        # REQ-CLI-020 AC-001: an alias target is a pipeline reference, so its
        # syntax is checked at parse time -- before any server contact.
        _write_config(tmp_path, {"aliases": {"commit": target}})

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "invalid_aliases"
        assert "'<pipeline>' or '<pack>:<pipeline>'" in str(exc_info.value)


class TestMalformed:
    def test_invalid_json_rejected(self, tmp_path: Path) -> None:
        _write_config(tmp_path, "{not json")

        with pytest.raises(ProjectConfigError) as exc_info:
            load_project_config(start=tmp_path)

        assert exc_info.value.code == "config_invalid_json"


def _write_user_config(directory: Path, body: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    user_config = directory / "config.toml"
    user_config.write_text(body)
    return user_config


class TestUserAliasLayer:
    """REQ-CLI-029 AC-003: ``[aliases]`` in the per-user config sits under project aliases."""

    def test_user_alias_resolves_without_project_config(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        user_config = _write_user_config(
            tmp_path / "home", '[aliases]\ncommit = "git-ops:git-commit"\n'
        )

        config = load_project_config(start=workspace, user_config_path=user_config)

        assert config.alias_target("commit") == "git-ops:git-commit"
        assert config.aliases == {}
        assert config.user_aliases == {"commit": "git-ops:git-commit"}

    def test_user_alias_resolves_beside_other_project_aliases(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        _write_config(workspace, {"aliases": {"review": "team.git.review"}})
        user_config = _write_user_config(
            tmp_path / "home", '[aliases]\ncommit = "git-ops:git-commit"\n'
        )

        config = load_project_config(start=workspace, user_config_path=user_config)

        assert config.alias_target("commit") == "git-ops:git-commit"
        assert config.alias_target("review") == "team.git.review"

    def test_project_alias_wins_silently_over_user_alias(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        workspace = tmp_path / "workspace"
        _write_config(workspace, {"aliases": {"commit": "other-pipeline"}})
        user_config = _write_user_config(
            tmp_path / "home", '[aliases]\ncommit = "git-ops:git-commit"\n'
        )

        config = load_project_config(start=workspace, user_config_path=user_config)

        assert config.alias_target("commit") == "other-pipeline"
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err == ""

    @pytest.mark.parametrize("reserved", ["run", "project"])
    def test_reserved_user_alias_is_rejected(self, tmp_path: Path, reserved: str) -> None:
        user_config = _write_user_config(
            tmp_path / "home", f'[aliases]\n{reserved} = "git-ops:git-commit"\n'
        )

        with pytest.raises(ProjectConfigError) as caught:
            load_project_config(start=tmp_path, user_config_path=user_config)

        assert caught.value.code == "reserved_alias"
        assert str(user_config) in str(caught.value)

    def test_malformed_target_names_the_config_path(self, tmp_path: Path) -> None:
        user_config = _write_user_config(tmp_path / "home", '[aliases]\ncommit = "a:b:c"\n')

        with pytest.raises(ProjectConfigError) as caught:
            load_project_config(start=tmp_path, user_config_path=user_config)

        assert caught.value.code == "invalid_aliases"
        assert str(user_config) in str(caught.value)

    def test_malformed_toml_names_the_config_path(self, tmp_path: Path) -> None:
        user_config = _write_user_config(tmp_path / "home", "[aliases\ncommit = ")

        with pytest.raises(ProjectConfigError) as caught:
            load_project_config(start=tmp_path, user_config_path=user_config)

        assert caught.value.code == "config_invalid_toml"
        assert str(user_config) in str(caught.value)

    def test_non_table_aliases_value_is_rejected(self, tmp_path: Path) -> None:
        user_config = _write_user_config(tmp_path / "home", 'aliases = "commit"\n')

        with pytest.raises(ProjectConfigError) as caught:
            load_project_config(start=tmp_path, user_config_path=user_config)

        assert caught.value.code == "invalid_aliases"

    def test_missing_user_config_and_missing_table_yield_no_aliases(self, tmp_path: Path) -> None:
        absent = tmp_path / "home" / "config.toml"
        no_table = _write_user_config(tmp_path / "other-home", '[server]\nurl = "ws://x"\n')

        assert load_project_config(start=tmp_path, user_config_path=absent).user_aliases == {}
        assert load_project_config(start=tmp_path, user_config_path=no_table).user_aliases == {}

    def test_default_path_is_the_per_user_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        user_config = _write_user_config(
            tmp_path / "home", '[aliases]\ncommit = "git-ops:git-commit"\n'
        )
        monkeypatch.setattr("artalized_cli.config._CONFIG_PATH", user_config)

        config = load_project_config(start=tmp_path)

        assert config.alias_target("commit") == "git-ops:git-commit"

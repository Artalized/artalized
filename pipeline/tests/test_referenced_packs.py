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

"""A workspace references an external pack repository by path, never by copy.

REQ-PLATFORM-070. A `packs` entry in `.artalized/dependencies.json` carrying a
`checkout` key is read straight from a local checkout as an authored-style layer:
parsed strictly at load, resolved with a stated precedence, validated at startup
and never fetched, installed or copied.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.cli import main
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.pack_dependencies import (
    DeclaredPack,
    PackDeclarationState,
    PackDependencyError,
    classify_declared_packs,
    read_declared_packs,
)
from artalized_pipeline.pack_resolution import (
    AUTHORED_PACK_SOURCE_ENV_VAR,
    PACK_SOURCE_ENV_VAR,
    PackResolutionError,
    ReferencedPack,
    is_referenced_pack,
    list_pack_names,
    list_referenced_pack_names,
    locate_pack_directory,
    pack_of_pipeline_path,
    pack_read_grants,
    pack_roots,
    platform_read_root,
    referenced_pack_checkout,
    referenced_pack_root,
    referenced_packs,
    resolve_pack_file,
    resolve_pack_revision,
    validate_referenced_packs,
)
from artalized_pipeline.pack_vendoring import PackVendoringError, vendor_pack

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="requires the git CLI")

_PLACEHOLDER_SHA = "a" * 40
_REPOSITORY_URL = "https://github.com/example/ref-pack.git"


def _write(path: Path, body: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    return path


def _git(checkout: Path, *arguments: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(checkout),
            *arguments,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _make_checkout(directory: Path, pack_name: str = "ref-pack") -> tuple[Path, str]:
    """Create a git checkout holding a pack at its root; return it and its HEAD commit."""
    directory.mkdir(parents=True)
    _git(directory, "init", "-q")
    _write(directory / "manifest.json", json.dumps({"name": pack_name}))
    _write(directory / "scripts" / "check.sh", "#!/bin/sh\ntrue\n")
    _git(directory, "add", "-A")
    _git(directory, "commit", "-q", "-m", "initial")
    return directory, _git(directory, "rev-parse", "HEAD")


def _declare(workspace: Path, *entries: object) -> None:
    _write(workspace / ".artalized" / "dependencies.json", json.dumps({"packs": list(entries)}))


def _referenced_entry(
    checkout: str, ref: str = _PLACEHOLDER_SHA, name: str = "ref-pack"
) -> dict[str, str]:
    return {"name": name, "git": _REPOSITORY_URL, "ref": ref, "checkout": checkout}


@pytest.fixture
def platform(tmp_path: Path, monkeypatch) -> Path:
    pack_source = tmp_path / "platform" / "packs"
    pack_source.mkdir(parents=True)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    monkeypatch.delenv(AUTHORED_PACK_SOURCE_ENV_VAR, raising=False)
    return pack_source


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    workspace_root = tmp_path / "ws"
    (workspace_root / ".artalized").mkdir(parents=True)
    return workspace_root


def _snapshot(directory: Path) -> dict[str, tuple[bytes, int]]:
    """Return every file under *directory* (outside `.git`) with its bytes and mtime."""
    return {
        str(path.relative_to(directory)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(directory.rglob("*"))
        if path.is_file() and ".git" not in path.relative_to(directory).parts
    }


class TestTheDeclaration:
    def test_a_checkout_entry_reads_as_a_referenced_pack(self, workspace: Path) -> None:
        _declare(workspace, _referenced_entry("../ref-pack"))

        declared = read_declared_packs(workspace)

        assert declared == [
            DeclaredPack(
                name="ref-pack",
                reference=ReferencedPack(
                    name="ref-pack",
                    git=_REPOSITORY_URL,
                    ref=_PLACEHOLDER_SHA,
                    checkout="../ref-pack",
                ),
            )
        ]
        assert declared[0].origin is None

    def test_a_relative_checkout_resolves_against_the_workspace(self, workspace: Path) -> None:
        reference = ReferencedPack("ref-pack", _REPOSITORY_URL, _PLACEHOLDER_SHA, "../ref-pack")

        assert referenced_pack_checkout(workspace, reference) == workspace.parent / "ref-pack"

    def test_an_absolute_checkout_is_used_as_declared(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        absolute = tmp_path / "elsewhere" / "ref-pack"
        reference = ReferencedPack("ref-pack", _REPOSITORY_URL, _PLACEHOLDER_SHA, str(absolute))

        assert referenced_pack_checkout(workspace, reference) == absolute

    @pytest.mark.parametrize(
        ("mutation", "expected"),
        [
            ({"ref": "abc1234"}, "40-character"),
            ({"ref": "main"}, "40-character"),
            ({"git": None}, "no 'git'"),
            ({"checkout": ""}, "non-empty path"),
            ({"checkout": 3}, "non-empty path"),
            ({"sha256": "0" * 64}, "'sha256'"),
        ],
    )
    def test_a_malformed_entry_is_refused_naming_the_entry(
        self, workspace: Path, mutation: dict, expected: str
    ) -> None:
        entry = _referenced_entry("../ref-pack")
        for key, value in mutation.items():
            if value is None:
                del entry[key]
            else:
                entry[key] = value
        _declare(workspace, entry)

        with pytest.raises(PackDependencyError) as exc_info:
            read_declared_packs(workspace)

        message = str(exc_info.value)
        assert "packs[0]" in message
        assert "ref-pack" in message
        assert expected in message

    def test_an_entry_without_a_name_is_refused_naming_the_entry(self, workspace: Path) -> None:
        entry = _referenced_entry("../ref-pack")
        del entry["name"]
        _declare(workspace, entry)

        with pytest.raises(PackDependencyError, match=r"packs\[0\].*'name'"):
            read_declared_packs(workspace)

    def test_an_uppercase_commit_sha_is_accepted_and_normalised_like_a_git_origin(
        self, workspace: Path
    ) -> None:
        _declare(workspace, _referenced_entry("../ref-pack", ref="ABCDEF0123" * 4))

        declared = read_declared_packs(workspace)

        assert declared is not None
        assert declared[0].reference is not None
        assert declared[0].reference.ref == "abcdef0123" * 4

    def test_the_checkout_key_marks_the_entry_referenced_never_fetched(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs" / "alpha").mkdir(parents=True)
        _declare(workspace, _referenced_entry("../ref-pack"))
        declared = read_declared_packs(workspace)

        statuses = classify_declared_packs(declared, workspace, artalized_root)

        assert [status.state for status in statuses] == [PackDeclarationState.REFERENCED]

    def test_install_packs_never_fetches_a_referenced_entry(
        self, workspace: Path, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        artalized_root = tmp_path / "repo"
        _write(artalized_root / "packs" / "alpha" / "manifest.json", json.dumps({"name": "alpha"}))
        _declare(workspace, _referenced_entry(str(tmp_path / "never-cloned")))

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert not (workspace / ".artalized" / "packs-fetched" / "ref-pack").exists()
        assert not (tmp_path / "never-cloned").exists()
        assert "referenced from checkout" in capsys.readouterr().out

    def test_naming_a_referenced_pack_to_install_installs_nothing(
        self, workspace: Path, tmp_path: Path, monkeypatch, capsys
    ) -> None:
        artalized_root = tmp_path / "repo"
        _write(artalized_root / "packs" / "alpha" / "manifest.json", json.dumps({"name": "alpha"}))
        _declare(workspace, _referenced_entry(str(tmp_path / "never-cloned")))

        monkeypatch.setattr(
            "sys.argv",
            [
                "artalized",
                "install-packs",
                str(workspace),
                "--artalized-root",
                str(artalized_root),
                "--packs",
                "ref-pack",
            ],
        )
        main()

        assert not (workspace / ".artalized" / "packs-fetched").exists()
        assert "referenced from checkout" in capsys.readouterr().out

    def test_two_entries_sharing_a_name_with_one_referenced_are_refused(
        self, workspace: Path
    ) -> None:
        _declare(
            workspace,
            {"name": "ref-pack", "git": _REPOSITORY_URL, "ref": _PLACEHOLDER_SHA},
            _referenced_entry("../ref-pack"),
        )

        with pytest.raises(PackDependencyError) as exc_info:
            read_declared_packs(workspace)

        message = str(exc_info.value)
        assert "packs[0]" in message
        assert "packs[1]" in message

    def test_a_referenced_name_shadowing_a_platform_pack_is_refused_at_classification(
        self, workspace: Path, tmp_path: Path
    ) -> None:
        artalized_root = tmp_path / "repo"
        (artalized_root / "packs" / "ref-pack").mkdir(parents=True)
        _declare(workspace, _referenced_entry("../ref-pack"))
        declared = read_declared_packs(workspace)

        with pytest.raises(PackDependencyError, match="ref-pack"):
            classify_declared_packs(declared, workspace, artalized_root)


class TestResolutionFromTheCheckout:
    def test_a_file_resolves_directly_from_the_checkout(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        resolved = resolve_pack_file(workspace, "ref-pack", "scripts", "check.sh")

        assert resolved == checkout / "scripts" / "check.sh"
        assert referenced_pack_root(workspace, "ref-pack") == checkout

    def test_an_edit_in_the_checkout_takes_effect_with_no_install(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        assert resolve_pack_file(workspace, "ref-pack", "scripts", "added.sh") is None

        _write(checkout / "scripts" / "added.sh", "#!/bin/sh\n")

        assert resolve_pack_file(workspace, "ref-pack", "scripts", "added.sh") == (
            checkout / "scripts" / "added.sh"
        )

    def test_nothing_of_the_pack_appears_under_the_fetched_layer(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        resolve_pack_file(workspace, "ref-pack", "manifest.json")
        validate_referenced_packs(workspace)

        assert not (workspace / ".artalized" / "packs-fetched").exists()
        assert not (workspace / ".artalized" / "packs" / "ref-pack").exists()

    def test_a_pack_inside_a_single_top_level_directory_is_located(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout = tmp_path / "wrapped"
        _write(checkout / "inner" / "manifest.json", json.dumps({"name": "ref-pack"}))
        (checkout / ".git").mkdir()
        _declare(workspace, _referenced_entry(str(checkout)))

        assert referenced_pack_root(workspace, "ref-pack") == checkout / "inner"

    def test_the_pack_is_listed_among_the_resolvable_names(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        assert list_referenced_pack_names(workspace) == ["ref-pack"]
        assert "ref-pack" in list_pack_names(workspace)
        assert is_referenced_pack(workspace, "ref-pack")

    def test_a_pipeline_in_the_checkout_belongs_to_the_referenced_pack(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        pipeline = _write(checkout / "pipelines" / "flow.yaml", "pipeline: {}\n")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        assert pack_of_pipeline_path(workspace, pipeline) == "ref-pack"

    def test_the_revision_of_a_referenced_pack_ignores_the_git_directory(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        before = resolve_pack_revision(workspace, "ref-pack")
        _git(checkout, "commit", "-q", "--allow-empty", "-m", "empty")

        after = resolve_pack_revision(workspace, "ref-pack")

        assert before is not None
        assert before.startswith("referenced:ref-pack@sha256:")
        assert after == before

    def test_the_revision_of_a_referenced_pack_changes_with_its_content(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        before = resolve_pack_revision(workspace, "ref-pack")

        _write(checkout / "scripts" / "check.sh", "#!/bin/sh\necho edited\n")

        assert resolve_pack_revision(workspace, "ref-pack") != before

    def test_the_git_directory_stays_part_of_a_non_referenced_pack_revision(
        self, platform: Path, workspace: Path
    ) -> None:
        authored = workspace / ".artalized" / "packs" / "own-pack"
        _write(authored / "manifest.json", "{}")
        _write(authored / ".git" / "marker", "one")
        before = resolve_pack_revision(workspace, "own-pack")

        _write(authored / ".git" / "marker", "two")

        assert resolve_pack_revision(workspace, "own-pack") != before

    def test_a_fetched_tree_with_a_hidden_directory_beside_the_pack_is_still_ambiguous(
        self, tmp_path: Path
    ) -> None:
        tree = tmp_path / "fetched"
        _write(tree / "inner" / "manifest.json", "{}")
        (tree / ".hidden").mkdir()

        assert locate_pack_directory(tree) is None
        assert locate_pack_directory(tree, ignore_hidden=True) == tree / "inner"

    def test_a_missing_checkout_resolves_nothing(self, platform: Path, workspace: Path) -> None:
        _declare(workspace, _referenced_entry("../absent"))

        assert referenced_pack_root(workspace, "ref-pack") is None
        assert pack_roots(workspace, "ref-pack") == []
        assert is_referenced_pack(workspace, "ref-pack")

    def test_a_malformed_declaration_resolves_nothing(
        self, platform: Path, workspace: Path
    ) -> None:
        (workspace / ".artalized" / "dependencies.json").write_text("{not json")

        assert referenced_packs(workspace) == ()


class TestTheCheckoutIsNeverWrittenInto:
    def test_install_packs_with_a_prune_leaves_the_checkout_tree_unchanged(
        self, workspace: Path, tmp_path: Path, monkeypatch
    ) -> None:
        artalized_root = tmp_path / "repo"
        _write(artalized_root / "packs" / "alpha" / "manifest.json", json.dumps({"name": "alpha"}))
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(artalized_root / "packs"))
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        # A stale first-party copy forces the prune path to run.
        _write(workspace / ".artalized" / "packs-fetched" / "alpha" / "manifest.json", "{}")
        before = _snapshot(checkout)

        monkeypatch.setattr(
            "sys.argv",
            ["artalized", "install-packs", str(workspace), "--artalized-root", str(artalized_root)],
        )
        main()

        assert not (workspace / ".artalized" / "packs-fetched" / "alpha").exists()
        assert _snapshot(checkout) == before

    def test_vendoring_a_referenced_pack_is_refused_and_leaves_the_checkout_unchanged(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        before = _snapshot(checkout)

        with pytest.raises(PackVendoringError, match="no fetched pack"):
            vendor_pack(workspace, "ref-pack")

        assert _snapshot(checkout) == before
        assert not (workspace / ".artalized" / "packs" / "ref-pack").exists()


class TestThePrecedence:
    def test_several_referenced_packs_resolve_beside_the_workspaces_own_packs(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        first, first_head = _make_checkout(tmp_path / "first", "first-pack")
        second, second_head = _make_checkout(tmp_path / "second", "second-pack")
        _write(workspace / ".artalized" / "packs" / "own-pack" / "manifest.json", "{}")
        _declare(
            workspace,
            _referenced_entry(str(first), ref=first_head, name="first-pack"),
            _referenced_entry(str(second), ref=second_head, name="second-pack"),
        )

        assert (
            resolve_pack_file(workspace, "first-pack", "manifest.json") == first / "manifest.json"
        )
        assert (
            resolve_pack_file(workspace, "second-pack", "manifest.json") == second / "manifest.json"
        )
        assert resolve_pack_file(workspace, "own-pack", "manifest.json") is not None
        assert {"first-pack", "second-pack", "own-pack"} <= set(list_pack_names(workspace))
        assert validate_referenced_packs(workspace) == ()

    def test_per_file_the_authored_layer_wins_over_the_referenced_layer(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        authored = _write(workspace / ".artalized" / "packs" / "ref-pack" / "scripts" / "check.sh")

        roots = pack_roots(workspace, "ref-pack")

        assert resolve_pack_file(workspace, "ref-pack", "scripts", "check.sh") == authored
        assert roots == [workspace / ".artalized" / "packs" / "ref-pack", checkout]
        assert (
            resolve_pack_file(workspace, "ref-pack", "manifest.json") == checkout / "manifest.json"
        )

    def test_the_authored_source_override_still_replaces_the_authored_location(
        self, platform: Path, workspace: Path, tmp_path: Path, monkeypatch
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        override = tmp_path / "override"
        overriding = _write(override / "ref-pack" / "scripts" / "check.sh")
        monkeypatch.setenv(AUTHORED_PACK_SOURCE_ENV_VAR, str(override))

        assert resolve_pack_file(workspace, "ref-pack", "scripts", "check.sh") == overriding
        assert pack_roots(workspace, "ref-pack") == [override / "ref-pack", checkout]

    def test_the_referenced_layer_wins_over_the_fetched_and_platform_layers_per_file(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        # A fetched or platform copy is refused at startup, but resolution itself
        # still orders the layers when one is present.
        _write(workspace / ".artalized" / "packs-fetched" / "ref-pack" / "scripts" / "check.sh")
        _write(platform / "ref-pack" / "scripts" / "check.sh")

        assert resolve_pack_file(workspace, "ref-pack", "scripts", "check.sh") == (
            checkout / "scripts" / "check.sh"
        )
        assert len(pack_roots(workspace, "ref-pack")) == 3


class TestTheSandboxGrant:
    def test_the_grant_is_the_referenced_pack_directory_alone(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "repo-root" / "ref-pack")
        sibling = _write(checkout.parent / "sibling" / "secret.txt")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        script = checkout / "scripts" / "check.sh"

        assert platform_read_root(workspace, script) == checkout
        assert pack_read_grants(workspace, script) == (checkout,)
        assert platform_read_root(workspace, sibling) is None

    def test_a_wrapped_pack_is_granted_its_inner_directory_alone(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout = tmp_path / "wrapped"
        script = _write(checkout / "inner" / "scripts" / "check.sh")
        _write(checkout / "inner" / "manifest.json", json.dumps({"name": "ref-pack"}))
        sibling = _write(checkout / "README.md")
        (checkout / ".git").mkdir()
        _declare(workspace, _referenced_entry(str(checkout)))

        assert platform_read_root(workspace, script) == checkout / "inner"
        assert platform_read_root(workspace, sibling) is None

    def test_the_capability_sandbox_policy_binds_the_referenced_pack_read_only(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        from artalized_pipeline import capability_invoke

        checkout, head = _make_checkout(tmp_path / "repo-root" / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        policy = capability_invoke._handler_policy(
            workspace, 30, checkout / "scripts" / "check.sh", home_dir=tmp_path / "home"
        )

        assert policy.readable_paths == (checkout,)
        assert all(not path.is_relative_to(checkout) for path in policy.writable_paths)

    def test_a_checkout_inside_the_workspace_needs_no_grant(
        self, platform: Path, workspace: Path
    ) -> None:
        checkout, head = _make_checkout(workspace / "vendor" / "ref-pack")
        _declare(workspace, _referenced_entry("vendor/ref-pack", ref=head))

        assert platform_read_root(workspace, checkout / "scripts" / "check.sh") is None


class TestStartupValidation:
    def test_a_missing_checkout_names_the_repository_and_the_clone_command(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        missing = tmp_path / "absent" / "ref-pack"
        _declare(workspace, _referenced_entry(str(missing)))

        with pytest.raises(PackResolutionError) as exc_info:
            validate_referenced_packs(workspace)

        message = str(exc_info.value)
        assert _REPOSITORY_URL in message
        assert f"git clone {_REPOSITORY_URL} {missing}" in message
        assert f"checkout {_PLACEHOLDER_SHA}" in message

    def test_a_checkout_without_a_pack_is_refused(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        empty = tmp_path / "empty"
        empty.mkdir()
        _declare(workspace, _referenced_entry(str(empty)))

        with pytest.raises(PackResolutionError, match="manifest.json"):
            validate_referenced_packs(workspace)

    def test_a_checkout_at_the_pinned_revision_starts_silently(
        self, platform: Path, workspace: Path, tmp_path: Path, caplog
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        assert validate_referenced_packs(workspace) == ()
        assert caplog.records == []

    def test_a_checkout_at_another_revision_warns_naming_both_revisions(
        self, platform: Path, workspace: Path, tmp_path: Path, caplog
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=_PLACEHOLDER_SHA))

        with caplog.at_level("WARNING"):
            warnings = validate_referenced_packs(workspace)

        assert len(warnings) == 1
        assert head in warnings[0]
        assert _PLACEHOLDER_SHA in warnings[0]
        assert [record.getMessage() for record in caplog.records] == list(warnings)

    def test_a_detached_head_is_compared_by_its_commit(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _git(checkout, "checkout", "-q", "--detach", head)
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        assert validate_referenced_packs(workspace) == ()

    def test_a_packed_branch_reference_is_resolved(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _git(checkout, "pack-refs", "--all", "--prune")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        assert validate_referenced_packs(workspace) == ()

    def test_a_linked_worktree_checkout_is_resolved(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        main_checkout, head = _make_checkout(tmp_path / "main-ref-pack")
        linked = tmp_path / "linked-ref-pack"
        _git(main_checkout, "worktree", "add", "-q", "--detach", str(linked), head)
        _git(main_checkout, "checkout", "-q", "-b", "feature")
        _git(linked, "checkout", "-q", "-b", "linked-branch")
        _declare(workspace, _referenced_entry(str(linked), ref=head))

        assert validate_referenced_packs(workspace) == ()

    def test_uncommitted_edits_produce_no_warning(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        _write(checkout / "scripts" / "check.sh", "#!/bin/sh\necho edited\n")
        _write(checkout / "untracked.txt")

        assert validate_referenced_packs(workspace) == ()

    def test_a_checkout_that_is_not_a_git_repository_warns_rather_than_fails(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        plain = tmp_path / "plain"
        _write(plain / "manifest.json", json.dumps({"name": "ref-pack"}))
        _declare(workspace, _referenced_entry(str(plain)))

        warnings = validate_referenced_packs(workspace)

        assert len(warnings) == 1
        assert "could not be read" in warnings[0]

    def test_two_referenced_entries_with_one_name_are_refused_naming_both(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        first, first_head = _make_checkout(tmp_path / "first")
        second, _ = _make_checkout(tmp_path / "second")
        _declare(
            workspace,
            _referenced_entry(str(first), ref=first_head),
            _referenced_entry(str(second), ref=first_head),
        )

        with pytest.raises(PackResolutionError) as exc_info:
            validate_referenced_packs(workspace)

        message = str(exc_info.value)
        assert "ref-pack" in message
        assert str(first) in message
        assert str(second) in message

    def test_a_referenced_name_held_by_a_fetched_pack_is_refused_naming_both(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        fetched = workspace / ".artalized" / "packs-fetched" / "ref-pack"
        fetched.mkdir(parents=True)
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        with pytest.raises(PackResolutionError) as exc_info:
            validate_referenced_packs(workspace)

        message = str(exc_info.value)
        assert str(checkout) in message
        assert str(fetched) in message

    def test_a_referenced_name_held_by_a_platform_pack_is_refused_naming_both(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        (platform / "ref-pack").mkdir()
        _declare(workspace, _referenced_entry(str(checkout), ref=head))

        with pytest.raises(PackResolutionError) as exc_info:
            validate_referenced_packs(workspace)

        message = str(exc_info.value)
        assert str(checkout) in message
        assert str(platform / "ref-pack") in message

    def test_a_workspace_without_referenced_packs_validates_to_nothing(
        self, platform: Path, workspace: Path
    ) -> None:
        _declare(workspace, "git-ops")

        assert validate_referenced_packs(workspace) == ()

    def _pipeline(self, workspace: Path) -> Path:
        _write(
            workspace / ".artalized" / "bindings" / "p.default.binding.yaml",
            "binding:\n  pipeline: p\n  profile: default\n  ai_tool: claude\n",
        )
        _write(workspace / ".artalized" / "llm_model_mapping.json", json.dumps({}))
        return _write(
            workspace / ".artalized" / "pipelines" / "p.yaml",
            "pipeline:\n  id: p\n  nodes:\n    run:\n      type: script\n"
            "      script: ref-pack:scripts/check.sh\n",
        )

    def test_pipeline_startup_refuses_a_missing_checkout(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        _declare(workspace, _referenced_entry(str(tmp_path / "absent")))
        pipeline = self._pipeline(workspace)

        with pytest.raises(PackResolutionError, match="git clone"):
            validate_pipeline_startup(workspace, pipeline)

    def test_pipeline_startup_logs_the_revision_warning(
        self, platform: Path, workspace: Path, tmp_path: Path, caplog
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=_PLACEHOLDER_SHA))
        pipeline = self._pipeline(workspace)

        with caplog.at_level("WARNING"):
            config = validate_pipeline_startup(workspace, pipeline)

        assert [node.id for node in config.nodes] == ["run"]
        messages = [record.getMessage() for record in caplog.records]
        assert any(head in message and _PLACEHOLDER_SHA in message for message in messages)

    def test_pipeline_startup_refuses_a_name_a_platform_pack_holds(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        (platform / "ref-pack").mkdir()
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        pipeline = self._pipeline(workspace)

        with pytest.raises(PackResolutionError) as exc_info:
            validate_pipeline_startup(workspace, pipeline)

        assert str(checkout) in str(exc_info.value)
        assert str(platform / "ref-pack") in str(exc_info.value)

    def test_pipeline_startup_refuses_two_referenced_entries_sharing_a_name(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        first, first_head = _make_checkout(tmp_path / "first")
        second, _ = _make_checkout(tmp_path / "second")
        _declare(
            workspace,
            _referenced_entry(str(first), ref=first_head),
            _referenced_entry(str(second), ref=first_head),
        )
        pipeline = self._pipeline(workspace)

        with pytest.raises(PackResolutionError, match="declared by two sources"):
            validate_pipeline_startup(workspace, pipeline)

    def test_pipeline_startup_resolves_a_script_from_the_checkout(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        pipeline = self._pipeline(workspace)

        config = validate_pipeline_startup(workspace, pipeline)

        assert [node.id for node in config.nodes] == ["run"]

    def test_pipeline_startup_still_names_an_unresolvable_script(
        self, platform: Path, workspace: Path, tmp_path: Path
    ) -> None:
        checkout, head = _make_checkout(tmp_path / "ref-pack")
        (checkout / "scripts" / "check.sh").unlink()
        _git(checkout, "commit", "-q", "-am", "drop script")
        head = _git(checkout, "rev-parse", "HEAD")
        _declare(workspace, _referenced_entry(str(checkout), ref=head))
        pipeline = self._pipeline(workspace)

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(workspace, pipeline)

        assert "scripts/check.sh" in str(exc_info.value)

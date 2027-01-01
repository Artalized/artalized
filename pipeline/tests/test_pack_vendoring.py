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

"""Vendoring a fetched pack into a workspace-authored one (REQ-PLATFORM-037)."""

import json
import shutil
from pathlib import Path

import pytest

from artalized_pipeline import pack_vendoring
from artalized_pipeline.pack_installs import (
    PackInstallRecord,
    read_pack_installs,
    write_pack_installs,
)
from artalized_pipeline.pack_resolution import authored_pack_root, fetched_pack_root
from artalized_pipeline.pack_sources import GitOrigin, fetch_pack
from artalized_pipeline.pack_vendoring import (
    PackVendoringError,
    diff_vendored_pack,
    is_vendored_pack,
    pristine_pack_root,
    read_vendored_packs,
    reconcile_vendored_pack,
    vendor_pack,
    vendored_index_path,
)

pytestmark = pytest.mark.skipif(
    shutil.which("git") is None, reason="requires the git CLI for merge-file"
)


def _make_fetched_pack(workspace: Path, name: str, files: dict[str, str] | None = None) -> Path:
    """Create a fetched pack directory with a manifest and any given files."""
    root = fetched_pack_root(workspace, name)
    root.mkdir(parents=True, exist_ok=True)
    (root / "manifest.json").write_text(json.dumps({"name": name, "version": "1.0.0"}))
    for relative, content in (files or {}).items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    return root


def _make_bare_git_origin(tmp_path: Path, name: str, files: dict[str, str]) -> tuple[Path, str]:
    """Create a local bare git repository seeded with one commit, and return its ref.

    Local-only per this repository's external-resources policy: never a real
    remote, a `git init --bare` under the test's own tmp_path.
    """
    import subprocess

    bare = tmp_path / f"{name}.git"
    subprocess.run(["git", "init", "--bare", "--quiet", str(bare)], check=True)

    work = tmp_path / f"{name}-work"
    work.mkdir()
    subprocess.run(["git", "init", "--quiet", str(work)], check=True)
    subprocess.run(["git", "-C", str(work), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(work), "config", "user.name", "Test"], check=True)
    (work / "manifest.json").write_text(json.dumps({"name": name, "version": "1.0.0"}))
    for relative, content in files.items():
        path = work / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    subprocess.run(["git", "-C", str(work), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(work), "commit", "--quiet", "-m", "seed"], check=True)
    subprocess.run(
        ["git", "-C", str(work), "push", "--quiet", str(bare), "HEAD:refs/heads/main"],
        check=True,
    )
    commit = subprocess.run(
        ["git", "-C", str(work), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return bare, commit


def _commit_more(work_dir: Path, bare_repo: Path, relative: str, content: str) -> str:
    """Write *content* into *relative* in an existing work tree, commit, and push it."""
    import subprocess

    path = work_dir / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    subprocess.run(["git", "-C", str(work_dir), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(work_dir), "commit", "--quiet", "-m", "update"], check=True)
    subprocess.run(
        ["git", "-C", str(work_dir), "push", "--quiet", str(bare_repo), "HEAD:refs/heads/main"],
        check=True,
    )
    return subprocess.run(
        ["git", "-C", str(work_dir), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


class TestVendorPack:
    def test_moves_fetched_pack_to_authored_namespace(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme", {"scripts/run.py": "print('hi')\n"})

        vendor_pack(tmp_path, "acme")

        assert not fetched_pack_root(tmp_path, "acme").exists()
        authored = authored_pack_root(tmp_path, "acme")
        assert authored.is_dir()
        assert (authored / "scripts" / "run.py").read_text() == "print('hi')\n"

    def test_drops_the_origin_pin(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        write_pack_installs(
            tmp_path, {"acme": PackInstallRecord(version="1.0.0", source="sha256:" + "a" * 64)}
        )

        vendor_pack(tmp_path, "acme")

        assert "acme" not in read_pack_installs(tmp_path)

    def test_records_the_source_identity_pinned_before_vendoring(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        write_pack_installs(
            tmp_path, {"acme": PackInstallRecord(version="1.0.0", source="sha256:" + "b" * 64)}
        )

        record = vendor_pack(tmp_path, "acme")

        assert record.source == "sha256:" + "b" * 64
        assert record.reconciled_at is None
        assert read_vendored_packs(tmp_path)["acme"] == record

    def test_records_unknown_source_when_pack_installs_has_no_entry(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")

        record = vendor_pack(tmp_path, "acme")

        assert record.source == "unknown"

    def test_snapshots_a_pristine_copy(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme", {"scripts/run.py": "print('hi')\n"})

        vendor_pack(tmp_path, "acme")

        pristine = pristine_pack_root(tmp_path, "acme")
        assert (pristine / "scripts" / "run.py").read_text() == "print('hi')\n"

    def test_is_vendored_pack_true_after_vendoring(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        assert not is_vendored_pack(tmp_path, "acme")

        vendor_pack(tmp_path, "acme")

        assert is_vendored_pack(tmp_path, "acme")

    def test_refuses_when_no_fetched_pack_exists(self, tmp_path: Path) -> None:
        with pytest.raises(PackVendoringError, match="no fetched pack"):
            vendor_pack(tmp_path, "acme")

    def test_refuses_when_already_authored(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        authored_pack_root(tmp_path, "acme").mkdir(parents=True)

        with pytest.raises(PackVendoringError, match="already exists"):
            vendor_pack(tmp_path, "acme")

        # The fetched copy is left untouched by the refusal.
        assert fetched_pack_root(tmp_path, "acme").is_dir()

    def test_writes_a_stable_index_document(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")

        vendor_pack(tmp_path, "acme")

        document = json.loads(vendored_index_path(tmp_path).read_bytes())
        assert list(document["packs"]) == ["acme"]
        assert "vendored_at" in document["packs"]["acme"]


class TestDiffVendoredPack:
    def test_refuses_a_pack_that_is_not_vendored(self, tmp_path: Path) -> None:
        with pytest.raises(PackVendoringError, match="not a vendored pack"):
            diff_vendored_pack(tmp_path, "acme")

    def test_empty_diff_when_nothing_changed(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme", {"scripts/run.py": "print('hi')\n"})
        vendor_pack(tmp_path, "acme")

        assert diff_vendored_pack(tmp_path, "acme") == ""

    def test_reports_a_modified_file(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme", {"scripts/run.py": "print('hi')\n"})
        vendor_pack(tmp_path, "acme")

        (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").write_text("print('fixed')\n")

        diff = diff_vendored_pack(tmp_path, "acme")

        assert "-print('hi')" in diff
        assert "+print('fixed')" in diff
        assert "scripts/run.py" in diff

    def test_reports_an_added_file(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        vendor_pack(tmp_path, "acme")

        (authored_pack_root(tmp_path, "acme") / "scripts").mkdir()
        (authored_pack_root(tmp_path, "acme") / "scripts" / "new.py").write_text("x = 1\n")

        diff = diff_vendored_pack(tmp_path, "acme")

        assert "/dev/null" in diff
        assert "+x = 1" in diff

    def test_reports_a_removed_file(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme", {"scripts/run.py": "print('hi')\n"})
        vendor_pack(tmp_path, "acme")

        (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").unlink()

        diff = diff_vendored_pack(tmp_path, "acme")

        assert "-print('hi')" in diff
        assert "/dev/null" in diff

    def test_binary_file_reported_without_diffing(self, tmp_path: Path) -> None:
        _make_fetched_pack(tmp_path, "acme")
        vendor_pack(tmp_path, "acme")
        binary_path = authored_pack_root(tmp_path, "acme") / "asset.bin"
        binary_path.write_bytes(b"\x00\x01\x02")

        diff = diff_vendored_pack(tmp_path, "acme")

        assert "Binary files" in diff
        assert "differ" in diff


class TestReconcileVendoredPack:
    def test_a_merge_keeps_a_time_limit_when_steps_have_none(self, monkeypatch) -> None:
        monkeypatch.delenv("ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS", raising=False)
        limits = []
        run_extension = pack_vendoring.run_extension

        def recording_run_extension(command, policy, **options):
            limits.append(policy.limits.wall_clock_seconds)
            return run_extension(command, policy, **options)

        monkeypatch.setattr(pack_vendoring, "run_extension", recording_run_extension)

        merged, conflicted = pack_vendoring._merge_file_three_way(b"a\n", b"a\n", b"b\n")

        assert (merged, conflicted) == (b"b\n", False)
        assert limits == [3600]

    def test_refuses_a_pack_that_is_not_vendored(self, tmp_path: Path) -> None:
        origin = GitOrigin(repository="https://example.invalid/x.git", ref="a" * 40)
        with pytest.raises(PackVendoringError, match="not a vendored pack"):
            reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "staging")

    def test_clean_upstream_change_merges_without_conflict(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path, "acme", {"scripts/run.py": "line one\nline two\nline three\n"}
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        # Upstream advances with a change to an unrelated line.
        work_dir = tmp_path / "acme-work"
        second_commit = _commit_more(
            work_dir, origin_repo, "scripts/run.py", "line one\nline two CHANGED\nline three\n"
        )

        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)
        outcome = reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        assert outcome.conflicts == ()
        assert "scripts/run.py" in outcome.updated
        merged = (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").read_text()
        assert "CHANGED" in merged
        assert "<<<<<<<" not in merged

    def test_conflicting_change_leaves_conflict_markers(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path, "acme", {"scripts/run.py": "line one\nline two\nline three\n"}
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        # Local fix changes line two.
        (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").write_text(
            "line one\nline two LOCAL FIX\nline three\n"
        )

        # Upstream also changes line two, differently.
        work_dir = tmp_path / "acme-work"
        second_commit = _commit_more(
            work_dir,
            origin_repo,
            "scripts/run.py",
            "line one\nline two UPSTREAM CHANGE\nline three\n",
        )

        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)
        outcome = reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        assert "scripts/run.py" in outcome.conflicts
        merged = (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").read_text()
        assert "<<<<<<<" in merged
        assert "LOCAL FIX" in merged
        assert "UPSTREAM CHANGE" in merged

    def test_advances_the_pristine_base_and_records_reconciled_at(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path, "acme", {"scripts/run.py": "line one\n"}
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        work_dir = tmp_path / "acme-work"
        second_commit = _commit_more(work_dir, origin_repo, "scripts/run.py", "line one changed\n")
        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)

        reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        record = read_vendored_packs(tmp_path)["acme"]
        assert record.source == f"git:{second_commit}"
        assert record.reconciled_at is not None
        assert (
            pristine_pack_root(tmp_path, "acme") / "scripts" / "run.py"
        ).read_text() == "line one changed\n"

    def test_upstream_only_addition_is_added_without_conflict(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path, "acme", {"scripts/run.py": "line one\n"}
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        work_dir = tmp_path / "acme-work"
        second_commit = _commit_more(
            work_dir, origin_repo, "scripts/new_helper.py", "helper = True\n"
        )
        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)

        outcome = reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        assert "scripts/new_helper.py" in outcome.added
        assert outcome.conflicts == ()
        assert (
            authored_pack_root(tmp_path, "acme") / "scripts" / "new_helper.py"
        ).read_text() == "helper = True\n"

    def test_local_only_deletion_with_no_upstream_change_stays_deleted(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path,
            "acme",
            {"scripts/run.py": "line one\n", "scripts/unused.py": "dead = True\n"},
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        # Local fix removes a dead file.
        (authored_pack_root(tmp_path, "acme") / "scripts" / "unused.py").unlink()

        # Upstream advances an unrelated file only.
        work_dir = tmp_path / "acme-work"
        second_commit = _commit_more(work_dir, origin_repo, "scripts/run.py", "line one changed\n")
        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)

        outcome = reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        assert outcome.conflicts == ()
        assert not (authored_pack_root(tmp_path, "acme") / "scripts" / "unused.py").exists()

    def test_upstream_deletes_a_file_with_local_edits_is_a_conflict(
        self, tmp_path: Path, local_git_origins
    ) -> None:
        origin_repo, first_commit = _make_bare_git_origin(
            tmp_path, "acme", {"scripts/run.py": "line one\n"}
        )
        fetched_source = fetch_pack(
            GitOrigin(repository=f"file://{origin_repo}", ref=first_commit),
            "acme",
            tmp_path / "fetch-stage",
        )
        shutil.copytree(fetched_source, fetched_pack_root(tmp_path, "acme"))
        vendor_pack(tmp_path, "acme")

        # Local fix edits the file upstream is about to delete.
        (authored_pack_root(tmp_path, "acme") / "scripts" / "run.py").write_text(
            "line one, locally fixed\n"
        )

        import subprocess

        work_dir = tmp_path / "acme-work"
        (work_dir / "scripts" / "run.py").unlink()
        subprocess.run(["git", "-C", str(work_dir), "add", "-A"], check=True)
        subprocess.run(
            ["git", "-C", str(work_dir), "commit", "--quiet", "-m", "remove run.py"],
            check=True,
        )
        subprocess.run(
            [
                "git",
                "-C",
                str(work_dir),
                "push",
                "--quiet",
                str(origin_repo),
                "HEAD:refs/heads/main",
            ],
            check=True,
        )
        second_commit = subprocess.run(
            ["git", "-C", str(work_dir), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        origin = GitOrigin(repository=f"file://{origin_repo}", ref=second_commit)

        outcome = reconcile_vendored_pack(tmp_path, "acme", origin, tmp_path / "reconcile-stage")

        assert "scripts/run.py" in outcome.conflicts
        # The local fix survives -- upstream's deletion is reported, not applied.
        assert (
            authored_pack_root(tmp_path, "acme") / "scripts" / "run.py"
        ).read_text() == "line one, locally fixed\n"


class TestGeneratedPackIsNeverVendored:
    """A generated pack's permanent home is the generator input (REQ-PLATFORM-077)."""

    def test_vendoring_a_generated_pack_is_refused_naming_the_extension(
        self, tmp_path: Path, monkeypatch
    ) -> None:
        platform_packs = Path(__file__).resolve().parents[2] / "packs"
        monkeypatch.setenv("ARTALIZED_PACK_SOURCE", str(platform_packs))
        workspace = tmp_path / "workspace"
        (workspace / ".artalized").mkdir(parents=True)
        (workspace / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": ["reference"]})
        )

        with pytest.raises(PackVendoringError) as refusal:
            vendor_pack(workspace, "reference-generated")

        message = str(refusal.value)
        assert "generated by extension 'reference'" in message
        assert "change the extension's generator inputs instead" in message
        assert not authored_pack_root(workspace, "reference-generated").exists()

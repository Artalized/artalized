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
"""The exercise ``gh`` stub follows the pull requests a run creates (REQ-EXTENSION-108, bug-003).

A stub that answers from a list of canned replies reads a command nobody listed as "nothing found", so a stage
that asks after a pull request it just created is told there is none. These tests run the stub script itself.
"""

import json
import os
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import exercise_run

GIT_IDENTITY = {
    "GIT_AUTHOR_NAME": "Test",
    "GIT_AUTHOR_EMAIL": "test@example.invalid",
    "GIT_COMMITTER_NAME": "Test",
    "GIT_COMMITTER_EMAIL": "test@example.invalid",
}


def _git(cwd: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, **GIT_IDENTITY},
    )
    return done.stdout.strip()


class Fixture:
    """A repository with a bare origin carrying ``develop`` and a ``requirements`` branch one commit ahead of it."""

    def __init__(self, root: Path):
        self.origin = root / "origin.git"
        self.repo = root / "repo"
        self.root = root
        _git(root, "init", "--quiet", "--bare", "-b", "develop", str(self.origin))
        _git(root, "clone", "--quiet", str(self.origin), str(self.repo))
        (self.repo / "README.md").write_text("seed\n", encoding="utf-8")
        _git(self.repo, "add", "README.md")
        _git(self.repo, "commit", "--quiet", "-m", "seed")
        _git(self.repo, "push", "--quiet", "origin", "HEAD:develop")
        _git(self.repo, "checkout", "--quiet", "-b", "requirements")
        (self.repo / "requirement.md").write_text("a requirement\n", encoding="utf-8")
        _git(self.repo, "add", "requirement.md")
        _git(self.repo, "commit", "--quiet", "-m", "add a requirement")
        _git(self.repo, "push", "--quiet", "origin", "requirements")

    def stub(self, responses=(), **options) -> "Stub":
        bin_dir = exercise_run.write_gh_stub_for_responses(
            self.root, self.repo, list(responses), str(self.origin), **options
        )
        return Stub(bin_dir / "gh", self)

    def origin_head(self, branch: str) -> str:
        return _git(self.origin, "rev-parse", f"refs/heads/{branch}")

    def origin_files(self, branch: str) -> list[str]:
        return _git(self.origin, "ls-tree", "-r", "--name-only", branch).splitlines()


class Stub:
    def __init__(self, executable: Path, fixture: Fixture):
        self.executable = executable
        self.fixture = fixture

    def run(self, *argv: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [str(self.executable), *argv],
            cwd=self.fixture.repo,
            capture_output=True,
            text=True,
            check=False,
        )

    def json(self, *argv: str):
        done = self.run(*argv)
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)

    def create(self, head: str = "requirements", base: str = "develop", title: str = "t") -> str:
        done = self.run(
            "pr",
            "create",
            "--draft",
            "--title",
            title,
            "--body",
            "b",
            "--base",
            base,
            "--head",
            head,
        )
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()


@pytest.fixture
def fixture(tmp_path: Path) -> Fixture:
    return Fixture(tmp_path)


class TestOpenPullRequestIsListed:
    """The command ``acme requirements check-completion`` runs after the publish node created the pull request."""

    CHECK_DONE_LIST = (
        "pr",
        "list",
        "--head",
        "requirements",
        "--state",
        "open",
        "--json",
        "number,url,isCrossRepository",
    )

    def test_a_created_pull_request_is_listed_with_the_fields_the_check_reads(self, fixture):
        stub = fixture.stub(strict=True)
        url = stub.create()
        assert stub.json(*self.CHECK_DONE_LIST) == [
            {"number": 1, "url": url, "isCrossRepository": False}
        ]

    def test_nothing_is_listed_before_a_pull_request_is_created(self, fixture):
        assert fixture.stub(strict=True).json(*self.CHECK_DONE_LIST) == []

    def test_a_pull_request_of_another_head_is_not_listed(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create(head="other")
        assert stub.json(*self.CHECK_DONE_LIST) == []

    def test_creating_prints_the_url_and_numbers_the_pull_requests_in_order(self, fixture):
        stub = fixture.stub()
        assert stub.create(head="a").endswith("/pull/1")
        assert stub.create(head="b").endswith("/pull/2")

    def test_creating_again_for_a_head_with_an_open_pull_request_reuses_it(self, fixture):
        stub = fixture.stub()
        assert stub.create() == stub.create()

    def test_the_head_defaults_to_the_current_branch(self, fixture):
        stub = fixture.stub()
        stub.run("pr", "create", "--title", "t", "--body", "b", "--base", "develop")
        assert [row["headRefName"] for row in stub.json("pr", "list", "--json", "headRefName")] == [
            "requirements"
        ]

    def test_jq_filters_the_listed_state(self, fixture):
        stub = fixture.stub()
        stub.create()
        assert (
            stub.run(
                "pr", "list", "--head", "requirements", "--json", "number", "--jq", ".[].number"
            ).stdout.strip()
            == "1"
        )


class TestPullRequestState:
    def test_a_draft_pull_request_reads_as_draft_until_it_is_made_ready(self, fixture):
        stub = fixture.stub()
        stub.create()
        assert stub.json("pr", "view", "1", "--json", "isDraft") == {"isDraft": True}
        stub.run("pr", "ready", "1")
        assert stub.json("pr", "view", "1", "--json", "isDraft") == {"isDraft": False}
        stub.run("pr", "ready", "1", "--undo")
        assert stub.json("pr", "view", "1", "--json", "isDraft") == {"isDraft": True}

    def test_a_pull_request_is_viewed_by_number_url_or_head_branch(self, fixture):
        stub = fixture.stub()
        url = stub.create()
        for selector in ("1", url, "requirements"):
            assert stub.json("pr", "view", selector, "--json", "number,baseRefName") == {
                "number": 1,
                "baseRefName": "develop",
            }

    def test_a_pull_request_nobody_created_reads_as_an_empty_object(self, fixture):
        assert fixture.stub().json("pr", "view", "9", "--json", "state") == {}

    def test_a_merged_pull_request_is_no_longer_listed_as_open(self, fixture):
        stub = fixture.stub()
        stub.create()
        assert stub.run("pr", "merge", "1", "--squash", "--auto").returncode == 0
        assert (
            stub.json("pr", "list", "--head", "requirements", "--state", "open", "--json", "number")
            == []
        )
        assert stub.json(
            "pr", "list", "--head", "requirements", "--state", "merged", "--json", "number"
        ) == [{"number": 1}]
        assert (
            stub.run("pr", "view", "1", "--json", "state", "--jq", ".state").stdout.strip()
            == "MERGED"
        )

    def test_a_closed_pull_request_is_not_open(self, fixture):
        stub = fixture.stub()
        stub.create()
        stub.run("pr", "close", "1")
        assert stub.json("pr", "list", "--state", "open", "--json", "number") == []
        assert stub.json("pr", "list", "--state", "all", "--json", "state") == [{"state": "CLOSED"}]

    def test_edits_change_the_title_the_body_the_base_and_the_labels(self, fixture):
        stub = fixture.stub()
        stub.create()
        stub.run(
            "pr",
            "edit",
            "1",
            "--title",
            "new title",
            "--body",
            "new body",
            "--base",
            "other",
            "--add-label",
            "ready",
        )
        viewed = stub.json("pr", "view", "1", "--json", "title,body,baseRefName,labels")
        assert viewed == {
            "title": "new title",
            "body": "new body",
            "baseRefName": "other",
            "labels": [{"name": "ready"}],
        }

    def test_the_merge_state_fields_finalize_reads_describe_a_clean_open_pull_request(
        self, fixture
    ):
        stub = fixture.stub()
        stub.create()
        stub.run("pr", "ready", "1")
        viewed = stub.json(
            "pr",
            "view",
            "1",
            "--json",
            "state,isDraft,reviewDecision,mergeStateStatus,mergeable,autoMergeRequest",
        )
        assert viewed == {
            "state": "OPEN",
            "isDraft": False,
            "reviewDecision": "",
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "autoMergeRequest": None,
        }

    def test_a_listed_pull_request_carries_its_author_for_the_provisioning_ownership_check(
        self, fixture
    ):
        stub = fixture.stub()
        stub.create()
        assert stub.json("pr", "list", "--json", "author") == [{"author": {"login": "exercise"}}]
        assert stub.run("api", "user", "--jq", ".login").stdout.strip() == "exercise"


class TestMergeOnTheLocalOrigin:
    def test_merging_a_recorded_pull_request_lands_its_head_on_its_base(self, fixture):
        stub = fixture.stub(merge_recorded_prs=True)
        stub.create()
        base_before = fixture.origin_head("develop")
        stub.run("pr", "merge", "1", "--squash", "--auto")
        assert fixture.origin_head("develop") != base_before
        assert "requirement.md" in fixture.origin_files("develop")
        merged = stub.json("pr", "view", "1", "--json", "state,mergeCommit")
        assert merged == {"state": "MERGED", "mergeCommit": {"oid": fixture.origin_head("develop")}}

    def test_without_the_option_a_merge_only_records_the_state(self, fixture):
        stub = fixture.stub()
        stub.create()
        base_before = fixture.origin_head("develop")
        stub.run("pr", "merge", "1", "--squash")
        assert fixture.origin_head("develop") == base_before
        assert stub.json("pr", "view", "1", "--json", "state") == {"state": "MERGED"}

    def test_a_response_that_merges_is_the_only_merge_made(self, fixture):
        entry = {
            "match": "^pr merge",
            "merge": {"head": "requirements", "into": "develop", "message": "landed"},
        }
        stub = fixture.stub([entry], merge_recorded_prs=True)
        stub.create()
        stub.run("pr", "merge", "1", "--squash")
        log = _git(fixture.origin, "log", "--format=%s", "develop").splitlines()
        assert log.count("landed") == 1
        assert not [subject for subject in log if subject.startswith("Merge pull request")]
        assert stub.json("pr", "view", "1", "--json", "state") == {"state": "MERGED"}

    def test_merging_twice_does_not_merge_again(self, fixture):
        stub = fixture.stub(merge_recorded_prs=True)
        stub.create()
        stub.run("pr", "merge", "1", "--squash")
        after_first = fixture.origin_head("develop")
        stub.run("pr", "merge", "1", "--squash")
        assert fixture.origin_head("develop") == after_first


class TestRestEndpoints:
    def test_the_rest_listing_of_open_pull_requests_filters_by_head(self, fixture):
        stub = fixture.stub()
        stub.create()
        listed = stub.json("api", "repos/exercise/repo/pulls?state=open&head=exercise:requirements")
        assert [
            (pull["number"], pull["head"]["ref"], pull["base"]["ref"], pull["draft"])
            for pull in listed
        ] == [(1, "requirements", "develop", True)]
        assert stub.json("api", "repos/exercise/repo/pulls?state=open&head=exercise:other") == []

    def test_a_base_patch_retargets_the_pull_request_and_reads_back(self, fixture):
        stub = fixture.stub()
        stub.create()
        patched = stub.run(
            "api",
            "--method",
            "PATCH",
            "repos/exercise/repo/pulls/1",
            "-f",
            "base=integration",
            "--silent",
        )
        assert patched.returncode == 0
        assert (
            stub.run("api", "repos/exercise/repo/pulls/1", "--jq", ".base.ref").stdout.strip()
            == "integration"
        )
        assert stub.json("pr", "view", "1", "--json", "baseRefName") == {
            "baseRefName": "integration"
        }

    def test_a_payload_patch_updates_the_body(self, fixture, tmp_path):
        stub = fixture.stub()
        stub.create()
        payload = tmp_path / "payload.json"
        payload.write_text(json.dumps({"body": "refreshed"}), encoding="utf-8")
        stub.run(
            "api",
            "--method",
            "PATCH",
            "repos/exercise/repo/pulls/1",
            "--input",
            str(payload),
            "--silent",
        )
        assert (
            stub.run("pr", "view", "1", "--json", "body", "--jq", ".body").stdout.strip()
            == "refreshed"
        )

    def test_the_review_thread_query_reports_no_open_thread(self, fixture):
        threads = fixture.stub().json(
            "api",
            "graphql",
            "-f",
            "owner=exercise",
            "-f",
            "repo=repo",
            "-F",
            "pr=1",
            "-f",
            "query=q",
        )
        reviewed = threads["data"]["repository"]["pullRequest"]["reviewThreads"]
        assert reviewed == {"nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None}}

    def test_the_labels_a_run_posts_are_read_back(self, fixture):
        stub = fixture.stub()
        stub.create()
        endpoint = "repos/exercise/repo/issues/1/labels"
        stub.run("api", "--method", "POST", endpoint, "-f", "labels[]=ready-for-review", "--silent")
        assert stub.json("api", endpoint) == [{"name": "ready-for-review"}]
        assert stub.json("pr", "view", "1", "--json", "labels") == {
            "labels": [{"name": "ready-for-review"}]
        }


class TestWritesReadBackAsWritten:
    """bug-006: a write a run issues reads back as written from every command that shows it."""

    ENDPOINT = "repos/exercise/repo/issues/1/labels"

    def _names(self, stub):
        return [row["name"] for row in stub.json("api", self.ENDPOINT)]

    def test_a_label_the_run_added_is_not_hidden_by_any_canned_label_answer(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        stub.run(
            "api", "--method", "POST", self.ENDPOINT, "-f", "labels[]=ready-for-review", "--silent"
        )
        read = stub.run("api", self.ENDPOINT, "--jq", ".[].name")
        assert read.stdout.split() == ["ready-for-review"]

    def test_a_deleted_label_disappears_and_the_others_stay(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        for name in ("a", "b with space"):
            stub.run("api", "--method", "POST", self.ENDPOINT, "-f", f"labels[]={name}", "--silent")
        stub.run("api", "--method", "DELETE", f"{self.ENDPOINT}/b%20with%20space", "--silent")
        assert self._names(stub) == ["a"]

    def test_edit_adds_and_removes_labels_with_repeated_and_comma_separated_flags(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        stub.run("pr", "edit", "1", "--add-label", "x,y", "--add-label", "z")
        stub.run("pr", "edit", "1", "--remove-label", "y", "--remove-label", "q")
        assert self._names(stub) == ["x", "z"]

    def test_a_label_given_at_creation_is_on_the_pull_request(self, fixture):
        stub = fixture.stub(strict=True)
        stub.run(
            "pr",
            "create",
            "--title",
            "t",
            "--body",
            "b",
            "--base",
            "develop",
            "--head",
            "requirements",
            "--label",
            "first",
        )
        assert self._names(stub) == ["first"]

    def test_a_comment_is_read_back_and_a_closing_comment_too(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        stub.run("pr", "comment", "1", "--body", "<!-- marker -->")
        stub.run("pr", "close", "1", "--comment", "closing")
        bodies = [
            comment["body"]
            for comment in stub.json("pr", "view", "1", "--json", "comments")["comments"]
        ]
        assert bodies == ["<!-- marker -->", "closing"]

    def test_a_closed_pull_request_reopens(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        stub.run("pr", "close", "1")
        stub.run("pr", "reopen", "1")
        assert stub.json("pr", "view", "1", "--json", "state") == {"state": "OPEN"}

    def test_a_body_file_sets_the_body(self, fixture, tmp_path):
        stub = fixture.stub(strict=True)
        stub.create()
        body_file = tmp_path / "body.md"
        body_file.write_text("from a file", encoding="utf-8")
        stub.run("pr", "edit", "1", "--body-file", str(body_file))
        assert stub.json("pr", "view", "1", "--json", "body") == {"body": "from a file"}

    def test_a_label_write_changes_no_other_field(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        before = stub.json("pr", "view", "1", "--json", "title,body,isDraft,state,baseRefName")
        stub.run("api", "--method", "POST", self.ENDPOINT, "-f", "labels[]=x", "--silent")
        assert (
            stub.json("pr", "view", "1", "--json", "title,body,isDraft,state,baseRefName") == before
        )

    def test_the_declared_constants_are_answered_and_can_be_replaced(self, fixture):
        default = fixture.stub(strict=True)
        default.create()
        assert default.json("pr", "view", "1", "--json", "reviewDecision,mergeable") == {
            "reviewDecision": "",
            "mergeable": "MERGEABLE",
        }
        (fixture.root / "other").mkdir()
        declared = Fixture(fixture.root / "other").stub(
            strict=True, pr_constants={"reviewDecision": "APPROVED"}
        )
        declared.create()
        assert declared.json("pr", "view", "1", "--json", "reviewDecision") == {
            "reviewDecision": "APPROVED"
        }

    def test_checks_answer_an_empty_list_when_asked_for_json(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        assert stub.json("pr", "checks", "1", "--json", "name,state") == []


class TestReadsWithNoAnswerAreRefused:
    def test_a_strict_stub_refuses_a_field_that_is_neither_recorded_nor_declared(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        done = stub.run("pr", "view", "1", "--json", "title,deployments")
        assert done.returncode == 1
        assert "no answer for `gh pr view 1 --json title,deployments`" in done.stderr
        assert "deployments" in done.stderr
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == [
            "gh pr view 1 --json title,deployments"
        ]

    def test_a_listing_refuses_an_unknown_field_too(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        assert stub.run("pr", "list", "--json", "number,deployments").returncode == 1

    def test_a_stub_that_is_not_strict_drops_an_unknown_field_as_before(self, fixture):
        stub = fixture.stub()
        stub.create()
        assert stub.json("pr", "view", "1", "--json", "title,deployments") == {"title": "t"}

    def test_a_strict_stub_answers_a_missing_pull_request_as_the_hosting_cli_does(self, fixture):
        stub = fixture.stub(strict=True)
        done = stub.run("pr", "view", "9", "--json", "state")
        assert done.returncode == 1
        assert "no pull requests found" in done.stderr
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == []


class TestCannedResponsesStillWin:
    def test_a_matching_response_answers_instead_of_the_recorded_state(self, fixture):
        stub = fixture.stub([{"match": "^pr view 1 --json state", "stdout": "MERGED\n"}])
        stub.create()
        assert stub.run("pr", "view", "1", "--json", "state").stdout == "MERGED\n"

    def test_a_response_gated_on_an_earlier_call_answers_only_after_it(self, fixture):
        stub = fixture.stub([{"match": "^pr list", "after": "^pr merge", "stdout": "[1]"}])
        assert stub.json("pr", "list", "--json", "number") == []
        stub.run("pr", "merge", "1")
        assert stub.json("pr", "list", "--json", "number") == [1]


class TestUnansweredCommands:
    def test_a_strict_stub_fails_an_unlisted_command_and_names_it(self, fixture):
        stub = fixture.stub(strict=True)
        done = stub.run("issue", "list", "--state", "open")
        assert done.returncode == 1
        assert "no answer for `gh issue list --state open`" in done.stderr
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == [
            "gh issue list --state open"
        ]

    def test_a_strict_stub_fails_an_unlisted_rest_endpoint(self, fixture):
        stub = fixture.stub(strict=True)
        assert stub.run("api", "repos/exercise/repo/actions/runs").returncode == 1
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == [
            "gh api repos/exercise/repo/actions/runs"
        ]

    def test_a_stub_that_is_not_strict_keeps_the_old_answers_and_records_the_command(self, fixture):
        stub = fixture.stub()
        assert stub.run("issue", "list").returncode == 0
        quiet = stub.run("api", "repos/exercise/repo/actions/runs")
        assert (quiet.returncode, quiet.stdout.strip()) == (0, "{}")
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == [
            "gh issue list",
            "gh api repos/exercise/repo/actions/runs",
        ]

    def test_an_answered_command_is_not_recorded(self, fixture):
        stub = fixture.stub(strict=True)
        stub.create()
        stub.run("pr", "list", "--state", "open", "--json", "number")
        stub.run("auth", "status")
        assert exercise_run.read_unanswered_gh_commands(fixture.repo) == []

    def test_no_record_file_means_no_unanswered_command(self, tmp_path):
        assert exercise_run.read_unanswered_gh_commands(tmp_path) == []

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

"""Run one named pipeline exercise and assert its branch and outcome checks (REQ-PLATFORM-060).

Materializes the exercise's workspace snapshot into a scratch directory under
``<workspace>/.temp/exercises/<run-id>/``, runs the pipeline headlessly against
an isolated state database (answering HITL pauses from the exercise's
``answers``), then reports which nodes ran or were skipped, whether the
declared branch was taken, and the result of every outcome check.
"""

from __future__ import annotations

import contextlib
import json
import os
import pwd
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import yaml

from .config_root import config_root, default_config_root, is_external
from .engine import validate_pipeline_startup
from .engine_config import (
    EXERCISE_GENERATED_EXECUTABLES_ENV_VAR,
    EXERCISE_GENERATED_EXECUTABLES_GRANTED,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
    SANDBOX_OAUTH_SESSION_GRANTED,
)
from .exercise_prepare import apply_preparation
from .exercises import (
    EXERCISES_SUFFIX,
    CheckResult,
    Exercise,
    ExerciseError,
    UnscriptedPromptError,
    evaluate_checks,
    load_exercises,
    materialize_snapshot,
    validate_snapshot_repo,
)
from .git_worktree import linked_worktrees_of
from .history_blobs import blob_root_for
from .history_blobs import load as load_blob
from .identity import IdentityStore
from .models import NodeType, PipelineConfig
from .pack_capability_grants import GENERATED_EXECUTABLES_CAPABILITY, OAUTH_SESSION_CAPABILITY
from .pack_generator import GeneratorDeclarationError, generating_extensions
from .pack_resolution import declared_pipeline_pack, pack_of_pipeline_path
from .run_launcher import (
    build_worker_command,
    create_test_run,
    finish_test_run,
    grant_capability,
    grant_unqualified_capability,
)
from .runner import DIALOG_INVALID_ANSWER_MARKER
from .stub_paths import enumerate_paths, terminal_from_completed

_GH_STUB_TEMPLATE = """#!__PYTHON__
import json, os, re, subprocess, sys, urllib.parse

LOG_PATH = __LOG_PATH__
RESPONSES = json.loads(__RESPONSES__)
ORIGIN = __ORIGIN__
STRICT = __STRICT__
MERGE_RECORDED = __MERGE_RECORDED__
PR_CONSTANTS = json.loads(__PR_CONSTANTS__)
MERGE_PATH = LOG_PATH + ".merge"
PRS_PATH = LOG_PATH + ".prs.json"
LABELS_PATH = LOG_PATH + ".labels.json"
UNANSWERED_PATH = LOG_PATH + ".unanswered"
PR_URL_PREFIX = "https://github.invalid/exercise/repo/pull/"
# Flags that take a value, so the word after them is not a positional argument.
VALUE_FLAGS = {"--json", "--jq", "-q", "--repo", "-R", "--head", "-H", "--base", "-B", "--state", "-s", "--limit", "-L",
               "--title", "-t", "--body", "-b", "--comment", "-c", "--method", "-X", "-f", "-F", "--input", "--hostname",
               "--header", "--template", "--add-label", "--remove-label", "--label", "-l", "--add-reviewer", "--subject",
               "--match-head-commit", "--author-email", "--body-file", "-F", "--cache"}
argv = sys.argv[1:]
earlier = []
if os.path.exists(LOG_PATH):
    with open(LOG_PATH, encoding="utf-8") as log:
        earlier = [" ".join(json.loads(line)["argv"]) for line in log if line.strip()]
with open(LOG_PATH, "a", encoding="utf-8") as log:
    log.write(json.dumps({"argv": argv, "cwd": os.getcwd()}) + "\\n")
joined = " ".join(argv)


def run_git(*args, git_dir=None):
    command = ["git", "--git-dir", git_dir, *args] if git_dir else ["git", *args]
    done = subprocess.run(command, capture_output=True, text=True, cwd=os.getcwd() if not git_dir else None)
    return done.stdout.strip() if done.returncode == 0 else ""


def merge_into_origin(head, into, message):
    # Merge `head` into `into` on the bare origin with plumbing, as the hosting service would on `gh pr merge`.
    identity = {"GIT_AUTHOR_NAME": "Artalized Development", "GIT_AUTHOR_EMAIL": "development@artalized.com",
                "GIT_COMMITTER_NAME": "Artalized Development", "GIT_COMMITTER_EMAIL": "development@artalized.com"}
    environment = dict(os.environ, **identity)

    def git(*args, **kwargs):
        done = subprocess.run(["git", "--git-dir", ORIGIN, *args], capture_output=True, text=True, env=environment, **kwargs)
        return done.stdout.strip()

    base_sha = git("rev-parse", "refs/heads/" + into)
    head_sha = git("rev-parse", "refs/heads/" + head)
    if "--rebase" in argv:
        merged = head_sha
    else:
        tree = git("merge-tree", "--write-tree", base_sha, head_sha).splitlines()[0]
        parents = ["-p", base_sha] + (["-p", head_sha] if "--merge" in argv else [])
        merged = git("commit-tree", tree, *parents, "-m", message)
    git("update-ref", "refs/heads/" + into, merged, base_sha)
    with open(MERGE_PATH, "w", encoding="utf-8") as record:
        record.write(merged)


def matching_entry():
    for entry in RESPONSES:
        after = entry.get("after")
        if after and not any(re.search(after, call) for call in earlier):
            continue
        if re.search(entry["match"], joined):
            return entry
    return None


def load_json(path, default):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as stored:
        return json.load(stored)


def save_json(path, value):
    with open(path, "w", encoding="utf-8") as stored:
        json.dump(value, stored)


def flag_value(*names):
    for index, word in enumerate(argv):
        for name in names:
            if word == name and index + 1 < len(argv):
                return argv[index + 1]
            if name.startswith("--") and word.startswith(name + "="):
                return word.split("=", 1)[1]
    return None


def flag_values(*names):
    # Every value of a repeatable flag, a comma-separated value split into its names.
    found = []
    for index, word in enumerate(argv):
        for name in names:
            if word == name and index + 1 < len(argv):
                found.append(argv[index + 1])
            elif name.startswith("--") and word.startswith(name + "="):
                found.append(word.split("=", 1)[1])
    return [part for value in found for part in value.split(",") if part]


def body_argument():
    # The body a command was handed inline (--body) or in a file (--body-file); None when it names neither.
    inline = flag_value("--body", "-b")
    if inline is not None:
        return inline
    path = flag_value("--body-file", "-F")
    if path is None:
        return None
    return sys.stdin.read() if path == "-" else open(path, encoding="utf-8").read()


def field_values(*names):
    # The `key=value` pairs handed to `-f` / `-F`, as a dict.
    pairs = {}
    for index, word in enumerate(argv[:-1]):
        if word in names and "=" in argv[index + 1]:
            key, value = argv[index + 1].split("=", 1)
            pairs[key] = value
    return pairs


def positional(start):
    skip = False
    for word in argv[start:]:
        if skip:
            skip = False
        elif word in VALUE_FLAGS:
            skip = True
        elif not word.startswith("-"):
            return word
    return None


def default_branch():
    return run_git("symbolic-ref", "--short", "HEAD", git_dir=ORIGIN) or "master"


def find_pr(prs, selector):
    if selector is None:
        selector = run_git("rev-parse", "--abbrev-ref", "HEAD")
    numbered = re.search(r"(?:/pull/)?(\\d+)$", selector) if re.fullmatch(r"(.*/pull/)?\\d+", selector) else None
    for pr in reversed(prs):
        if numbered and pr["number"] == int(numbered.group(1)):
            return pr
        if not numbered and pr["headRefName"] == selector:
            return pr
    return None


def labels_of(pr):
    stored = load_json(LABELS_PATH, {})
    return next((names for endpoint, names in stored.items() if endpoint.endswith("/issues/%d/labels" % pr["number"])), [])


def add_labels(pr, names):
    stored = load_json(LABELS_PATH, {})
    endpoint = "repos/exercise/repo/issues/%d/labels" % pr["number"]
    present = stored.setdefault(endpoint, [])
    present.extend(name for name in dict.fromkeys(names) if name not in present)
    save_json(LABELS_PATH, stored)


def remove_labels(pr, names):
    stored = load_json(LABELS_PATH, {})
    endpoint = "repos/exercise/repo/issues/%d/labels" % pr["number"]
    stored[endpoint] = [name for name in stored.get(endpoint, []) if name not in names]
    save_json(LABELS_PATH, stored)


def head_oid_of(pr):
    return pr.get("mergedHeadOid") or run_git("rev-parse", "refs/heads/" + pr["headRefName"], git_dir=ORIGIN)


def merge_commit_of(pr):
    if pr["state"] != "MERGED":
        return None
    oid = pr.get("mergeCommitOid") or (open(MERGE_PATH, encoding="utf-8").read() if os.path.exists(MERGE_PATH) else "")
    return {"oid": oid or head_oid_of(pr) or "0" * 40}


def pr_fields(pr):
    # The state a run wrote is read back from the record; every other field is a declared constant (PR_CONSTANTS).
    fields = dict(PR_CONSTANTS)
    fields.update({
        "number": pr["number"], "url": pr["url"], "title": pr["title"], "body": pr["body"], "state": pr["state"],
        "isDraft": pr["isDraft"], "headRefName": pr["headRefName"], "baseRefName": pr["baseRefName"],
        "headRefOid": head_oid_of(pr), "comments": [{"body": text} for text in pr.get("comments", [])],
        "labels": [{"name": name} for name in labels_of(pr)], "mergedAt": "2026-01-01T00:00:00Z" if pr["state"] == "MERGED" else None,
        "mergeCommit": merge_commit_of(pr),
    })
    return fields


def rest_pull(pr):
    merged = merge_commit_of(pr)
    return {
        "number": pr["number"], "html_url": pr["url"], "url": pr["url"], "title": pr["title"], "body": pr["body"],
        "state": "open" if pr["state"] == "OPEN" else "closed", "merged": pr["state"] == "MERGED", "draft": pr["isDraft"],
        "head": {"ref": pr["headRefName"], "sha": head_oid_of(pr), "repo": {"full_name": "exercise/repo"}},
        "base": {"ref": pr["baseRefName"]}, "user": {"login": "exercise"},
        "labels": [{"name": name} for name in labels_of(pr)], "merge_commit_sha": merged["oid"] if merged else None,
        "merged_at": "2026-01-01T00:00:00Z" if merged else None,
    }


def selected(record, fields):
    names = fields.split(",")
    unknown = [name for name in names if name not in record]
    if unknown and STRICT:
        refuse("no value for the --json field(s) %s: record the state a run writes or declare it as a constant of the fixture" % ",".join(unknown))
    return {name: record[name] for name in names if name in record}


def refuse(reason):
    record_unanswered()
    sys.stderr.write("gh stub: no answer for `gh %s`: %s\\n" % (joined, reason))
    sys.exit(1)


def apply_edit(pr, title, body, base):
    if title is not None:
        pr["title"] = title
    if body is not None:
        pr["body"] = body
    if base is not None:
        pr["baseRefName"] = base


def record_state_change(entry):
    # Keep the recorded pull requests consistent with what the calls did, then return the pull request they touched.
    prs = load_json(PRS_PATH, [])
    touched = None
    if argv[:2] == ["pr", "create"]:
        head = (flag_value("--head", "-H") or run_git("rev-parse", "--abbrev-ref", "HEAD")).split(":")[-1]
        touched = next((pr for pr in prs if pr["headRefName"] == head and pr["state"] == "OPEN"), None)
        if touched is None:
            number = max([pr["number"] for pr in prs], default=0) + 1
            touched = {"number": number, "url": PR_URL_PREFIX + str(number), "title": flag_value("--title", "-t") or head,
                       "body": body_argument() or "", "state": "OPEN", "isDraft": "--draft" in argv or "-d" in argv,
                       "headRefName": head, "baseRefName": flag_value("--base", "-B") or default_branch(), "comments": []}
            prs.append(touched)
            add_labels(touched, flag_values("--label", "-l"))
    elif argv[:1] == ["pr"] and argv[1:2] in (["ready"], ["merge"], ["close"], ["edit"], ["comment"], ["reopen"]):
        touched = find_pr(prs, positional(2))
        if touched is not None:
            apply_pr_command(touched, entry)
    elif argv[:1] == ["api"]:
        match = re.search(r"pulls/(\\d+)$", positional(1) or "")
        method = (flag_value("--method", "-X") or "").upper()
        touched = find_pr(prs, match.group(1)) if match and method == "PATCH" else None
        if touched is not None:
            payload = load_json(flag_value("--input"), {}) if flag_value("--input") else {}
            payload.update(field_values("-f", "-F", "--raw-field", "--field"))
            apply_edit(touched, payload.get("title"), payload.get("body"), payload.get("base"))
            if payload.get("state") == "closed":
                touched["state"] = "CLOSED"
    if touched is not None:
        save_json(PRS_PATH, prs)
    return touched


def apply_pr_command(pr, entry):
    command = argv[1]
    if command == "ready":
        pr["isDraft"] = "--undo" in argv
    elif command == "close":
        pr["state"] = "CLOSED"
        if flag_value("--comment", "-c"):
            pr.setdefault("comments", []).append(flag_value("--comment", "-c"))
    elif command == "reopen" and pr["state"] == "CLOSED":
        pr["state"] = "OPEN"
    elif command == "comment":
        pr.setdefault("comments", []).append(body_argument() or "")
    elif command == "edit":
        apply_edit(pr, flag_value("--title", "-t"), body_argument(), flag_value("--base", "-B"))
        add_labels(pr, flag_values("--add-label"))
        remove_labels(pr, flag_values("--remove-label"))
    elif command == "merge" and pr["state"] == "OPEN":
        pr["mergedHeadOid"] = head_oid_of(pr)
        if MERGE_RECORDED and not (entry and entry.get("merge")):
            merge_into_origin(pr["headRefName"], pr["baseRefName"], "Merge pull request #%d" % pr["number"])
            pr["mergeCommitOid"] = open(MERGE_PATH, encoding="utf-8").read()
        pr["state"] = "MERGED"
        pr["isDraft"] = False


def list_prs(prs):
    state = (flag_value("--state", "-s") or "open").lower()
    head, base = flag_value("--head", "-H"), flag_value("--base", "-B")
    rows = [pr for pr in prs if (state == "all" or pr["state"].lower() == state)
            and (head is None or pr["headRefName"] == head) and (base is None or pr["baseRefName"] == base)]
    limit = flag_value("--limit", "-L")
    return list(reversed(rows))[: int(limit)] if limit else list(reversed(rows))


def pr_answer(prs, touched):
    # Returns (handled, text); text None prints nothing.
    command = argv[1] if len(argv) > 1 else ""
    fields = flag_value("--json")
    if command == "create":
        return True, touched["url"]
    if command == "list":
        rows = list_prs(prs)
        if fields:
            return True, json.dumps([selected(pr_fields(pr), fields) for pr in rows])
        return True, "\\n".join("%d\\t%s\\t%s\\t%s" % (pr["number"], pr["title"], pr["headRefName"], pr["state"]) for pr in rows)
    if command == "view":
        pr = find_pr(prs, positional(2) or flag_value("--head"))
        if pr is None and STRICT:
            # What the hosting CLI says for a pull request that does not exist, so a script that probes sees the real answer.
            sys.stderr.write("no pull requests found for branch or number %s\\n" % (positional(2) or flag_value("--head")))
            sys.exit(1)
        if pr is None:
            return True, "{}"
        return True, json.dumps(selected(pr_fields(pr), fields)) if fields else pr["url"]
    if command in ("ready", "merge", "close", "edit", "comment", "reopen", "review", "diff", "status"):
        return True, None
    if command == "checks":
        return True, "[]" if fields else ""
    return False, None


def api_answer(prs):
    endpoint = positional(1) or ""
    path = endpoint.split("?", 1)[0].lstrip("/")
    query = endpoint.split("?", 1)[1] if "?" in endpoint else ""
    method = (flag_value("--method", "-X") or ("POST" if field_values("-f", "-F") else "GET")).upper()
    if path == "user":
        return True, json.dumps({"login": "exercise"})
    if path == "graphql":
        return True, json.dumps({"data": {"repository": {"pullRequest": {"reviewThreads": {"nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None}}}},
                                          "resolveReviewThread": {"thread": {"isResolved": True}}}})
    labels = re.fullmatch(r"repos/[^/]+/[^/]+/issues/\\d+/labels", path)
    if labels:
        # A label a run POSTs is read back by the same CLI that added it (a CLI that verifies
        # the label landed), so the stub keeps the labels it was handed per issue.
        # An issue number no recorded pull request owns still keeps the labels it was handed.
        issue = int(re.search(r"issues/(\\d+)/labels", path).group(1))
        target = find_pr(prs, str(issue)) or {"number": issue}
        if method in ("POST", "PUT"):
            payload = load_json(flag_value("--input"), {}) if flag_value("--input") else {}
            sent = list(payload.get("labels", [])) + [word.split("=", 1)[1] for word in argv if word.startswith("labels[]=")]
            if method == "PUT":
                remove_labels(target, labels_of(target))
            add_labels(target, sent)
        elif method == "DELETE":
            remove_labels(target, labels_of(target))
        return True, json.dumps([{"name": name} for name in labels_of(target)])
    removed = re.fullmatch(r"repos/[^/]+/[^/]+/issues/(\\d+)/labels/([^/]+)", path)
    if removed:
        target = find_pr(prs, removed.group(1)) or {"number": int(removed.group(1))}
        if method == "DELETE":
            remove_labels(target, [urllib.parse.unquote(removed.group(2))])
        return True, json.dumps([{"name": name} for name in labels_of(target)])
    if re.fullmatch(r"repos/[^/]+/[^/]+/labels(/[^/]+)?", path):
        # The label catalog is not modelled: every label a run looks up exists (a declared constant of the fixture).
        return True, "{}"
    if re.fullmatch(r"repos/[^/]+/[^/]+/issues/\\d+/timeline", path):
        return True, "[]"
    if re.fullmatch(r"repos/[^/]+/[^/]+/pulls", path):
        wanted = dict(pair.split("=", 1) for pair in query.split("&") if "=" in pair)
        state = wanted.get("state", "open")
        head = wanted.get("head", "").split(":")[-1]
        rows = [pr for pr in prs if (state == "all" or pr["state"].lower() == state) and (not head or pr["headRefName"] == head)]
        return True, json.dumps([rest_pull(pr) for pr in reversed(rows)])
    pulled = re.fullmatch(r"repos/[^/]+/[^/]+/pulls/(\\d+)", path)
    if pulled:
        pr = find_pr(prs, pulled.group(1))
        return True, (json.dumps(rest_pull(pr)) if pr is not None and method == "GET" else ("{}" if method == "GET" else None))
    if re.fullmatch(r"repos/[^/]+/[^/]+/pulls/(\\d+/.*|comments/.*)", path):
        return True, "[]" if method == "GET" else "{}"
    if re.fullmatch(r"repos/[^/]+/[^/]+", path):
        return True, json.dumps({"name": "repo", "full_name": "exercise/repo", "default_branch": default_branch(),
                                 "allow_squash_merge": True, "allow_merge_commit": True, "allow_rebase_merge": True,
                                 "permissions": {"admin": True}})
    if re.fullmatch(r"repos/[^/]+/[^/]+/rulesets", path) or re.fullmatch(r"repos/[^/]+/[^/]+/rules/branches/[^/]+", path):
        return True, "[]"
    if re.fullmatch(r"repos/[^/]+/[^/]+/(rulesets/\\d+|branches/[^/]+/protection)", path):
        return True, "{}"
    if re.fullmatch(r"repos/[^/]+/[^/]+/branches/[^/]+", path):
        return True, json.dumps({"protection": {"enabled": False}})
    return False, None


def canned_answer(touched):
    # Returns (handled, text) for a command no response entry answered.
    prs = load_json(PRS_PATH, [])
    if argv[:1] == ["pr"]:
        return pr_answer(prs, touched)
    if argv[:1] == ["api"]:
        return api_answer(prs)
    if argv[:2] == ["repo", "view"]:
        listing = json.dumps({"nameWithOwner": "exercise/repo", "name": "repo", "owner": {"login": "exercise"}, "url": "https://github.invalid/exercise/repo"})
        return True, listing if "--json" in argv else ORIGIN
    if argv[:2] == ["auth", "status"]:
        return True, None
    return False, None


def record_unanswered():
    with open(UNANSWERED_PATH, "a", encoding="utf-8") as record:
        record.write(json.dumps({"argv": argv, "cwd": os.getcwd()}) + "\\n")


entry = matching_entry()
touched = record_state_change(entry)
if entry is not None:
    merge = entry.get("merge")
    if merge:
        merge_into_origin(merge["head"], merge["into"], merge.get("message", "Merge pull request"))
    merged_commit = open(MERGE_PATH, encoding="utf-8").read() if os.path.exists(MERGE_PATH) else ""
    sys.stdout.write(entry.get("stdout", "").replace("${merge_commit}", merged_commit))
    sys.exit(entry.get("exit", 0))
handled, canned = canned_answer(touched)
if not handled:
    record_unanswered()
    if STRICT:
        sys.stderr.write("gh stub: no answer for `gh %s`: add a reply to the fixture's responses or teach the stub the command\\n" % joined)
        sys.exit(1)
    # An exercise run keeps the long-standing answers: an unlisted api call reads as an empty object, anything else as nothing.
    canned = "{}" if argv[:1] == ["api"] else None
if canned is not None:
    expression = None
    for flag in ("--jq", "-q"):
        if flag in argv and argv.index(flag) + 1 < len(argv):
            expression = argv[argv.index(flag) + 1]
    if expression is not None:
        filtered = subprocess.run(["jq", "-r", expression], input=canned, capture_output=True, text=True, check=False)
        canned = filtered.stdout.rstrip("\\n") if filtered.returncode == 0 else ""
    print(canned)
sys.exit(0)
"""

#: The pull request fields no run writes, which the stub answers with these declared values; a chain declares its own
#: (with a reason for each) and passes them to :func:`write_gh_stub_for_responses`.
GH_STUB_PR_CONSTANTS: dict[str, Any] = {
    "isCrossRepository": False,
    "mergeable": "MERGEABLE",
    "mergeStateStatus": "CLEAN",
    "reviewDecision": "",
    "reviewRequests": [],
    "autoMergeRequest": None,
    "statusCheckRollup": [],
    "changedFiles": 0,
    "author": {"login": "exercise"},
}
_GH_CALLS_FILE = "gh-calls.jsonl"
#: The suffix of the file, beside the call log, that lists every command the stub had no answer for.
_GH_UNANSWERED_SUFFIX = ".unanswered"
#: The prefix bash gives the environment variable that carries an exported shell function.
_EXPORTED_SHELL_FUNCTION_PREFIX = "BASH_FUNC_"
_GIT_TRANSPORT_GUARD = {
    "GIT_CONFIG_COUNT": "2",
    "GIT_CONFIG_KEY_0": "protocol.allow",
    "GIT_CONFIG_VALUE_0": "never",
    "GIT_CONFIG_KEY_1": "protocol.file.allow",
    "GIT_CONFIG_VALUE_1": "always",
}
_IMPROVER_SCRATCH_DIR = "improver"
#: What a repository's own pipelines consist of, copied beside an external config root's content.
_REPOSITORY_OWNED_DIRECTORIES = ("pipelines", "bindings", "contracts", "scripts", "skill-baselines")
#: Files the scratch repository keeps out of ``git status``, beside the content a declared
#: generator reads at run time (see :func:`_generator_runtime_paths`).
_INSTALLED_CONTENT_EXCLUDES = (
    ".artalized/",
    # Running an installed script writes its caches beside it, outside the declared runtime paths.
    "__pycache__/",
    ".worktrees/",
    ".config/",
    ".local/",
)
_POLL_INTERVAL_SECONDS = 0.2
_DEFAULT_TIMEOUT_SECONDS = 600
#: The pipeline's own siblings a workspace-local copy needs to start the way the original does:
#: its configuration-file defaults, offered context, session record and exercises.
_PIPELINE_SIBLING_SUFFIXES = (".config.json", ".context.md", ".sessions.json", EXERCISES_SUFFIX)
_REVIEW_CONTENT_BLOCK_TYPE = "review"

_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    response TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    run_id TEXT,
    node_run_id TEXT,
    node_label TEXT,
    turn_index INTEGER NOT NULL DEFAULT 0,
    content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0,
    recommended TEXT,
    recommended_reason TEXT
);
"""

_USAGE_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
    "reported_cost",
    "served_model",
)


@dataclass
class ExerciseReport:
    """The outcome of running one exercise."""

    exercise: str
    pipeline_id: str
    run_status: str | None
    run_id: str | None
    nodes_ran: list[str]
    nodes_skipped: list[str]
    branch: str | None
    branch_ok: bool
    branch_detail: str
    checks: list[CheckResult]
    workspace: str
    db_path: str
    node_outputs: dict[str, str] = field(default_factory=dict)
    node_usage: dict[str, dict[str, Any]] = field(default_factory=dict)
    gh_calls: list[dict[str, Any]] = field(default_factory=list)
    engine_diagnostics: str = ""
    baseline: str | None = None
    branch_taken: str | None = None
    terminals: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return self.branch_ok and all(result.passed for result in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "exercise": self.exercise,
            "pipeline_id": self.pipeline_id,
            "passed": self.passed,
            "run_status": self.run_status,
            "run_id": self.run_id,
            "nodes_ran": self.nodes_ran,
            "nodes_skipped": self.nodes_skipped,
            "branch": self.branch,
            "branch_ok": self.branch_ok,
            "branch_detail": self.branch_detail,
            "checks": [
                {"check": r.check, "passed": r.passed, "detail": r.detail} for r in self.checks
            ],
            "workspace": self.workspace,
            "db_path": self.db_path,
            "node_outputs": self.node_outputs,
            "node_usage": self.node_usage,
            "gh_calls": self.gh_calls,
            "engine_diagnostics": self.engine_diagnostics,
            "baseline": self.baseline,
            "branch_taken": self.branch_taken,
            "terminals": self.terminals,
        }


def select_exercise(pipeline_path: Path, pipeline_id: str, name: str) -> Exercise:
    """Return the named exercise or raise ``ExerciseError`` listing the declared names."""
    exercise_set = load_exercises(pipeline_path, pipeline_id)
    if name not in exercise_set.exercises:
        declared = sorted(exercise_set.exercises) or ["<none>"]
        raise ExerciseError(
            f"pipeline '{pipeline_id}' declares no exercise '{name}' (declared: {declared})"
        )
    return exercise_set.exercises[name]


def _prepare_workspace(
    exercise: Exercise, caller_workspace: Path, pipeline_path: Path, scratch: Path
) -> tuple[Path, Path]:
    """Materialize the snapshot, then give it the caller's pack content and the pipeline.

    Returns the scratch repo and the pipeline file inside it. A pipeline that
    already lives under the caller's ``.artalized/`` (a deployed pack's, say)
    runs from its copy there, and one in the platform's own pack source runs
    in place, so both keep resolving their pack's bindings and contracts. A
    file outside any pack that is run under a declared ``--pack`` identity (an
    improver scratch variant) also runs in place, never copied into a pack
    layer; any other pipeline is copied into ``.artalized/pipelines/`` beside
    its exercises sibling.
    """
    if exercise.recipe is not None:
        repo = materialize_snapshot(exercise, scratch)
    else:
        repo = _clone_snapshot_path(exercise, scratch)
    _install_workspace_content(caller_workspace, repo)
    _install_runtime_content_in_linked_worktrees(caller_workspace, repo)
    _relocate_origin(scratch, repo)
    installed = _installed_pipeline_copy(caller_workspace, pipeline_path, repo)
    if installed is not None:
        return repo, installed
    if pack_of_pipeline_path(caller_workspace, pipeline_path) is not None:
        return repo, pipeline_path
    pipelines_dir = default_config_root(repo) / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    for file in pipeline_sibling_files(pipeline_path):
        shutil.copy2(file, pipelines_dir / file.name)
    return repo, pipelines_dir / pipeline_path.name


def pipeline_sibling_files(pipeline_path: Path) -> list[Path]:
    """The pipeline file and the files beside it that belong to it."""
    siblings = (
        pipeline_path.parent / f"{pipeline_path.stem}{suffix}"
        for suffix in _PIPELINE_SIBLING_SUFFIXES
    )
    return [pipeline_path, *(sibling for sibling in siblings if sibling.is_file())]


def _installed_pipeline_copy(
    caller_workspace: Path, pipeline_path: Path, repo: Path
) -> Path | None:
    """The scratch repo's copy of a pipeline that sits under the caller's ``.artalized/``."""
    caller_artalized = config_root(caller_workspace).resolve()
    try:
        relative = pipeline_path.resolve().relative_to(caller_artalized)
    except ValueError:
        return None
    candidate = default_config_root(repo) / relative
    if relative.parts[0] == _IMPROVER_SCRATCH_DIR or not candidate.is_file():
        return None
    return candidate


def _relocate_origin(scratch: Path, repo: Path) -> None:
    """Move the bare origin inside the workspace so sandboxed nodes can reach it.

    A sandboxed node sees only the workspace tree; an origin left beside the
    working repo would be invisible to it. ``.git/exercise/`` is inside that
    tree yet never tracked.
    """
    origin = scratch / "origin.git"
    if not origin.is_dir():
        return
    exercise_dir = repo / ".git" / "exercise"
    exercise_dir.mkdir(parents=True, exist_ok=True)
    relocated = exercise_dir / "origin.git"
    shutil.move(str(origin), str(relocated))
    subprocess.run(
        ["git", "remote", "set-url", "origin", str(relocated)],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    )


def _record_baseline(scratch: Path, repo: Path) -> Path:
    """Keep a git-only copy of the prepared repo, and its origin, as they were before the run.

    A caller that diffs a run's effects (commits, refs, pushes) needs the
    state the run started from; the run mutates both the working repo and its
    in-tree bare origin, so the copy is taken before the engine starts.
    """
    baseline = scratch / "baseline"
    shutil.copytree(repo / ".git", baseline / ".git", symlinks=True)
    relocated_origin = baseline / ".git" / "exercise" / "origin.git"
    if relocated_origin.is_dir():
        subprocess.run(
            ["git", "remote", "set-url", "origin", str(relocated_origin)],
            cwd=baseline,
            capture_output=True,
            text=True,
            check=True,
        )
    return baseline


def snapshot_origin_path(snapshot: Path) -> Path:
    """The directory the ``origin`` of a snapshot repository names."""
    validate_snapshot_repo(snapshot)
    origin_url = subprocess.run(
        ["git", "config", "--get", "remote.origin.url"],
        cwd=snapshot,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    origin_path = Path(origin_url)
    if not origin_path.is_absolute():
        origin_path = (snapshot / origin_path).resolve()
    return origin_path


def _clone_snapshot_path(exercise: Exercise, scratch: Path) -> Path:
    """Clone an existing snapshot repo with its origin repointed at a throwaway bare copy."""
    snapshot = exercise.snapshot_path
    if snapshot is None:
        raise ExerciseError(f"exercise '{exercise.name}' declares no snapshot")
    origin_path = snapshot_origin_path(snapshot)
    fresh_origin = scratch / "origin.git"
    shutil.copytree(origin_path, fresh_origin)
    repo = scratch / "repo"
    subprocess.run(
        ["git", "clone", "--quiet", str(snapshot), str(repo)],
        capture_output=True,
        text=True,
        check=True,
    )
    subprocess.run(
        ["git", "remote", "set-url", "origin", str(fresh_origin)],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    )
    return repo


def _install_workspace_content(
    caller_workspace: Path, repo: Path, exclude_from_status: bool = True
) -> None:
    """Copy the caller's ``.artalized/`` pack and binding content, and its deployed framework content, into the scratch repo."""
    caller_artalized = config_root(caller_workspace)
    target = default_config_root(repo)
    if target.exists():
        shutil.rmtree(target)
    if caller_artalized.is_dir():
        shutil.copytree(caller_artalized, target, ignore=shutil.ignore_patterns("improver"))
    else:
        target.mkdir(parents=True)
    for directory in _repository_owned_directories(caller_workspace):
        shutil.copytree(directory, target / directory.name, dirs_exist_ok=True)
    for pattern in _generator_runtime_paths(caller_workspace):
        _copy_runtime_content(caller_workspace, repo, pattern)
    if exclude_from_status:
        _exclude_installed_content(repo, _generator_runtime_paths(caller_workspace))


def _repository_owned_directories(caller_workspace: Path) -> list[Path]:
    """The pipelines a repository holds itself beside an external config root, and what they bring."""
    in_repository = default_config_root(caller_workspace)
    if not is_external(caller_workspace, config_root(caller_workspace)):
        return []
    directories = (in_repository / name for name in _REPOSITORY_OWNED_DIRECTORIES)
    return [directory for directory in directories if directory.is_dir()]


def caller_content_paths(caller_workspace: Path) -> list[Path]:
    """Everything inside the caller's workspace that an exercise run copies into its scratch repo."""
    in_repository = default_config_root(caller_workspace)
    if is_external(caller_workspace, config_root(caller_workspace)):
        paths = _repository_owned_directories(caller_workspace)
    elif in_repository.is_dir():
        paths = [entry for entry in in_repository.iterdir() if entry.name != _IMPROVER_SCRATCH_DIR]
    else:
        paths = []
    for pattern in _generator_runtime_paths(caller_workspace):
        paths += sorted(caller_workspace.glob(pattern))
    return paths


def _install_runtime_content_in_linked_worktrees(caller_workspace: Path, repo: Path) -> None:
    """Give the linked worktrees of a scratch repository the generating extensions' runtime content too.

    The content is not tracked, so a worktree of the recipe is checked out without it, and the engine
    refuses a node of a generated pack that works in a directory without its runtime files. Only for a
    repository the exercise owns: a replay can run in a linked worktree of the user's repository, whose
    other worktrees are not the run's to write. A file the worktree's branch holds stays as it is.
    """
    patterns = _generator_runtime_paths(caller_workspace)
    if not patterns:
        return
    for worktree in linked_worktrees_of(repo / ".git"):
        for pattern in patterns:
            _copy_runtime_content(caller_workspace, worktree, pattern, keep_existing=True)


def _generator_runtime_paths(workspace: Path) -> tuple[str, ...]:
    """The workspace-relative paths the workspace's declared generating extensions read at run time.

    Each extension declares, in its manifest `generator` block, the input and runtime paths its
    generated pipelines need; a workspace that declares no generating extension has none.
    """
    try:
        owners = generating_extensions(workspace)
    except GeneratorDeclarationError:
        return ()
    patterns: list[str] = []
    for owner in owners.values():
        for pattern in (*owner.declaration.input_paths, *owner.declaration.runtime_paths):
            if pattern not in patterns:
                patterns.append(pattern)
    return tuple(patterns)


def _copy_runtime_content(
    caller_workspace: Path, repo: Path, pattern: str, keep_existing: bool = False
) -> None:
    """Copy every file or directory of the caller's workspace the glob *pattern* matches into *repo*."""
    for source in sorted(caller_workspace.glob(pattern)):
        relative = source.relative_to(caller_workspace)
        if keep_existing and (repo / relative).exists():
            continue
        if source.is_dir():
            shutil.copytree(source, repo / relative, dirs_exist_ok=True)
        elif source.is_file():
            (repo / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, repo / relative)


def _exclude_installed_content(repo: Path, runtime_paths: Sequence[str] = ()) -> None:
    """Keep the installed content, and the engine's and worktrees' own files, out of ``git status``.

    A workspace gitignores the content its generating extensions read at run time, so a script that
    insists on a clean working tree sees the same tree here that it would in
    one. The exclusion is local to the scratch repository's ``.git``.
    """
    exclude_path = repo / ".git" / "info" / "exclude"
    exclude_path.parent.mkdir(parents=True, exist_ok=True)
    existing = exclude_path.read_text(encoding="utf-8") if exclude_path.is_file() else ""
    candidates = (*_INSTALLED_CONTENT_EXCLUDES, *(f"/{path}" for path in runtime_paths))
    wanted = [line for line in candidates if line not in existing.splitlines()]
    if wanted:
        exclude_path.write_text(existing + "\n".join(wanted) + "\n", encoding="utf-8")


def write_gh_stub(scratch: Path, repo: Path, exercise: Exercise, origin: str) -> Path:
    """Write the canned ``gh`` stub into ``<scratch>/bin`` and return that directory.

    The call log lives inside the workspace (``.git/exercise/``) because a
    sandboxed node can write nowhere else.
    """
    return write_gh_stub_for_responses(scratch, repo, exercise.gh_responses, origin)


def write_gh_stub_for_responses(
    scratch: Path,
    repo: Path,
    gh_responses: Sequence[Any],
    origin: str,
    call_log: Path | None = None,
    *,
    strict: bool = False,
    merge_recorded_prs: bool = False,
    pr_constants: Mapping[str, Any] | None = None,
) -> Path:
    """Write the ``gh`` stub answering *gh_responses* into ``<scratch>/bin``; return that directory.

    The call log defaults to ``.git/exercise/`` inside *repo*; a caller whose
    repo has a ``.git`` file (a linked worktree) passes its own *call_log*.

    Beyond the canned *gh_responses* the stub follows the pull requests a run
    creates: ``pr create`` records one, and ``pr list``, ``pr view`` and the
    REST pull endpoints answer from the record, which ``pr ready``, ``pr edit``,
    ``pr close``, ``pr merge`` and a base ``PATCH`` keep current. A command no
    response and no handler answers is recorded (``read_unanswered_gh_commands``)
    and, with *strict*, fails with a message naming it. *merge_recorded_prs* makes
    ``pr merge`` merge the recorded head into its base on the local origin, so a
    run that merges the pull request it opened lands it as the hosting service would.
    A label, a title, a body, a base, a draft state, a comment and a merge a run writes read
    back as written, everywhere the stub shows them; the fields no run writes are the declared
    *pr_constants* (default :data:`GH_STUB_PR_CONSTANTS`), and with *strict* a pull request field
    that is neither recorded nor declared is refused by name.
    """
    bin_dir = scratch / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    log_path = call_log if call_log is not None else gh_calls_path(repo)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.touch()
    source = (
        _GH_STUB_TEMPLATE.replace("__PYTHON__", sys.executable)
        .replace("__LOG_PATH__", repr(str(log_path)))
        .replace("__RESPONSES__", repr(json.dumps(list(gh_responses))))
        .replace("__ORIGIN__", repr(origin))
        .replace("__STRICT__", repr(strict))
        .replace("__MERGE_RECORDED__", repr(merge_recorded_prs))
        .replace(
            "__PR_CONSTANTS__",
            repr(json.dumps(dict(GH_STUB_PR_CONSTANTS if pr_constants is None else pr_constants))),
        )
    )
    stub = bin_dir / "gh"
    stub.write_text(source, encoding="utf-8")
    stub.chmod(0o755)
    return bin_dir


def gh_calls_path(repo: Path) -> Path:
    return repo / ".git" / "exercise" / _GH_CALLS_FILE


def read_unanswered_gh_commands(repo: Path, call_log: Path | None = None) -> list[str]:
    """Return the ``gh`` commands the stub had no answer for, in call order, each as ``gh <argv>``."""
    log_path = call_log if call_log is not None else gh_calls_path(repo)
    unanswered_path = log_path.with_name(log_path.name + _GH_UNANSWERED_SUFFIX)
    if not unanswered_path.is_file():
        return []
    return [
        "gh " + " ".join(json.loads(line)["argv"])
        for line in unanswered_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def read_gh_calls(repo: Path) -> list[dict[str, Any]]:
    log_path = gh_calls_path(repo)
    if not log_path.is_file():
        return []
    return [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _origin_url(repo: Path) -> str:
    result = subprocess.run(
        ["git", "config", "--get", "remote.origin.url"],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    return result.stdout.strip()


def _write_shell_home(scratch: Path, stub_bin: Path) -> Path:
    """Write a scratch home whose ``.bashrc`` puts the ``gh`` stub first on PATH.

    A tool that runs ``gh`` through an interactive shell (``bash -i``, so a
    shell-function wrapper resolves) re-reads ``~/.bashrc``, which can reorder
    PATH and shadow the stub with the operator's real ``gh``. A scratch home
    whose rc file re-asserts the stub directory keeps every ``gh`` call on the
    stub.
    """
    home = scratch / "home"
    home.mkdir(parents=True, exist_ok=True)
    (home / ".bashrc").write_text(f'export PATH="{stub_bin}:$PATH"\n', encoding="utf-8")
    return home


def _grant_operator_generated_executables(
    db_path: Path, repo: Path, environment: Mapping[str, str]
) -> None:
    """Grant each generating extension's declared executables when the operator opted in.

    A node outside the platform allowlist runs only for a pack holding an exact grant, and
    the operator cannot reach an exercise's scratch database to record one. The opt-in
    covers the packs the exercised workspace declares: each extension and the pack it generates.
    """
    opted_in = (
        environment.get(EXERCISE_GENERATED_EXECUTABLES_ENV_VAR, "").strip().lower()
        == EXERCISE_GENERATED_EXECUTABLES_GRANTED
    )
    owners = generating_extensions(repo).values() if opted_in else ()
    for owner in owners:
        if owner.declaration.executables:
            for pack in (owner.declaration.pack, owner.extension):
                grant_capability(db_path, pack, GENERATED_EXECUTABLES_CAPABILITY)


def _grant_operator_capabilities(db_path: Path, environment: Mapping[str, str]) -> None:
    """Grant the OAuth-session capability when the operator opted in through the environment.

    An agent node receives the host login only when its pack holds the grant, and the operator
    cannot record one in the scratch state database an exercise run owns. An explicit
    ``ARTALIZED_SANDBOX_OAUTH_SESSION=granted`` stands for that grant here; the setting's
    default does not, so an exercise never uses the host's ``claude`` login unasked.
    """
    opted_in = (
        environment.get(SANDBOX_OAUTH_SESSION_ENV_VAR, "").strip().lower()
        == SANDBOX_OAUTH_SESSION_GRANTED
    )
    if opted_in:
        grant_unqualified_capability(db_path, OAUTH_SESSION_CAPABILITY)


REAL_HOME_ENV_VAR = "ARTALIZED_EXERCISE_REAL_HOME"


def _operator_home(environment: Mapping[str, str]) -> Path:
    """The operator's real home directory, never inferred from ``$HOME``.

    ``$HOME`` is whatever the launching process set: under a pipeline script node it is the
    caller workspace root, and resolving tool caches from it writes them into the caller's
    repository. The account database names the real home. ``ARTALIZED_EXERCISE_REAL_HOME``
    overrides it (for a hermetic test or an operator whose account home is not the working
    one); with no account entry the lookup falls back to ``$HOME``.
    """
    override = environment.get(REAL_HOME_ENV_VAR)
    if override:
        return Path(override)
    try:
        return Path(pwd.getpwuid(os.getuid()).pw_dir)
    except KeyError:
        return Path(environment.get("HOME", str(Path.home())))


def _run_environment(stub_bin: Path, scratch: Path) -> dict[str, str]:
    """Engine env: stub ``gh`` first on PATH and every non-file git transport refused.

    The run's ``HOME`` is the scratch home (see :func:`_write_shell_home`); git
    configuration, caches and tool data keep resolving from the operator's real home through
    explicit variables, so git identity, user-scope settings and package caches are unchanged.
    The real home comes from the account database, not ``$HOME`` (see :func:`_operator_home`):
    ``$HOME`` may be the caller workspace, and a cache resolved from it would dirty that workspace.
    The engine resolves the host ``claude`` login from ``CLAUDE_CONFIG_DIR`` (else ``~/.claude``),
    and ``HOME`` is the scratch home, so the real config directory is named explicitly too.
    An exported shell function of the operator (``BASH_FUNC_gh%%``, a ``gh`` wrapper their shell defines)
    is dropped: a bash child would resolve ``gh`` to the function and reach the real service past the
    stub, however first the stub is on ``PATH``.
    """
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(_EXPORTED_SHELL_FUNCTION_PREFIX)
    }
    real_home = _operator_home(environment)
    real_gitconfig = real_home / ".gitconfig"
    if real_gitconfig.is_file():
        environment.setdefault("GIT_CONFIG_GLOBAL", str(real_gitconfig))
    for variable, relative in (
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_CACHE_HOME", ".cache"),
        ("XDG_DATA_HOME", ".local/share"),
    ):
        environment.setdefault(variable, str(real_home / relative))
    real_claude_config = real_home / ".claude"
    if real_claude_config.is_dir():
        environment.setdefault("CLAUDE_CONFIG_DIR", str(real_claude_config))
    environment["HOME"] = str(_write_shell_home(scratch, stub_bin))
    environment["PATH"] = f"{stub_bin}{os.pathsep}{environment.get('PATH', os.defpath)}"
    environment.update(_GIT_TRANSPORT_GUARD)
    return environment


def isolated_state_db(repo: Path) -> Path:
    """Return the isolated identity database path inside *repo*, with its HITL table created."""
    db_path = default_config_root(repo) / "exercise-state.db"
    _ensure_hitl_schema(db_path)
    return db_path


@dataclass(frozen=True)
class IsolatedRun:
    """What a scratch repo needs so a run in it can touch nothing outside it."""

    db_path: Path
    environment: dict[str, str]
    stub_bin: Path


def prepare_isolated_run(
    caller_workspace: Path,
    repo: Path,
    scratch: Path,
    gh_responses: Sequence[Any] = (),
    exclude_from_status: bool = True,
    call_log: Path | None = None,
) -> IsolatedRun:
    """Give *repo* the caller's installed content, an isolated database and a stubbed ``gh``.

    The mechanics every isolated run shares (an exercise run, a node replay):
    the caller's ``.artalized/`` and deployed framework content are copied in,
    the identity database lives inside the scratch repo, and the returned
    environment puts the ``gh`` stub first on PATH and refuses every non-file
    git transport. ``exclude_from_status=False`` skips the ``.git/info/exclude``
    edit, which a linked worktree shares with the real repository; such a
    caller also passes a ``call_log`` outside ``.git``.
    """
    _install_workspace_content(caller_workspace, repo, exclude_from_status)
    db_path = isolated_state_db(repo)
    stub_bin = write_gh_stub_for_responses(scratch, repo, gh_responses, _origin_url(repo), call_log)
    return IsolatedRun(db_path, _run_environment(stub_bin, scratch), stub_bin)


def clone_workspace_isolated(source_repo: Path, scratch: Path) -> Path:
    """Clone *source_repo* into ``<scratch>/repo`` with a throwaway origin inside the clone.

    Nothing the clone does (a commit, a push to ``origin``) reaches the source
    repository: ``origin`` is a bare copy kept under the clone's own ``.git``.
    """
    origin = scratch / "origin.git"
    repo = scratch / "repo"
    for command in (
        ["git", "clone", "--quiet", "--bare", "--no-hardlinks", str(source_repo), str(origin)],
        ["git", "clone", "--quiet", "--no-hardlinks", str(origin), str(repo)],
    ):
        subprocess.run(command, capture_output=True, text=True, check=True)
    _relocate_origin(scratch, repo)
    return repo


def _ensure_hitl_schema(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(db_path))
    try:
        connection.execute(_HITL_ITEMS_SCHEMA)
        connection.commit()
    finally:
        connection.close()


def _answer_for(item: dict[str, Any], exercise: Exercise) -> str:
    """Return the scripted answer to a prompt; an unmatched prompt is answered "yes" unless the run is strict.

    A match is a case-insensitive substring: an agent words the same question with a capital or without
    from one run to the next ("Approve it, or tell me what to change?" against "approve it, or ...").

    A strict run raises :class:`UnscriptedPromptError` for a prompt no answer matches and for a prompt the
    engine asks again after refusing the answer, because answering either again can only loop.
    """
    content = item.get("content", "")
    if exercise.strict_answers and DIALOG_INVALID_ANSWER_MARKER in content:
        raise UnscriptedPromptError(content, "re-asked")
    folded_content = content.casefold()
    for entry in exercise.answers:
        if entry["match"].casefold() in folded_content:
            return entry["response"]
    if exercise.strict_answers:
        raise UnscriptedPromptError(content, "unmatched")
    return "yes"


def _is_review_item(item: dict[str, Any]) -> bool:
    blocks = item.get("content_blocks")
    if not blocks:
        return False
    try:
        parsed = json.loads(blocks)
    except (json.JSONDecodeError, ValueError):
        return False
    return isinstance(parsed, list) and any(
        isinstance(block, dict) and block.get("type") == _REVIEW_CONTENT_BLOCK_TYPE
        for block in parsed
    )


def _drain_hitl_items(db_path: Path, exercise: Exercise) -> None:
    """Resolve every currently pending HITL item exactly once."""
    connection = sqlite3.connect(str(db_path))
    connection.row_factory = sqlite3.Row
    try:
        pending = [
            dict(row)
            for row in connection.execute(
                "SELECT * FROM hitl_items WHERE status = 'pending' ORDER BY created_at"
            ).fetchall()
        ]
        for item in pending:
            response = (
                json.dumps({"decision": "approved", "feedback": None})
                if _is_review_item(item)
                else _answer_for(item, exercise)
            )
            connection.execute(
                "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? "
                "WHERE id = ?",
                (response, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), item["id"]),
            )
        connection.commit()
    finally:
        connection.close()


def build_engine_command(
    pipeline_in_workspace: Path,
    repo: Path,
    db_path: Path,
    run_id: str,
    binding_profile: str | None,
    trigger_inputs: dict[str, Any],
    config_overrides: dict[str, str] | None = None,
    exec_cwd: Path | None = None,
    pack: str | None = None,
    pack_pipeline_id: str | None = None,
) -> list[str]:
    """The ``artalized-engine run --run-id`` worker invocation for one exercise run.

    ``run_id`` names the run row the launcher created beforehand; the worker never
    creates one itself. ``pack`` is forwarded as ``--pack`` so the worker process
    runs the pipeline file under that pack's identity too.
    """
    extra_args: list[str] = []
    if pack:
        extra_args += ["--pack", pack]
        if pack_pipeline_id:
            extra_args += ["--pack-pipeline-id", pack_pipeline_id]
    if binding_profile:
        extra_args += ["--binding-profile", binding_profile]
    for input_name, value in trigger_inputs.items():
        extra_args += ["--input", f"{input_name}={value}"]
    for setting, value in (config_overrides or {}).items():
        extra_args += ["--config", f"{setting}={value}"]
    if exec_cwd is not None:
        extra_args += ["--exec-cwd", str(exec_cwd)]
    return build_worker_command(run_id, pipeline_in_workspace, repo, db_path, extra_args)


def _execute_run(
    command: list[str],
    repo: Path,
    db_path: Path,
    run_id: str,
    exercise: Exercise,
    environment: dict[str, str] | None = None,
    timeout_seconds: int = _DEFAULT_TIMEOUT_SECONDS,
) -> str:
    """Run the engine worker to completion, answering HITL pauses; return its stderr diagnostics.

    The worker never stamps a run it did not create, so once it exits this records the
    run's terminal status from the worker's exit code.

    The engine's output goes to files, never pipes: a run that prints more than a
    pipe buffer holds (script nodes forward whole tool logs) would otherwise block
    in its own write while this loop waits for it to exit.
    """
    output_dir = db_path.parent / "exercise-output"
    output_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = output_dir / "engine.stdout"
    stderr_path = output_dir / "engine.stderr"
    with (
        stdout_path.open("w", encoding="utf-8") as stdout_file,
        stderr_path.open("w", encoding="utf-8") as stderr_file,
    ):
        process = subprocess.Popen(
            command,
            cwd=repo,
            stdout=stdout_file,
            stderr=stderr_file,
            text=True,
            env=environment,
        )
        deadline = time.monotonic() + timeout_seconds
        try:
            while process.poll() is None:
                try:
                    _drain_hitl_items(db_path, exercise)
                except UnscriptedPromptError as unscripted:
                    process.kill()
                    process.wait()
                    finish_test_run(db_path, run_id, unscripted)
                    raise
                if time.monotonic() > deadline:
                    process.kill()
                    raise ExerciseError(f"exercise '{exercise.name}' exceeded {timeout_seconds}s")
                time.sleep(_POLL_INTERVAL_SECONDS)
        finally:
            process.wait()
    diagnostics = _engine_diagnostics(stderr_path.read_text(encoding="utf-8", errors="replace"))
    worker_failure = (
        RuntimeError(diagnostics or f"engine worker exited {process.returncode}")
        if process.returncode
        else None
    )
    finish_test_run(db_path, run_id, worker_failure)
    return diagnostics


def _engine_diagnostics(engine_stderr: str | None) -> str:
    """The engine's stderr without per-node binding chatter, so a failed start is legible."""
    lines = [
        line
        for line in (engine_stderr or "").splitlines()
        if line.strip() and not line.startswith("binding:")
    ]
    return "\n".join(lines[-20:])


def _read_run(
    db_path: Path, pipeline_id: str
) -> tuple[str | None, str | None, list[dict[str, Any]]]:
    connection = sqlite3.connect(str(db_path))
    connection.row_factory = sqlite3.Row
    try:
        run_row = connection.execute(
            "SELECT id, status FROM runs WHERE pipeline_id = ? ORDER BY rowid DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()
        node_rows: list[dict[str, Any]] = []
        if run_row is not None:
            node_rows = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM node_runs WHERE run_id = ? ORDER BY rowid", (run_row["id"],)
                ).fetchall()
            ]
    except sqlite3.Error:
        return None, None, []
    finally:
        connection.close()
    run_id = run_row["id"] if run_row else None
    status = run_row["status"] if run_row else None
    return run_id, status, node_rows


def _node_key(row: dict[str, Any]) -> str:
    return row.get("short_id") or row["node_id"]


EXECUTIONS_KEY = "executions"
SKIPPED_KEY = "skipped"
_SUMMED_USAGE_COLUMNS = tuple(column for column in _USAGE_COLUMNS if column != "served_model")


def node_usage_by_key(node_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Return the measured usage per node key, summing every execution of a node that ran more than once.

    A node that executes repeatedly in one run (a watchdog repair, a retried node) has one ledger row per
    execution. Each figure is the sum over the executions, ``None`` only when no execution recorded it, so an
    unmeasured node never becomes an estimated zero. ``served_model`` keeps the latest recorded value and
    ``executions`` counts the ledger rows of the executions that ran: a ``skipped`` row is no execution, so it
    is counted apart under ``skipped`` and a node the run only skipped reads zero executions.
    """
    usage: dict[str, dict[str, Any]] = {}
    for row in node_rows:
        entry = usage.setdefault(
            _node_key(row), {**dict.fromkeys(_USAGE_COLUMNS), EXECUTIONS_KEY: 0, SKIPPED_KEY: 0}
        )
        if row.get("status") == "skipped":
            entry[SKIPPED_KEY] += 1
            continue
        entry[EXECUTIONS_KEY] += 1
        for column in _SUMMED_USAGE_COLUMNS:
            if row.get(column) is not None:
                entry[column] = (entry[column] or 0) + row[column]
        if row.get("served_model") is not None:
            entry["served_model"] = row["served_model"]
    return usage


def _agent_node_ids_of(pipeline_file: Path) -> set[str]:
    """Return the ids of the agent nodes a pipeline file declares."""
    document = yaml.safe_load(pipeline_file.read_text(encoding="utf-8")) or {}
    nodes = (document.get("pipeline") or {}).get("nodes") or {}
    return {node_id for node_id, node in nodes.items() if (node or {}).get("type") == "agent"}


def agent_nodes_ran(connection: sqlite3.Connection, run_id: str, pipelines_dir: Path) -> list[str]:
    """Return the agent node ids that ran in a run and in every child run beneath it.

    A node ran when its node run is completed or failed. A run's agent nodes are those its
    pipeline declares as ``type: agent``; each pipeline is read from ``pipelines_dir``.
    A pipeline whose file cannot be found makes the check undecidable, so it raises.
    """
    connection.row_factory = sqlite3.Row
    agent_ids_by_pipeline: dict[str, set[str]] = {}
    ran: set[str] = set()
    pending = [run_id]
    while pending:
        current = pending.pop()
        pipeline_id = connection.execute(
            "SELECT pipeline_id FROM runs WHERE id = ?", (current,)
        ).fetchone()["pipeline_id"]
        if pipeline_id not in agent_ids_by_pipeline:
            pipeline_file = pipelines_dir / f"{pipeline_id}.yaml"
            if not pipeline_file.is_file():
                raise ExerciseError(
                    f"agent_nodes_ran: no pipeline file for run pipeline {pipeline_id!r} "
                    f"under {pipelines_dir}"
                )
            agent_ids_by_pipeline[pipeline_id] = _agent_node_ids_of(pipeline_file)
        rows = connection.execute("SELECT * FROM node_runs WHERE run_id = ?", (current,)).fetchall()
        # A nested pipeline's nodes are recorded under the caller's run id with their own
        # `node_type`, so the ledger names them as agents; a ledger without that column falls
        # back to the pipeline file's declared agent nodes.
        ran |= {
            _node_key(dict(row))
            for row in rows
            if row["status"] in ("completed", "failed")
            and (
                row["node_type"] == "agent"
                if "node_type" in row.keys()
                else _node_key(dict(row)) in agent_ids_by_pipeline[pipeline_id]
            )
        }
        pending += [
            child["id"]
            for child in connection.execute(
                "SELECT id FROM runs WHERE parent_run_id = ?", (current,)
            ).fetchall()
        ]
    return sorted(ran)


def _assert_branch(
    exercise: Exercise,
    workspace_root: Path,
    pipeline_path: Path,
    binding_profile: str | None,
    completed_ids: set[str],
    config: Any,
) -> tuple[bool, str, str | None, list[str]]:
    """Compare the reached terminals with the declared branch's prediction.

    Returns ``(ok, detail, branch_taken, terminals)`` where ``branch_taken`` is
    the enumerated path whose terminals equal the reached ones, or ``None``.
    """
    enumeration = enumerate_paths(workspace_root, pipeline_path, binding_profile)
    actual_terminals = terminal_from_completed(config, completed_ids)
    branch_taken = next(
        (p.path_id for p in enumeration.paths if p.expected_terminals == actual_terminals), None
    )
    terminals = list(actual_terminals)
    if exercise.branch is None:
        return True, "no branch declared", branch_taken, terminals
    declared = next((p for p in enumeration.paths if p.path_id == exercise.branch), None)
    if declared is None:
        known = [p.path_id for p in enumeration.paths]
        detail = f"declared branch '{exercise.branch}' is not an enumerated path ({known})"
        return False, detail, branch_taken, terminals
    if actual_terminals == declared.expected_terminals:
        return True, f"branch '{exercise.branch}' taken", branch_taken, terminals
    detail = (
        f"branch mismatch: declared '{exercise.branch}' "
        f"(terminals {list(declared.expected_terminals)}), actual "
        f"'{branch_taken or 'unknown'}' (terminals {terminals})"
    )
    return False, detail, branch_taken, terminals


def _declared_pipeline_id(pipeline_path: Path) -> str:
    """The ``pipeline.id`` a pipeline file declares, read without validating the pipeline."""
    document = yaml.safe_load(pipeline_path.read_text(encoding="utf-8")) or {}
    pipeline = document.get("pipeline") if isinstance(document, dict) else None
    declared = pipeline.get("id") if isinstance(pipeline, dict) else None
    return str(declared) if declared else pipeline_path.stem


def _effective_binding_profile(requested: str | None, exercise: Exercise) -> str | None:
    """The caller's profile, else the exercise's own, else ``None`` (the pipeline's declared one)."""
    return requested if requested is not None else exercise.binding_profile


def command_preparation(
    command: str, environment: Mapping[str, str] | None = None
) -> Callable[[Path], None]:
    """A ``prepare`` callback that runs ``command`` once with the scratch repo as its last argument.

    ``command`` is split shell-style, so it may carry fixed arguments before the
    repo path (``tool.py prepare-fixture --wheel x.whl``). The process runs with
    the scratch repo as its working directory and ``environment`` added to the
    engine's own. A non-zero exit raises :class:`ExerciseError` naming the
    command and carrying its combined output, so a caller sees why the fixture
    was not prepared instead of a run on a half-prepared workspace.
    """
    argv = shlex.split(command)
    if not argv:
        raise ExerciseError("a preparation command must not be empty")

    def _prepare(repo: Path) -> None:
        completed = subprocess.run(
            [*argv, str(repo)],
            cwd=repo,
            env={**os.environ, **(environment or {})},
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode != 0:
            output = (completed.stdout + completed.stderr).strip()
            raise ExerciseError(
                f"preparation '{command}' failed with exit code {completed.returncode}: {output}"
            )

    return _prepare


def disable_commit_signing(repo: Path) -> None:
    """Let the run commit unsigned, although the operator's own git configuration signs.

    The setting is the scratch repository's own, so it beats the global one and its linked
    worktrees share it.
    """
    subprocess.run(
        ["git", "-C", str(repo), "config", "commit.gpgsign", "false"],
        check=True,
        capture_output=True,
        text=True,
    )


def chain_preparations(
    preparations: Sequence[Callable[[Path], None]],
) -> Callable[[Path], None] | None:
    """Fold several ``prepare`` callbacks into one that runs them in order; ``None`` when empty."""
    if not preparations:
        return None

    def _prepare_all(repo: Path) -> None:
        for preparation in preparations:
            preparation(repo)

    return _prepare_all


def run_exercise(
    workspace_root: Path,
    pipeline_path: Path,
    name: str,
    binding_profile: str | None = None,
    keep_workspace: bool = False,
    scratch_root: Path | None = None,
    assert_outcomes: bool = True,
    overlays: Sequence[Path] = (),
    prepare: Callable[[Path], None] | None = None,
    timeout_seconds: int = _DEFAULT_TIMEOUT_SECONDS,
    pack: str | None = None,
    pack_pipeline_id: str | None = None,
) -> ExerciseReport:
    """Run the named exercise against ``pipeline_path`` and assert branch and checks.

    ``pack`` runs the file under that pack's identity when it sits outside the
    pack (an improver variant): startup validation, the scratch workspace, the
    branch enumeration and the worker subprocess all resolve the pack's binding
    profiles, contracts and ``$ARTALIZED_PACK_ROOT`` for it, and the file is run
    in place, never copied into a pack layer.

    ``binding_profile`` overrides the exercise's own declared profile, which
    in turn overrides the pipeline's. ``scratch_root`` relocates the scratch
    workspace (default ``<workspace>/.temp/exercises``). ``overlays`` are
    directories copied into the scratch workspace root under their own names.
    ``prepare`` is called with the scratch working repo after the snapshot,
    overlays and installed content are in place and before the baseline is
    taken, for a caller that sets the workspace up further (a deployed
    framework, say) exactly as it would for any other run in it. The exercise's
    own ``prepare`` hook (a base of record to record, mock agents to override)
    is applied after the caller's, in the same scratch repository and never in
    the caller's checkout.
    ``timeout_seconds`` bounds the engine run; a real-agent run of a
    multi-step workflow can need longer than the default. With
    ``assert_outcomes=False`` the run is reported without asserting the branch
    or checks, for callers that evaluate the run themselves.
    """
    with declared_pipeline_pack(workspace_root, pipeline_path, pack, pack_pipeline_id):
        return _run_exercise(
            workspace_root,
            pipeline_path,
            name,
            binding_profile,
            keep_workspace,
            scratch_root,
            assert_outcomes,
            overlays,
            prepare,
            timeout_seconds,
            pack,
            pack_pipeline_id,
        )


def _run_exercise(
    workspace_root: Path,
    pipeline_path: Path,
    name: str,
    binding_profile: str | None,
    keep_workspace: bool,
    scratch_root: Path | None,
    assert_outcomes: bool,
    overlays: Sequence[Path],
    prepare: Callable[[Path], None] | None,
    timeout_seconds: int,
    pack: str | None,
    pack_pipeline_id: str | None,
) -> ExerciseReport:
    """The body of :func:`run_exercise`, run with any declared pack identity in effect."""
    exercise = select_exercise(pipeline_path, _declared_pipeline_id(pipeline_path), name)
    binding_profile = _effective_binding_profile(binding_profile, exercise)
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )

    scratch_base = scratch_root or workspace_root / ".temp" / "exercises"
    scratch = scratch_base / uuid.uuid4().hex[:12]
    scratch.mkdir(parents=True, exist_ok=True)
    repo, pipeline_in_repo = _prepare_workspace(exercise, workspace_root, pipeline_path, scratch)
    for overlay in overlays:
        shutil.copytree(overlay, repo / overlay.name, dirs_exist_ok=True)
    if prepare is not None:
        prepare(repo)
    apply_preparation(exercise, repo, pack_of_pipeline_path(workspace_root, pipeline_path))
    baseline = _record_baseline(scratch, repo) if keep_workspace else None
    db_path = isolated_state_db(repo)

    # The scratch copy is another file than the one the identity was declared for, so it
    # carries the identity too: startup validation admits a pack's executables by it.
    with declared_pipeline_pack(repo, pipeline_in_repo, pack, pack_pipeline_id):
        run_id = create_test_run(
            pipeline_in_repo,
            repo,
            db_path,
            inputs={name: str(value) for name, value in exercise.trigger_inputs.items()},
            config_overrides=exercise.config,
            binding_profile=binding_profile,
        )
    if exercise.non_interactive:
        IdentityStore(db_path).mark_run_non_interactive(run_id)
    _grant_operator_capabilities(db_path, os.environ)
    _grant_operator_generated_executables(db_path, repo, os.environ)
    command = build_engine_command(
        pipeline_in_repo,
        repo,
        db_path,
        run_id,
        binding_profile,
        exercise.trigger_inputs,
        exercise.config,
        repo / exercise.exec_cwd if exercise.exec_cwd else None,
        pack,
        pack_pipeline_id,
    )
    origin_before = _origin_url(repo)
    stub_bin = write_gh_stub(scratch, repo, exercise, origin_before)
    engine_diagnostics = _execute_run(
        command,
        repo,
        db_path,
        run_id,
        exercise,
        _run_environment(stub_bin, scratch),
        timeout_seconds,
    )
    origin_after = _origin_url(repo)
    if origin_after != origin_before:
        raise ExerciseError(
            f"exercise '{name}' changed the origin remote from '{origin_before}' "
            f"to '{origin_after}'; exercises must keep the local bare origin"
        )

    recorded_run_id, run_status, node_rows = _read_run(db_path, config.id)
    ran_ids = sorted(
        {_node_key(row) for row in node_rows if row["status"] in ("completed", "failed")}
    )
    seen_ids = {_node_key(row) for row in node_rows}
    skipped_ids = sorted(
        {_node_key(row) for row in node_rows if row["status"] == "skipped"}
        | {
            node.id
            for node in config.nodes
            if node.id not in seen_ids and node.type != NodeType.START
        }
    )
    blob_root = blob_root_for(db_path)
    node_outputs = {
        _node_key(row): load_blob(blob_root, row.get("output") or "") for row in node_rows
    }
    report = ExerciseReport(
        exercise=name,
        pipeline_id=config.id,
        run_status=run_status,
        run_id=recorded_run_id,
        nodes_ran=ran_ids,
        nodes_skipped=skipped_ids,
        branch=exercise.branch,
        branch_ok=True,
        branch_detail="assertions skipped",
        checks=[],
        workspace=str(repo),
        db_path=str(db_path),
        node_outputs=node_outputs,
        gh_calls=read_gh_calls(repo),
        engine_diagnostics=engine_diagnostics,
        node_usage=node_usage_by_key(node_rows),
        baseline=str(baseline) if baseline is not None else None,
    )
    if assert_outcomes:
        report = _asserted_report(
            report, exercise, config, workspace_root, pipeline_path, binding_profile
        )
    if not keep_workspace and report.passed:
        shutil.rmtree(scratch, ignore_errors=True)
    return report


def _asserted_report(
    report: ExerciseReport,
    exercise: Exercise,
    config: PipelineConfig,
    workspace_root: Path,
    pipeline_path: Path,
    binding_profile: str | None,
) -> ExerciseReport:
    """*report* with the exercise's branch and checks evaluated against the finished run."""
    db_path = Path(report.db_path)
    _run_id, _status, node_rows = _read_run(db_path, report.pipeline_id)
    completed_ids = {_node_key(row) for row in node_rows if row["status"] == "completed"}
    run_result: dict[str, Any] = {
        "status": report.run_status,
        "node_outputs": report.node_outputs,
        "workspace": Path(report.workspace),
    }
    if report.run_id is not None and any(
        check["type"] == "agent_nodes_ran" for check in exercise.checks
    ):
        with contextlib.closing(sqlite3.connect(str(db_path))) as ledger:
            run_result["agent_nodes_ran"] = agent_nodes_ran(
                ledger, report.run_id, pipeline_path.parent
            )
    branch_ok, branch_detail, branch_taken, terminals = _assert_branch(
        exercise, workspace_root, pipeline_path, binding_profile, completed_ids, config
    )
    return replace(
        report,
        branch_ok=branch_ok,
        branch_detail=branch_detail,
        checks=evaluate_checks(exercise, run_result),
        branch_taken=branch_taken,
        terminals=terminals,
    )


def assert_finished_run(
    record: Mapping[str, Any],
    workspace_root: Path,
    pipeline_path: Path,
    binding_profile: str | None = None,
    pack: str | None = None,
    pack_pipeline_id: str | None = None,
) -> ExerciseReport:
    """Evaluate the branch and checks of a run that was made without asserting them.

    *record* is that run's report as :meth:`ExerciseReport.to_dict` wrote it. A confined step calls
    this for a run the engine made on its behalf: the checks are shell commands and stay in its sandbox.
    """
    fields = {name: value for name, value in record.items() if name not in ("passed", "checks")}
    report = ExerciseReport(**fields, checks=[])
    with declared_pipeline_pack(workspace_root, pipeline_path, pack, pack_pipeline_id):
        exercise = select_exercise(pipeline_path, report.pipeline_id, report.exercise)
        profile = _effective_binding_profile(binding_profile, exercise)
        config = validate_pipeline_startup(workspace_root, pipeline_path, binding_profile=profile)
        return _asserted_report(report, exercise, config, workspace_root, pipeline_path, profile)

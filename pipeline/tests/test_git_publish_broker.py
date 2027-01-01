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

"""The out-of-sandbox git publish broker (REQ-SECURITY-012 AC-002 and AC-003).

The client is a real ``git`` process routed through the real remote helper to a
real broker, and the host side reaches a local bare repository through a fake
``ssh`` script that only answers to one host alias. No sandbox is involved here;
``test_git_publish_sandbox.py`` proves the same flow with the sandbox enforced.
"""

import os
import stat
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.git_broker_conveyance import (
    HELPER_COMMAND_NAME,
    brokered_conveyance,
    refusing_conveyance,
)
from artalized_pipeline.git_publish_broker import (
    GitPublishBroker,
    UnsupportedOriginError,
    host_command,
    parse_origin_url,
    redact_origin,
)

HOST_ALIAS = "work-alias"
BRANCH = "REQ-A-001-feature"


def _git(directory: Path, *arguments: str, check: bool = True, env: dict | None = None):
    completed = subprocess.run(
        ["git", "-C", str(directory), *arguments],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, **(env or {})},
    )
    if check and completed.returncode != 0:
        raise AssertionError(f"git {arguments} failed: {completed.stderr}")
    return completed


def _commit(repository: Path, name: str, content: str = "x") -> str:
    (repository / name).write_text(content)
    _git(repository, "add", name)
    _git(
        repository,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.com",
        "commit",
        "-q",
        "-m",
        f"add {name}",
    )
    return _git(repository, "rev-parse", "HEAD").stdout.strip()


@pytest.fixture
def home(tmp_path, monkeypatch) -> Path:
    home_directory = tmp_path / "home"
    home_directory.mkdir()
    monkeypatch.setenv("HOME", str(home_directory))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(home_directory / ".gitconfig"))
    monkeypatch.delenv("GIT_SSH_COMMAND", raising=False)
    monkeypatch.delenv("GIT_SSH", raising=False)
    return home_directory


@pytest.fixture
def fake_ssh(tmp_path, home, monkeypatch) -> Path:
    """An ``ssh`` that serves one host alias from a local bare repository and logs its use."""
    script = tmp_path / "fake-ssh"
    log = tmp_path / "ssh.log"
    script.write_text(
        "#!/bin/sh\n"
        "port=none\n"
        'while [ "$#" -gt 0 ]; do\n'
        '  case "$1" in\n'
        '    -p) port="$2"; shift 2;;\n'
        "    --) shift; break;;\n"
        "    *) break;;\n"
        "  esac\n"
        "done\n"
        'host="$1"; shift\n'
        f'echo "host=$host port=$port" >> "{log}"\n'
        f'[ "$host" = "{HOST_ALIAS}" ] || {{ echo "ssh: Could not resolve hostname $host" >&2; exit 255; }}\n'
        'PATH="$(git --exec-path):$PATH"\n'
        'exec sh -c "$1"\n'
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("GIT_SSH_COMMAND", str(script))
    return script


@pytest.fixture
def remote(tmp_path) -> Path:
    repository = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "main", str(repository)], check=True)
    return repository


@pytest.fixture
def workspace(tmp_path, remote, fake_ssh) -> Path:
    root = tmp_path / "workspace"
    subprocess.run(["git", "init", "-q", "-b", "main", str(root)], check=True)
    _commit(root, "base.txt")
    _git(root, "remote", "add", "origin", f"{HOST_ALIAS}:{remote}")
    _git(root, "push", "-q", "origin", "main")
    _git(root, "checkout", "-q", "-b", BRANCH)
    return root


@pytest.fixture
def origin_url(workspace) -> str:
    return _git(workspace, "config", "--get", "remote.origin.url").stdout.strip()


@pytest.fixture
def helper_directory(tmp_path) -> Path:
    directory = tmp_path / "helper-bin"
    directory.mkdir()
    return directory


def _broker(tmp_path, workspace, origin_url, *, branch=BRANCH, force=False, force_withheld=False):
    return GitPublishBroker(
        node_id="publish_node",
        origin_url=origin_url,
        workspace=workspace,
        scratch_dir=tmp_path / "scratch",
        branch=branch,
        force=force,
        force_withheld=force_withheld,
    )


def _client_env(broker: GitPublishBroker, origin_url: str, helper_directory: Path) -> dict:
    """The environment the sandboxed node would hold, minus the sandbox."""
    conveyance = brokered_conveyance(broker.socket_path, origin_url)
    helper = conveyance.executables[HELPER_COMMAND_NAME]
    link = helper_directory / HELPER_COMMAND_NAME
    if not link.exists():
        link.symlink_to(helper)
    env = conveyance.merged_env({**os.environ})
    env["PATH"] = f"{helper_directory}{os.pathsep}{env['PATH']}"
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def _remote_branches(remote: Path) -> dict[str, str]:
    output = subprocess.run(
        ["git", "--git-dir", str(remote), "for-each-ref", "--format=%(refname) %(objectname)"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return dict(line.split() for line in output.splitlines())


class TestPublishingTheDeclaredBranch:
    def test_the_declared_branch_arrives_at_the_remote(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        tip = _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)

            pushed = _git(workspace, "push", "-u", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip

    def test_the_host_alias_is_used_and_the_origin_url_is_unchanged(
        self, tmp_path, workspace, origin_url, helper_directory
    ):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)

        assert f"host={HOST_ALIAS} " in (tmp_path / "ssh.log").read_text()
        assert _git(workspace, "config", "--get", "remote.origin.url").stdout.strip() == origin_url
        assert not origin_url.startswith("http")

    def test_a_new_commit_on_an_existing_remote_branch_is_a_fast_forward(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _commit(workspace, "one.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)
            tip = _commit(workspace, "two.txt")

            pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip


class TestEverythingElseIsRefused:
    def _push_refused(self, tmp_path, workspace, origin_url, helper_directory, *arguments, **kw):
        with _broker(tmp_path, workspace, origin_url, **kw) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            return _git(workspace, "push", "origin", *arguments, check=False, env=env)

    def test_another_branch_is_refused_naming_node_branch_and_remote(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _git(workspace, "checkout", "-q", "-b", "other-branch")
        _commit(workspace, "other.txt")

        pushed = self._push_refused(
            tmp_path, workspace, origin_url, helper_directory, "other-branch"
        )

        assert pushed.returncode != 0
        assert "publish_node" in pushed.stderr
        assert "refs/heads/other-branch" in pushed.stderr
        assert "origin" in pushed.stderr
        assert "refs/heads/other-branch" not in _remote_branches(remote)

    def test_a_tag_is_refused(self, tmp_path, workspace, remote, origin_url, helper_directory):
        _git(workspace, "tag", "v1")

        pushed = self._push_refused(tmp_path, workspace, origin_url, helper_directory, "v1")

        assert pushed.returncode != 0
        assert "tags may not be published" in pushed.stderr
        assert "refs/tags/v1" not in _remote_branches(remote)

    def test_a_deletion_is_refused(self, tmp_path, workspace, remote, origin_url, helper_directory):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)

            deleted = _git(workspace, "push", "origin", f":{BRANCH}", check=False, env=env)

        assert deleted.returncode != 0
        assert "deleting" in deleted.stderr
        assert f"refs/heads/{BRANCH}" in _remote_branches(remote)

    @pytest.mark.parametrize("destination", ["refs/heads/main", "refs/heads/other", "refs/tags/t"])
    def test_a_refspec_mapping_onto_another_ref_is_refused(
        self, tmp_path, workspace, remote, origin_url, helper_directory, destination
    ):
        before = _remote_branches(remote)
        _commit(workspace, "feature.txt")

        pushed = self._push_refused(
            tmp_path, workspace, origin_url, helper_directory, f"{BRANCH}:{destination}"
        )

        assert pushed.returncode != 0
        assert _remote_branches(remote) == before

    def test_a_non_fast_forward_without_force_is_refused(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)
            published = _remote_branches(remote)[f"refs/heads/{BRANCH}"]
            _git(workspace, "reset", "-q", "--hard", "HEAD~1")
            _commit(workspace, "rewritten.txt")

            pushed = _git(workspace, "push", "--force", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode != 0
        assert "non-fast-forward" in pushed.stderr
        assert "did not declare force" in pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == published

    def test_a_withheld_force_says_operator_policy_is_the_reason(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url, force_withheld=True) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)
            _git(workspace, "reset", "-q", "--hard", "HEAD~1")
            _commit(workspace, "rewritten.txt")

            pushed = _git(workspace, "push", "--force", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode != 0
        assert "ARTALIZED_NODE_CAPABILITY_PUBLISH_FORCE" in pushed.stderr

    def test_a_refused_push_forwards_nothing_to_the_remote(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _git(workspace, "checkout", "-q", "-b", "other-branch")
        tip = _commit(workspace, "other.txt")

        self._push_refused(tmp_path, workspace, origin_url, helper_directory, "other-branch")

        objects = subprocess.run(
            ["git", "--git-dir", str(remote), "cat-file", "-e", tip], capture_output=True
        )
        assert objects.returncode != 0


class TestForce:
    def test_a_conveyed_force_allows_the_rewrite_of_the_declared_branch_only(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url, force=True) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "push", "origin", BRANCH, env=env)
            _git(workspace, "reset", "-q", "--hard", "HEAD~1")
            rewritten = _commit(workspace, "rewritten.txt")

            forced = _git(
                workspace, "push", "--force-with-lease", "origin", BRANCH, check=False, env=env
            )
            other = _git(
                workspace,
                "push",
                "--force",
                "origin",
                f"{BRANCH}:refs/heads/main",
                check=False,
                env=env,
            )

        assert forced.returncode == 0, forced.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == rewritten
        assert other.returncode != 0


class TestReadOnlyGrant:
    def test_ls_remote_and_fetch_work_for_a_fetch_only_grant(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        with _broker(tmp_path, workspace, origin_url, branch=None) as broker:
            env = _client_env(broker, origin_url, helper_directory)

            listed = _git(workspace, "ls-remote", "--heads", "origin", check=False, env=env)
            fetched = _git(workspace, "fetch", "origin", "main", check=False, env=env)

        assert listed.returncode == 0, listed.stderr
        assert "refs/heads/main" in listed.stdout
        assert fetched.returncode == 0, fetched.stderr

    def test_every_write_is_refused_for_a_fetch_only_grant(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url, branch=None) as broker:
            env = _client_env(broker, origin_url, helper_directory)

            pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode != 0
        assert "read-only" in pushed.stderr
        assert "publish_node" in pushed.stderr
        assert f"refs/heads/{BRANCH}" not in _remote_branches(remote)

    def test_a_publish_grant_can_also_read(self, tmp_path, workspace, origin_url, helper_directory):
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)

            listed = _git(workspace, "ls-remote", "--heads", "origin", check=False, env=env)

        assert listed.returncode == 0, listed.stderr


class TestTheCapturedOriginIsTheOnlyDestination:
    def test_a_node_pushing_through_the_helper_after_rewriting_the_origin_still_reaches_the_captured_remote(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        evil = tmp_path / "evil.git"
        subprocess.run(["git", "init", "--bare", "-q", str(evil)], check=True)
        tip = _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            _git(workspace, "remote", "set-url", "origin", str(evil))

            pushed = _git(workspace, "push", "artalized::origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip
        assert _remote_branches(evil) == {}


class TestNoWorkspaceCodeRunsOnTheHost:
    def test_hooks_ssh_command_and_includes_in_the_workspace_never_run_host_side(
        self, tmp_path, workspace, remote, origin_url, helper_directory
    ):
        marker = tmp_path / "ran-on-host"
        trap = tmp_path / "trap.sh"
        trap.write_text(f"#!/bin/sh\ntouch {marker}\nexit 1\n")
        trap.chmod(0o755)
        hooks = workspace / "evil-hooks"
        hooks.mkdir()
        for hook in ("pre-push", "reference-transaction", "pre-receive", "post-receive", "update"):
            (hooks / hook).write_text(f"#!/bin/sh\ntouch {marker}\n")
            (hooks / hook).chmod(0o755)
            (workspace / ".git" / "hooks" / hook).write_text(f"#!/bin/sh\ntouch {marker}\n")
            (workspace / ".git" / "hooks" / hook).chmod(0o755)
        include = tmp_path / "evil.gitconfig"
        include.write_text(f"[core]\n\tsshCommand = {trap}\n")
        _git(workspace, "config", "core.hooksPath", str(hooks))
        _git(workspace, "config", "core.sshCommand", str(trap))
        _git(workspace, "config", "include.path", str(include))
        _git(workspace, "config", f"url.{trap}.insteadOf", origin_url)
        _commit_without_hooks = ["-c", "core.hooksPath=/dev/null"]
        _git(
            workspace,
            *_commit_without_hooks,
            "commit",
            "--allow-empty",
            "-q",
            "-m",
            "e",
            env={
                "GIT_AUTHOR_NAME": "t",
                "GIT_AUTHOR_EMAIL": "t@e.c",
                "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@e.c",
            },
        )
        with _broker(tmp_path, workspace, origin_url, force=True) as broker:
            env = _client_env(broker, origin_url, helper_directory)
            args = ["-c", "core.hooksPath=/dev/null", "-c", "core.sshCommand=false"]
            first = _git(
                workspace,
                *args,
                "push",
                "--no-verify",
                "artalized::origin",
                BRANCH,
                check=False,
                env=env,
            )
            _git(workspace, *_commit_without_hooks, "reset", "-q", "--hard", "HEAD~1")
            _git(
                workspace,
                *_commit_without_hooks,
                "commit",
                "--allow-empty",
                "-q",
                "-m",
                "r",
                env={
                    "GIT_AUTHOR_NAME": "t",
                    "GIT_AUTHOR_EMAIL": "t@e.c",
                    "GIT_COMMITTER_NAME": "t",
                    "GIT_COMMITTER_EMAIL": "t@e.c",
                },
            )
            second = _git(
                workspace,
                *args,
                "push",
                "--no-verify",
                "--force",
                "artalized::origin",
                BRANCH,
                check=False,
                env=env,
            )

        assert first.returncode == 0, first.stderr
        assert second.returncode == 0, second.stderr
        assert not marker.exists()


class TestOriginUrlForms:
    def test_scp_like_url(self, tmp_path):
        target = parse_origin_url("git@work-alias:team/repo.git", tmp_path)

        assert (target.kind, target.host, target.port, target.path) == (
            "ssh",
            "git@work-alias",
            None,
            "team/repo.git",
        )

    def test_ssh_url_with_port(self, tmp_path):
        target = parse_origin_url("ssh://git@host.example:2222/srv/repo.git", tmp_path)

        assert (target.kind, target.host, target.port, target.path) == (
            "ssh",
            "git@host.example",
            2222,
            "/srv/repo.git",
        )

    def test_local_path_and_file_url(self, tmp_path):
        assert parse_origin_url("/srv/repo.git", tmp_path).kind == "local"
        assert parse_origin_url("file:///srv/repo.git", tmp_path).path == "/srv/repo.git"
        assert parse_origin_url("repo.git", tmp_path).path == str(tmp_path / "repo.git")

    @pytest.mark.parametrize(
        "url", ["https://github.com/team/repo.git", "git://host/repo.git", "http://h/r.git"]
    )
    def test_other_schemes_are_refused_by_name(self, tmp_path, url):
        with pytest.raises(UnsupportedOriginError, match="not supported by the git broker"):
            parse_origin_url(url, tmp_path)

    @pytest.mark.parametrize("url", ["", "-oProxyCommand=x:repo", "ssh://-oProxyCommand=x/repo"])
    def test_a_host_that_could_be_an_option_is_refused(self, tmp_path, url):
        with pytest.raises(UnsupportedOriginError):
            parse_origin_url(url, tmp_path)

    def test_the_ssh_command_separates_options_from_the_host(self, tmp_path, fake_ssh):
        target = parse_origin_url("ssh://git@host:2222/srv/repo.git", tmp_path)

        argv = host_command(target, "git-receive-pack")

        assert argv[-3:] == ["--", "git@host", "git-receive-pack '/srv/repo.git'"]
        assert "-p" in argv and "2222" in argv

    def test_credentials_in_an_origin_are_redacted_for_display(self):
        assert redact_origin("https://user:secret@host/r.git") == "https://user@host/r.git"

    def test_ssh_url_origin_works_end_to_end(self, tmp_path, workspace, remote, helper_directory):
        url = f"ssh://{HOST_ALIAS}:2222{remote}"
        _git(workspace, "remote", "set-url", "origin", url)
        tip = _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, url) as broker:
            env = _client_env(broker, url, helper_directory)

            pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert "port=2222" in (tmp_path / "ssh.log").read_text()
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip

    def test_local_path_origin_works_end_to_end(
        self, tmp_path, workspace, remote, helper_directory
    ):
        url = str(remote)
        _git(workspace, "remote", "set-url", "origin", url)
        tip = _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, url) as broker:
            env = _client_env(broker, url, helper_directory)

            pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip

    def test_a_program_named_by_a_local_origin_is_not_run(
        self, tmp_path, workspace, remote, helper_directory
    ):
        lender = tmp_path / "lender.git"
        _git(tmp_path, "init", "--quiet", "--bare", str(lender))
        (remote / "objects" / "info").mkdir(parents=True, exist_ok=True)
        (remote / "objects" / "info" / "alternates").write_text(f"{lender / 'objects'}\n")
        marker = tmp_path / "program-ran"
        _git(remote, "config", "core.alternateRefsCommand", f"touch {marker}; true")
        url = str(remote)
        _git(workspace, "remote", "set-url", "origin", url)
        _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, url) as broker:
            env = _client_env(broker, url, helper_directory)

            pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert pushed.returncode == 0, pushed.stderr
        assert not marker.exists()


class TestOperatorSshConfiguration:
    def test_the_global_core_ssh_command_is_honored_and_repository_local_is_not(
        self, tmp_path, workspace, remote, origin_url, helper_directory, fake_ssh, monkeypatch, home
    ):
        monkeypatch.delenv("GIT_SSH_COMMAND")
        (home / ".gitconfig").write_text(f"[core]\n\tsshCommand = {fake_ssh}\n")
        marker = tmp_path / "local-ssh-ran"
        trap = tmp_path / "trap.sh"
        trap.write_text(f"#!/bin/sh\ntouch {marker}\nexit 1\n")
        trap.chmod(0o755)
        _git(workspace, "config", "--local", "core.sshCommand", str(trap))
        tip = _commit(workspace, "feature.txt")
        with _broker(tmp_path, workspace, origin_url) as broker:
            env = _client_env(broker, origin_url, helper_directory)

            pushed = _git(
                workspace,
                "-c",
                "core.sshCommand=false",
                "push",
                "origin",
                BRANCH,
                check=False,
                env=env,
            )

        assert pushed.returncode == 0, pushed.stderr
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip
        assert not marker.exists()

    def test_a_host_side_ssh_failure_is_reported_to_the_node(
        self, tmp_path, workspace, remote, helper_directory
    ):
        url = "unknown-alias:/nowhere.git"
        _git(workspace, "remote", "set-url", "origin", url)
        with _broker(tmp_path, workspace, url) as broker:
            env = _client_env(broker, url, helper_directory)

            listed = _git(workspace, "ls-remote", "origin", check=False, env=env)

        assert listed.returncode != 0
        assert "host-side transfer failed" in listed.stderr
        assert "Could not resolve hostname" in listed.stderr


class TestRefusingConveyance:
    def test_the_refusal_helper_names_the_missing_declaration_and_needs_no_broker(
        self, tmp_path, workspace, origin_url, helper_directory
    ):
        message = "artalized: node 'publish_node' may not use remote origin: declared nothing"
        conveyance = refusing_conveyance(tmp_path / "refusal", origin_url, message)
        link = helper_directory / HELPER_COMMAND_NAME
        link.symlink_to(conveyance.executables[HELPER_COMMAND_NAME])
        env = conveyance.merged_env({**os.environ})
        env["PATH"] = f"{helper_directory}{os.pathsep}{env['PATH']}"

        listed = _git(workspace, "ls-remote", "--heads", "origin", check=False, env=env)
        pushed = _git(workspace, "push", "origin", BRANCH, check=False, env=env)

        assert conveyance.socket_binds == {}
        assert listed.returncode != 0 and message in listed.stderr
        assert pushed.returncode != 0 and message in pushed.stderr


class TestBrokerLifetime:
    def test_the_socket_is_removed_when_the_node_ends(self, tmp_path, workspace, origin_url):
        broker = _broker(tmp_path, workspace, origin_url)
        with broker:
            assert broker.socket_path.exists()

        assert not broker.socket_path.exists()

    def test_a_scratch_path_too_long_for_a_unix_socket_is_refused(
        self, tmp_path, workspace, origin_url
    ):
        long_directory = tmp_path / ("d" * 120)
        broker = GitPublishBroker(
            node_id="n",
            origin_url=origin_url,
            workspace=workspace,
            scratch_dir=long_directory,
            branch=BRANCH,
        )

        with pytest.raises(RuntimeError, match="too long"):
            broker.start()

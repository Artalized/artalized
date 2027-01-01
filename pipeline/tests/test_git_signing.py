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


"""Git signing conveyance and the ungranted refusal shim (REQ-SECURITY-011).

Every case runs against a throwaway repository and throwaway keys under
``tmp_path`` with the operator's git configuration isolated, never the real
signing setup.
"""

import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.git_signing import (
    GitSigningConveyance,
    granted_conveyance,
    refusal_conveyance,
    resolve_signing_format,
)
from artalized_pipeline.sandbox import SandboxPolicy, build_sandbox_argv

STUB_BWRAP = "/usr/bin/bwrap-stub-for-argv-tests"
PUBLIC_KEY_LINE = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPUBLICKEYPLACEHOLDERPUBLICKEYPLACEHOLD test@host"
)
PRIVATE_KEY_BODY = (
    "-----BEGIN OPENSSH PRIVATE KEY-----\nSECRETSECRETSECRET\n-----END OPENSSH PRIVATE KEY-----\n"
)


@pytest.fixture(autouse=True)
def isolated_host_git(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    global_config = tmp_path / "global-gitconfig"
    global_config.write_text("[user]\n\tname = Test\n\temail = test@example.com\n")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for name in ("GIT_CONFIG_COUNT", "SSH_AUTH_SOCK", "GNUPGHOME"):
        monkeypatch.delenv(name, raising=False)
    return home


def _git(repo: Path, *args: str, env: dict[str, str] | None = None, check: bool = True):
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=check,
        env=env,
    )


@pytest.fixture
def repo(tmp_path) -> Path:
    path = tmp_path / "repo"
    path.mkdir()
    _git(path, "init", "-q")
    _git(path, "commit", "-q", "--allow-empty", "-m", "base")
    return path


@pytest.fixture
def scratch(tmp_path) -> Path:
    path = tmp_path / "scratch"
    path.mkdir()
    return path


def _git_config_pairs(conveyance: GitSigningConveyance) -> dict[str, str]:
    return dict(conveyance.git_config)


def _make_socket(path: Path) -> None:
    import socket

    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen(1)
    # Keep the listener alive for the test's duration.
    _make_socket.listeners.append(listener)


_make_socket.listeners = []  # type: ignore[attr-defined]


@pytest.fixture(autouse=True)
def close_sockets():
    yield
    for listener in _make_socket.listeners:  # type: ignore[attr-defined]
        listener.close()
    _make_socket.listeners.clear()  # type: ignore[attr-defined]


class TestResolveSigningFormat:
    def test_ssh(self, repo):
        _git(repo, "config", "gpg.format", "ssh")
        assert resolve_signing_format(repo) == "ssh"

    def test_openpgp(self, repo):
        _git(repo, "config", "gpg.format", "openpgp")
        assert resolve_signing_format(repo) == "openpgp"

    def test_unset_defaults_to_openpgp(self, repo):
        assert resolve_signing_format(repo) == "openpgp"

    def test_x509(self, repo):
        _git(repo, "config", "gpg.format", "x509")
        assert resolve_signing_format(repo) == "x509"


class TestConveyanceMergedEnv:
    def test_conveyance_merged_env_layers_its_entries_and_env(self):
        conveyance = GitSigningConveyance(
            env={"SSH_AUTH_SOCK": "/s"}, git_config=(("gpg.format", "ssh"),)
        )

        merged = conveyance.merged_env(
            {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "x.y", "GIT_CONFIG_VALUE_0": "z"}
        )

        assert merged["GIT_CONFIG_COUNT"] == "2"
        assert merged["GIT_CONFIG_KEY_1"] == "gpg.format"
        assert merged["SSH_AUTH_SOCK"] == "/s"


class TestSshGrantedConveyance:
    def _configure(self, repo, tmp_path, signing_key: str):
        _git(repo, "config", "gpg.format", "ssh")
        _git(repo, "config", "user.signingkey", signing_key)

    def test_public_key_file_becomes_a_key_literal(self, repo, scratch, tmp_path, monkeypatch):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        pub = tmp_path / "k.pub"
        pub.write_text(PUBLIC_KEY_LINE + "\n")
        self._configure(repo, tmp_path, str(pub))

        conveyance = granted_conveyance(repo, scratch, os.environ)

        config = _git_config_pairs(conveyance)
        assert config["user.signingkey"] == f"key::{PUBLIC_KEY_LINE}"
        assert config["gpg.format"] == "ssh"
        assert conveyance.warning == ""

    def test_private_key_path_uses_the_sibling_public_key_and_never_leaks_the_private_key(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        private = tmp_path / "k"
        private.write_text(PRIVATE_KEY_BODY)
        (tmp_path / "k.pub").write_text(PUBLIC_KEY_LINE + "\n")
        self._configure(repo, tmp_path, str(private))

        conveyance = granted_conveyance(repo, scratch, os.environ)

        flattened = " ".join([*conveyance.env.values(), *(v for _, v in conveyance.git_config)])
        assert "SECRETSECRETSECRET" not in flattened
        assert _git_config_pairs(conveyance)["user.signingkey"] == f"key::{PUBLIC_KEY_LINE}"

    def test_home_relative_key_path_is_expanded(
        self, repo, scratch, tmp_path, monkeypatch, isolated_host_git
    ):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        (isolated_host_git / "id.pub").write_text(PUBLIC_KEY_LINE + "\n")
        self._configure(repo, tmp_path, "~/id.pub")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert _git_config_pairs(conveyance)["user.signingkey"] == f"key::{PUBLIC_KEY_LINE}"

    def test_key_literal_passes_through(self, repo, scratch, tmp_path, monkeypatch):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        self._configure(repo, tmp_path, f"key::{PUBLIC_KEY_LINE}")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert _git_config_pairs(conveyance)["user.signingkey"] == f"key::{PUBLIC_KEY_LINE}"

    def test_binds_exactly_the_one_agent_socket(self, repo, scratch, tmp_path, monkeypatch):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        self._configure(repo, tmp_path, f"key::{PUBLIC_KEY_LINE}")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert dict(conveyance.socket_binds) == {socket_path: socket_path}
        assert conveyance.env["SSH_AUTH_SOCK"] == str(socket_path)
        assert conveyance.executables == {}

    def test_symlinked_agent_socket_is_conveyed_by_its_resolved_path(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        real_socket = tmp_path / "real-agent.sock"
        _make_socket(real_socket)
        link = tmp_path / "link-agent.sock"
        link.symlink_to(real_socket)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(link))
        self._configure(repo, tmp_path, f"key::{PUBLIC_KEY_LINE}")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        resolved = real_socket.resolve()
        assert conveyance.env["SSH_AUTH_SOCK"] == str(resolved)
        assert dict(conveyance.socket_binds) == {resolved: resolved}

    def test_supplies_a_one_entry_passwd_stand_in_instead_of_binding_the_host_directory(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        self._configure(repo, tmp_path, f"key::{PUBLIC_KEY_LINE}")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        passwd_source = conveyance.identity_file_binds[Path("/etc/passwd")]
        assert passwd_source.parent == scratch
        entries = passwd_source.read_text().splitlines()
        assert len(entries) == 1
        assert entries[0].split(":")[2] == str(os.getuid())
        assert dict(conveyance.socket_binds) == {socket_path: socket_path}

    def test_unset_signing_key_conveys_only_format_and_socket(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        _git(repo, "config", "gpg.format", "ssh")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert _git_config_pairs(conveyance) == {"gpg.format": "ssh"}
        assert len(conveyance.socket_binds) == 1

    def test_missing_agent_socket_fails_closed_with_a_warning(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("SSH_AUTH_SOCK", str(tmp_path / "absent.sock"))
        _git(repo, "config", "gpg.format", "ssh")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert conveyance.socket_binds == {}
        assert conveyance.env == {}
        assert conveyance.warning
        assert "SSH_AUTH_SOCK" in conveyance.warning

    def test_unset_agent_variable_fails_closed(self, repo, scratch):
        _git(repo, "config", "gpg.format", "ssh")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert conveyance.socket_binds == {}
        assert conveyance.warning

    def test_a_regular_file_is_not_accepted_as_the_socket(
        self, repo, scratch, tmp_path, monkeypatch
    ):
        regular = tmp_path / "not-a-socket"
        regular.write_text("x")
        monkeypatch.setenv("SSH_AUTH_SOCK", str(regular))
        _git(repo, "config", "gpg.format", "ssh")

        conveyance = granted_conveyance(repo, scratch, os.environ)

        assert conveyance.socket_binds == {}
        assert conveyance.warning


def test_x509_fails_closed_with_a_warning(repo, scratch):
    _git(repo, "config", "gpg.format", "x509")

    conveyance = granted_conveyance(repo, scratch, os.environ)

    assert conveyance.socket_binds == {}
    assert conveyance.env == {}
    assert conveyance.git_config == ()
    assert "x509" in conveyance.warning


@pytest.mark.skipif(shutil.which("gpg") is None, reason="gpg not installed")
class TestGpgGrantedConveyance:
    @pytest.fixture
    def gpg_home(self, tmp_path):
        home = tmp_path / "operator-gnupg"
        home.mkdir(mode=0o700)
        env = {**os.environ, "GNUPGHOME": str(home)}
        subprocess.run(
            [
                "gpg",
                "--batch",
                "--pinentry-mode",
                "loopback",
                "--passphrase",
                "",
                "--quick-generate-key",
                "Test <test@example.com>",
                "default",
                "default",
                "never",
            ],
            check=True,
            capture_output=True,
            env=env,
        )
        yield home
        subprocess.run(["gpgconf", "--kill", "gpg-agent"], env=env, capture_output=True)

    def test_scratch_home_holds_only_the_public_key_and_the_agent_socket_is_bound(
        self, repo, scratch, gpg_home, monkeypatch
    ):
        monkeypatch.setenv("GNUPGHOME", str(gpg_home))
        socket_path = Path(
            subprocess.run(
                ["gpgconf", "--list-dirs", "agent-socket"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
        )
        conveyance = granted_conveyance(repo, scratch, os.environ)

        scratch_home = scratch / "gnupg"
        assert conveyance.warning == "", conveyance.warning
        assert conveyance.env["GNUPGHOME"] == str(scratch_home)
        assert dict(conveyance.socket_binds) == {scratch_home / "S.gpg-agent": socket_path}
        assert scratch_home in conveyance.writable_paths
        assert stat.S_IMODE(scratch_home.stat().st_mode) == 0o700
        private_dir = scratch_home / "private-keys-v1.d"
        assert not private_dir.exists() or not any(private_dir.iterdir())
        listing = subprocess.run(
            [
                "gpg",
                "--homedir",
                str(scratch_home),
                "--no-autostart",
                "--list-keys",
                "--with-colons",
            ],
            capture_output=True,
            text=True,
        ).stdout
        assert "test@example.com" in listing
        assert _git_config_pairs(conveyance)["gpg.format"] == "openpgp"


class TestRefusalConveyance:
    def _apply(self, conveyance, scratch, extra=None):
        env = conveyance.merged_env({**os.environ, **(extra or {})})
        executable_dirs = {str(path.parent) for path in conveyance.executables.values()}
        env["PATH"] = ":".join([*executable_dirs, env.get("PATH", "")])
        return env

    def test_exposes_the_shim_and_points_every_signing_program_at_it(self, scratch):
        conveyance = refusal_conveyance(scratch, "acme/tools")

        shim = conveyance.executables["artalized-signing-refused"]
        assert shim.is_file()
        assert shim.stat().st_mode & stat.S_IXUSR
        assert stat.S_IMODE(shim.stat().st_mode) == 0o755
        config = _git_config_pairs(conveyance)
        assert config["gpg.program"] == "artalized-signing-refused"
        assert config["gpg.ssh.program"] == "artalized-signing-refused"
        assert config["gpg.x509.program"] == "artalized-signing-refused"
        assert conveyance.socket_binds == {}

    def test_never_sets_network_or_binds_a_socket(self, scratch):
        conveyance = refusal_conveyance(scratch, "acme/tools")

        assert conveyance.socket_binds == {}
        assert "network" not in " ".join(conveyance.env)

    def _commit(self, repo, env, *extra):
        before = _git(repo, "rev-list", "--count", "HEAD").stdout.strip()
        result = _git(
            repo, "commit", "-q", "--allow-empty", "-m", "x", *extra, env=env, check=False
        )
        after = _git(repo, "rev-list", "--count", "HEAD").stdout.strip()
        return result, before, after

    def test_gpgsign_config_fails_the_commit_and_names_the_setting_and_the_grant(
        self, repo, scratch
    ):
        _git(repo, "config", "commit.gpgsign", "true")
        env = self._apply(refusal_conveyance(scratch, "acme/tools"), scratch)

        result, before, after = self._commit(repo, env)

        assert result.returncode == 128
        assert before == after
        assert "commit.gpgsign=true" in result.stderr
        assert "artalized pack grant --capability git_signing --pack acme/tools" in result.stderr

    def test_dash_s_fails_the_commit_and_names_the_per_invocation_request(self, repo, scratch):
        env = self._apply(refusal_conveyance(scratch, "acme/tools"), scratch)

        result, before, after = self._commit(repo, env, "-S")

        assert result.returncode == 128
        assert before == after
        assert "-S" in result.stderr
        assert "artalized pack grant --capability git_signing --pack acme/tools" in result.stderr

    def test_unqualified_command_when_the_pipeline_has_no_pack(self, repo, scratch):
        env = self._apply(refusal_conveyance(scratch, ""), scratch)

        result, _, _ = self._commit(repo, env, "-S")

        assert "artalized pack grant --capability git_signing" in result.stderr
        assert "--pack" not in result.stderr

    def test_ssh_format_is_reported_and_also_refused(self, repo, scratch):
        _git(repo, "config", "gpg.format", "ssh")
        _git(repo, "config", "user.signingkey", f"key::{PUBLIC_KEY_LINE}")
        env = self._apply(refusal_conveyance(scratch, "acme/tools"), scratch)

        result, before, after = self._commit(repo, env, "-S")

        assert result.returncode == 128
        assert before == after
        assert "gpg.format=ssh" in result.stderr

    def test_pack_name_is_shell_quoted_in_the_rendered_shim(self, scratch):
        refusal_conveyance(scratch, "evil'; touch pwned; '")

        rendered = (scratch / "artalized-signing-refused").read_text()

        assert "touch pwned" in rendered
        assert not (scratch / "pwned").exists()
        assert "'\"'\"'" in rendered or "'\\''" in rendered

    def test_a_hostile_pack_name_does_not_execute_when_the_shim_runs(self, repo, scratch, tmp_path):
        env = self._apply(
            refusal_conveyance(scratch, "x'; touch " + str(tmp_path / "pwned") + "; '"), scratch
        )

        self._commit(repo, env, "-S")

        assert not (tmp_path / "pwned").exists()


class TestSandboxIntegration:
    def test_socket_bind_follows_the_writable_binds_in_the_argv(self, tmp_path, scratch, repo):
        socket_path = tmp_path / "agent.sock"
        _make_socket(socket_path)
        conveyance = GitSigningConveyance(
            writable_paths=(scratch,),
            socket_binds={scratch / "S.gpg-agent": socket_path},
        )
        policy = SandboxPolicy.for_execution(
            repo,
            home_dir=tmp_path / "home",
            writable_paths=conveyance.writable_paths,
            socket_binds=conveyance.socket_binds,
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert argv.index("--ro-bind") > argv.index("--bind-try")

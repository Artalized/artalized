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

import sys

import pytest

import artalized_cli.app as app_module
from artalized_cli.app import BANNER, build_arg_parser, main
from artalized_cli.config import NoServerEndpointResolvedError, UserConfigError
from artalized_pipeline import platform_version as platform_version_module

# AC-005: banner copy must explicitly state "local admin" and must not
# describe the binary as a UI client / TUI / Flutter UI alternative.
_REQUIRED_TOKENS: tuple[str, ...] = ("local admin",)
_FORBIDDEN_TOKENS: tuple[str, ...] = (
    "UI client",
    "TUI",
    "Flutter UI alternative",
)


class TestBannerCopy:
    def test_banner_contains_required_tokens(self) -> None:
        lowered = BANNER.lower()
        for token in _REQUIRED_TOKENS:
            assert token.lower() in lowered, f"banner missing required token {token!r}"

    @pytest.mark.parametrize("token", _FORBIDDEN_TOKENS)
    def test_banner_omits_forbidden_tokens(self, token: str) -> None:
        assert token not in BANNER, f"banner must not describe the binary as {token!r}"


class TestArgParserHelpOutput:
    def test_help_text_starts_with_banner(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        # argparse places ``description`` directly above ``options``; assert
        # the banner appears somewhere in the help body.
        assert BANNER in help_text

    def test_help_text_omits_forbidden_tokens(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        for token in _FORBIDDEN_TOKENS:
            assert token not in help_text, (
                f"banner / help output must not describe the binary as {token!r}"
            )

    def test_help_text_lists_no_project_or_pipeline_subcommands(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        forbidden_subcommands = (
            # ``project`` is a legitimate verb since REQ-CLI-029 AC-001
            # (``artalized project add``); only the plural stays removed.
            "projects",
            "brainstorm",
            "pipeline",
            "pipelines",
            "review",
            "hitl",
        )
        # The argparse choices block now lists ``{allowlist}`` since
        # REQ-CLI-009 lands the first admin verb. The regression-of-intent
        # this test enforces is that none of the surfaces removed under
        # REQ-CLI-008 (project / pipeline / brainstorm / review / hitl)
        # come back as subcommands. The wider assertion against any ``{``
        # is replaced with a direct check for each forbidden surface.
        for cmd in forbidden_subcommands:
            assert f" {cmd} " not in help_text, f"removed surface {cmd!r} appears in --help output"

    def test_help_text_includes_allowlist_subcommand(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        # ``allowlist`` is the only admin verb shipped under REQ-CLI-009;
        # later admin requirements (REQ-CLI-010 / REQ-CLI-011) will add to
        # this list and should extend rather than replace this assertion.
        assert "allowlist" in help_text


class TestMainExitOnNonLocalhost:
    def test_main_exits_with_structured_error_on_remote_url(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        # Redirect the config path to a file that points at a non-localhost
        # server. ``main`` must refuse to run the command and exit non-zero.
        config_file = tmp_path / "config.toml"
        config_file.write_text('[server]\nurl = "ws://artalized.example.com:8765"\n')
        monkeypatch.setattr("artalized_cli.config._CONFIG_PATH", config_file)
        monkeypatch.setattr("artalized_cli.app.load_config", _load_config_from(config_file))

        rc = main(["config", "show"])

        assert rc == 2
        captured = capsys.readouterr()
        assert "non_localhost_address" in captured.err
        assert "artalized.example.com" in captured.err


class TestMainExitOnUnresolvedServerEndpoint:
    def test_main_exits_with_structured_error_before_any_connection(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        # AC-004: no config.toml, and `start` (tmp_path) is outside any git
        # workspace so no `.artalized/dev.json` can be discovered either. `main`
        # must fail before constructing a ``ServerClient`` -- there is no server
        # to contact -- and exit non-zero with a structured diagnostic.
        missing_config = tmp_path / "config.toml"
        monkeypatch.setattr("artalized_cli.config._CONFIG_PATH", missing_config)
        monkeypatch.setattr(
            "artalized_cli.app.load_config",
            _load_config_from(missing_config, start=tmp_path),
        )

        rc = main(["config", "show"])

        assert rc == 2
        captured = capsys.readouterr()
        assert "no_server_endpoint" in captured.err
        assert str(tmp_path) in captured.err


class TestMainWithoutCommand:
    """REQ-CLI-040 AC-003: without a command, ``main`` prints the help and exits 0.

    ``load_config`` raises in every case, so the test also proves that the help needs
    neither a resolvable server endpoint nor a valid CLI configuration.
    """

    @pytest.mark.parametrize("arguments", [[], ["--registered"]])
    @pytest.mark.parametrize(
        "configuration_error",
        [NoServerEndpointResolvedError("no endpoint"), UserConfigError("invalid configuration")],
        ids=["missing-endpoint", "invalid-configuration"],
    )
    def test_prints_the_help_without_loading_the_configuration(
        self,
        configuration_error: UserConfigError,
        arguments: list[str],
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        load_config_calls: list[dict[str, object]] = []

        def _failing_load_config(**kwargs: object) -> None:
            load_config_calls.append(kwargs)
            raise configuration_error

        monkeypatch.setattr("artalized_cli.app.load_config", _failing_load_config)
        with pytest.raises(SystemExit) as help_exit:
            main(["--help"])
        help_text = capsys.readouterr().out

        exit_code = main(arguments)

        captured = capsys.readouterr()
        assert help_exit.value.code == 0
        assert exit_code == 0
        assert captured.out == help_text
        assert captured.err == ""
        assert load_config_calls == []

    def test_help_offers_no_interactive_shell(self) -> None:
        assert "interactive" not in build_arg_parser().format_help().lower()


def _load_config_from(path, *, start=None):
    from artalized_cli.config import load_config

    def _wrapped(**kwargs):
        return load_config(path, start=start, **kwargs)

    return _wrapped


class TestRegisteredFlag:
    """REQ-PLATFORM-049 AC-004: `--registered` threads through to `load_config`.

    Dispatches to ``server status``, which -- per its own module docstring --
    deliberately never opens a ``ServerClient`` connection, so the assertion is
    reachable without a running server.
    """

    def test_registered_flag_forces_registered_resolution(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from artalized_cli.config import Config

        captured_kwargs = {}

        def _fake_load_config(**kwargs):
            captured_kwargs.update(kwargs)
            return Config()

        monkeypatch.setattr("artalized_cli.app.load_config", _fake_load_config)

        main(["--registered", "server", "status"])

        assert captured_kwargs.get("force_registered") is True

    def test_omitted_flag_does_not_force_registered_resolution(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from artalized_cli.config import Config

        captured_kwargs = {}

        def _fake_load_config(**kwargs):
            captured_kwargs.update(kwargs)
            return Config()

        monkeypatch.setattr("artalized_cli.app.load_config", _fake_load_config)

        main(["server", "status"])

        assert captured_kwargs.get("force_registered") is False


def test_module_is_runnable_via_python_dash_m(monkeypatch) -> None:
    """``python -m artalized_cli.app`` should call ``main()``. Smoke check that the
    module exposes ``main`` as a top-level callable so packaging entry
    points (``art`` / ``artalized``) keep working.
    """
    assert callable(app_module.main)
    # Ensure the symbol is also accessible via ``sys.modules`` after import.
    assert sys.modules["artalized_cli.app"].main is app_module.main


class TestVersionFlag:
    """REQ-PLATFORM-041 AC-004: ``artalized --version`` reports the installed
    distribution version -- previously a hand-maintained literal that could drift from
    ``cli/pyproject.toml`` the moment scripts/release.py bumped it.
    """

    def test_version_flag_exits_zero_and_prints_the_distribution_version(self, capsys) -> None:
        parser = build_arg_parser()
        with pytest.raises(SystemExit) as excinfo:
            parser.parse_args(["--version"])

        assert excinfo.value.code == 0
        assert "artalized" in capsys.readouterr().out

    def test_distribution_version_falls_back_when_metadata_is_absent(self, monkeypatch) -> None:
        def _raise(name: str) -> str:
            raise platform_version_module.PackageNotFoundError(name)

        monkeypatch.setattr(platform_version_module, "_installed_version", _raise)
        assert app_module._distribution_version() == "0.0.0+unknown"

    def test_distribution_version_reads_the_installed_artalized_distribution(
        self, monkeypatch
    ) -> None:
        def _only_artalized(name: str) -> str:
            if name != "artalized":
                raise platform_version_module.PackageNotFoundError(name)
            return "9.9.9"

        monkeypatch.setattr(platform_version_module, "_installed_version", _only_artalized)
        assert app_module._distribution_version() == "9.9.9"

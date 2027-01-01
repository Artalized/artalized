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

"""Which package index an upgrade of this server would install from.

The index the installing tool recorded comes first, then that tool's own configuration, then
PyPI: a uv tool environment has a `uv-receipt.toml`, a pipx one a `pipx_metadata.json`. An index
that is configured but cannot be read is an error, never a silent fallback to PyPI, because PyPI
may hold another package under the same name than a private index.

uv leaves credentials out of its receipt, so they are looked up again where uv itself would.
"""

import configparser
import json
import netrc
import os
import re
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

from artalized_pipeline.update_http import redact_index_url

__all__ = [
    "PYPI_INDEX_URL",
    "IndexConfigurationError",
    "IndexPlan",
    "PackageIndex",
    "resolve_package_indexes",
]

PYPI_INDEX_URL = "https://pypi.org/simple/"

_UV_RECEIPT = "uv-receipt.toml"
_PIPX_METADATA = "pipx_metadata.json"
_NAMED_INDEX = re.compile(r"^([A-Za-z0-9._-]+)=(.+)$")


class IndexConfigurationError(Exception):
    """The configured package index cannot be told. The message names files, never their content."""


@dataclass(frozen=True)
class PackageIndex:
    """One simple index. `url` may carry credentials, so the representation leaves it out."""

    url: str = field(repr=False)
    name: str | None = None
    #: The one default index, as opposed to an index searched beside it.
    default: bool = False
    #: Taken from the installing tool's own record, so an upgrade has to name it again.
    recorded: bool = False

    @property
    def shown_url(self) -> str:
        return redact_index_url(self.url)

    @property
    def carries_credentials(self) -> bool:
        """Whether `url` holds a part that `shown_url` leaves out."""
        return _has_user_info(self.url) or bool(urlsplit(self.url).query)


@dataclass(frozen=True)
class IndexPlan:
    """The indexes to ask, in order.

    uv installs from the first index that knows the package; pip (`merge`) from the index with
    the best version.
    """

    indexes: tuple[PackageIndex, ...]
    merge: bool = False


@dataclass(frozen=True)
class _IndexOptions:
    """The indexes one place configures: the default index and those searched beside it."""

    default: PackageIndex | None = None
    extra: tuple[PackageIndex, ...] = ()

    def over(self, other: "_IndexOptions") -> "_IndexOptions":
        """These options with `other` behind them, as a tool combines two configuration layers."""
        return _IndexOptions(self.default or other.default, self.extra + other.extra)

    def as_recorded(self) -> "_IndexOptions":
        default = replace(self.default, recorded=True) if self.default is not None else None
        return _IndexOptions(default, tuple(replace(index, recorded=True) for index in self.extra))

    def all(self) -> tuple[PackageIndex, ...]:
        return self.extra + ((self.default,) if self.default is not None else ())


def resolve_package_indexes(
    prefix: Path | None = None, environ: Mapping[str, str] | None = None
) -> IndexPlan:
    """The indexes the tool that installed the environment at `prefix` would install from."""
    environment = Path(sys.prefix) if prefix is None else prefix
    variables = os.environ if environ is None else environ
    if (environment / _UV_RECEIPT).is_file():
        plan = _uv_plan(environment / _UV_RECEIPT, variables)
    elif (environment / _PIPX_METADATA).is_file():
        plan = _pipx_plan(environment, variables)
    else:
        plan = IndexPlan((PackageIndex(PYPI_INDEX_URL, default=True),))
    indexes = tuple(_with_netrc_credentials(index, variables) for index in plan.indexes)
    return replace(plan, indexes=indexes)


# --- uv -------------------------------------------------------------------------------------


def _uv_plan(receipt: Path, environ: Mapping[str, str]) -> IndexPlan:
    options = _read_toml(receipt).get("tool", {}).get("options", {})
    recorded = _uv_options(options, receipt).as_recorded()
    configured = _uv_configuration(environ)
    default = recorded.default or configured.default or PackageIndex(PYPI_INDEX_URL)
    chosen = _IndexOptions(
        replace(default, default=True),
        recorded.extra if recorded.all() else configured.extra,
    )
    return IndexPlan(
        tuple(_with_uv_credentials(index, configured, environ) for index in chosen.all())
    )


def _uv_configuration(environ: Mapping[str, str]) -> _IndexOptions:
    default = environ.get("UV_DEFAULT_INDEX") or environ.get("UV_INDEX_URL")
    extra = f"{environ.get('UV_INDEX', '')} {environ.get('UV_EXTRA_INDEX_URL', '')}".split()
    options = _IndexOptions(
        _uv_index_argument(default) if default else None,
        tuple(_uv_index_argument(value) for value in extra),
    )
    for path in _uv_configuration_files(environ):
        if path.is_file():
            options = options.over(_uv_options(_read_toml(path), path))
    return options


def _uv_index_argument(value: str) -> PackageIndex:
    named = _NAMED_INDEX.match(value)
    return PackageIndex(named.group(2), named.group(1)) if named else PackageIndex(value)


def _uv_configuration_files(environ: Mapping[str, str]) -> list[Path]:
    """The files `uv tool` reads, the strongest first; it never reads a project's own file."""
    if environ.get("UV_NO_CONFIG", "").lower() in ("1", "true", "yes", "on"):
        files = []
    elif environ.get("UV_CONFIG_FILE"):
        files = [Path(environ["UV_CONFIG_FILE"])]
    elif os.name == "nt":
        roots = [environ.get("APPDATA"), environ.get("PROGRAMDATA")]
        files = [Path(root) / "uv" / "uv.toml" for root in roots if root]
    else:
        system = [Path(root) / "uv" / "uv.toml" for root in _system_directories(environ)]
        files = [_user_config_directory(environ) / "uv" / "uv.toml", *system]
        files.append(Path("/etc/uv/uv.toml"))
    return files


def _uv_options(table: Any, source: Path) -> _IndexOptions:
    """The index options of a uv.toml or of the `tool.options` table of a receipt."""
    try:
        if table.get("no-index"):
            raise IndexConfigurationError(f"{source} switches package indexes off")
        # An explicit index serves only packages pinned to it, and a flat one is no simple index.
        entries = [
            entry
            for entry in table.get("index", [])
            if not entry.get("explicit") and entry.get("format", "simple") == "simple"
        ]
        defaults = [_uv_entry(entry) for entry in entries if entry.get("default")]
        extra = [_uv_entry(entry) for entry in entries if not entry.get("default")]
        extra += [PackageIndex(_text(url)) for url in table.get("extra-index-url", [])]
        if table.get("index-url") is not None:
            defaults.append(PackageIndex(_text(table["index-url"])))
    except (AttributeError, KeyError, TypeError):
        raise IndexConfigurationError(f"the package index in {source} cannot be read") from None
    return _IndexOptions(defaults[0] if defaults else None, tuple(extra))


def _uv_entry(entry: dict) -> PackageIndex:
    return PackageIndex(_text(entry["url"]), entry.get("name"))


def _with_uv_credentials(
    index: PackageIndex, configured: _IndexOptions, environ: Mapping[str, str]
) -> PackageIndex:
    """`index` with the credentials of its name's variables, or of the same configured index."""
    if _has_user_info(index.url):
        return index
    variable = f"UV_INDEX_{re.sub(r'[^A-Z0-9]', '_', (index.name or '').upper())}"
    username = environ.get(f"{variable}_USERNAME") if index.name else None
    password = environ.get(f"{variable}_PASSWORD") if index.name else None
    found = index
    if username or password:
        found = replace(index, url=_with_user_info(index.url, username or "", password or ""))
    else:
        for other in configured.all():
            same_index = other.shown_url.rstrip("/") == index.shown_url.rstrip("/")
            if same_index and _has_user_info(other.url):
                found = replace(index, url=other.url)
                break
    return found


# --- pipx -----------------------------------------------------------------------------------


def _pipx_plan(prefix: Path, environ: Mapping[str, str]) -> IndexPlan:
    configured = _pip_configuration(prefix, environ)
    options = _recorded_pip_options(prefix / _PIPX_METADATA).as_recorded().over(configured)
    default = replace(options.default or PackageIndex(PYPI_INDEX_URL), default=True)
    return IndexPlan((default, *options.extra), merge=True)


def _recorded_pip_options(metadata_file: Path) -> _IndexOptions:
    try:
        metadata = json.loads(metadata_file.read_text(encoding="utf-8"))
        arguments = [_text(value) for value in metadata["main_package"].get("pip_args") or []]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise IndexConfigurationError(f"{metadata_file} cannot be read") from None
    if "--no-index" in arguments:
        raise IndexConfigurationError(f"{metadata_file} switches package indexes off")
    defaults = _argument_values(arguments, ("-i", "--index-url", "--pypi-url"))
    extra = _argument_values(arguments, ("--extra-index-url",))
    return _IndexOptions(
        PackageIndex(defaults[-1]) if defaults else None, tuple(PackageIndex(url) for url in extra)
    )


def _argument_values(arguments: list[str], names: tuple[str, ...]) -> list[str]:
    values = []
    for position, argument in enumerate(arguments):
        name, separator, value = argument.partition("=")
        if separator and name in names:
            values.append(value)
        elif argument in names and position + 1 < len(arguments):
            values.append(arguments[position + 1])
    return values


def _pip_configuration(prefix: Path, environ: Mapping[str, str]) -> _IndexOptions:
    """pip's index settings: each file overrides the ones before it, a variable all of them."""
    settings: dict[str, str] = {}
    for path in _pip_configuration_files(prefix, environ):
        if path.is_file():
            settings.update(_read_pip_file(path))
    for key in ("index-url", "extra-index-url", "no-index"):
        value = environ.get(f"PIP_{key.upper().replace('-', '_')}")
        if value:
            settings[key] = value
    if settings.get("no-index", "").lower() in ("1", "true", "yes", "on"):
        raise IndexConfigurationError("the pip configuration switches package indexes off")
    default = settings.get("index-url", "").strip()
    extra = settings.get("extra-index-url", "").split()
    return _IndexOptions(
        PackageIndex(default) if default else None, tuple(PackageIndex(url) for url in extra)
    )


def _pip_configuration_files(prefix: Path, environ: Mapping[str, str]) -> list[Path]:
    """The files pip reads, the weakest first."""
    named = environ.get("PIP_CONFIG_FILE")
    if named == os.devnull:
        return []
    home = _home(environ)
    if os.name == "nt":
        roots = [environ.get("PROGRAMDATA"), environ.get("APPDATA")]
        files = [Path(root) / "pip" / "pip.ini" for root in roots if root]
        files += [home / "pip" / "pip.ini", prefix / "pip.ini"]
    else:
        files = [Path(root) / "pip" / "pip.conf" for root in _system_directories(environ)]
        files += [Path("/etc/pip.conf"), home / ".pip" / "pip.conf"]
        files.append(_user_config_directory(environ) / "pip" / "pip.conf")
        if sys.platform == "darwin":
            files.append(home / "Library" / "Application Support" / "pip" / "pip.conf")
        files.append(prefix / "pip.conf")
    return [*files, Path(named)] if named else files


def _read_pip_file(path: Path) -> dict[str, str]:
    parser = configparser.RawConfigParser()
    try:
        parser.read_string(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, configparser.Error):
        raise IndexConfigurationError(f"{path} cannot be read") from None
    settings: dict[str, str] = {}
    for section in ("global", "install"):
        if parser.has_section(section):
            items = parser.items(section)
            settings.update({key.replace("_", "-"): value for key, value in items if value})
    return settings


# --- shared ---------------------------------------------------------------------------------


def _with_netrc_credentials(index: PackageIndex, environ: Mapping[str, str]) -> PackageIndex:
    """`index` with its host's netrc login, which uv and pip both use for a URL without one."""
    found = index
    try:
        host = urlsplit(index.url).hostname
        named = environ.get("NETRC")
        path = Path(named) if named else _home(environ) / ".netrc"
        if host and not _has_user_info(index.url) and path.is_file():
            login = netrc.netrc(str(path)).hosts.get(host)
            if login is not None:
                found = replace(index, url=_with_user_info(index.url, login[0], login[2] or ""))
    except (OSError, ValueError, netrc.NetrcParseError):
        # Both tools carry on without a netrc file they cannot read.
        found = index
    return found


def _has_user_info(url: str) -> bool:
    try:
        return "@" in urlsplit(url).netloc
    except ValueError:
        return False


def _with_user_info(url: str, username: str, password: str) -> str:
    parts = urlsplit(url)
    netloc = f"{quote(username, safe='')}:{quote(password, safe='')}@{parts.netloc}"
    return urlunsplit(parts._replace(netloc=netloc))


def _read_toml(path: Path) -> dict[str, Any]:
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise IndexConfigurationError(f"{path} cannot be read") from None


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("not a text value")
    return value


def _home(environ: Mapping[str, str]) -> Path:
    home = environ.get("USERPROFILE" if os.name == "nt" else "HOME")
    return Path(home) if home else Path.home()


def _user_config_directory(environ: Mapping[str, str]) -> Path:
    configured = environ.get("XDG_CONFIG_HOME")
    return Path(configured) if configured else _home(environ) / ".config"


def _system_directories(environ: Mapping[str, str]) -> list[str]:
    directories = environ.get("XDG_CONFIG_DIRS") or "/etc/xdg"
    return [directory for directory in directories.split(":") if directory]

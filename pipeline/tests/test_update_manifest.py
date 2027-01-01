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

"""The signed platform manifest: only the exact bytes the publisher signed are accepted."""

import json
from collections.abc import Callable

import pytest

from artalized_pipeline.publisher_signing import sign_statement
from artalized_pipeline.update_check import check_for_updates
from artalized_pipeline.update_manifest import ManifestError, fetch_platform_manifest
from tests._update_site import (
    MANIFEST_PATH,
    UpdateSite,
    key_pair,
    manifest_body,
    update_site,
    wheel,
)

PRIVATE_KEY, PUBLIC_KEY = key_pair()
OTHER_PRIVATE_KEY, _OTHER_PUBLIC_KEY = key_pair()


def _unsigned(site: UpdateSite) -> None:
    del site.pages[MANIFEST_PATH + ".sig"]


def _signed_by_another_key(site: UpdateSite) -> None:
    site.serve_manifest(OTHER_PRIVATE_KEY)


def _changed_after_signing(site: UpdateSite) -> None:
    site.serve(MANIFEST_PATH, manifest_body({"0.2.0": 9}), "application/json")


def _signature_is_not_base64(site: UpdateSite) -> None:
    site.serve(MANIFEST_PATH + ".sig", b"<html>not found</html>")


def _too_large(site: UpdateSite) -> None:
    site.serve_manifest(PRIVATE_KEY, manifest_body(padding="x" * (2 * 1024 * 1024)))


def _not_json(site: UpdateSite) -> None:
    site.serve_manifest(PRIVATE_KEY, b"not json")


def _another_schema(site: UpdateSite) -> None:
    site.serve_manifest(PRIVATE_KEY, manifest_body(schema=2))


def _another_package(site: UpdateSite) -> None:
    site.serve_manifest(PRIVATE_KEY, manifest_body(package="artalized-ui"))


def _major_is_text(site: UpdateSite) -> None:
    entry = {"version": "0.2.0", "public_api_version": "2.0.0", "public_api_major": "2"}
    site.serve_manifest(
        PRIVATE_KEY, json.dumps({**json.loads(manifest_body()), "versions": [entry]}).encode()
    )


def _server_error(site: UpdateSite) -> None:
    site.serve_status(MANIFEST_PATH, 503)


def _unreachable(site: UpdateSite) -> None:
    site.serve_status(MANIFEST_PATH, 302, Location="http://127.0.0.1:1/latest.json")


BAD_MANIFESTS = [
    _unsigned,
    _signed_by_another_key,
    _changed_after_signing,
    _signature_is_not_base64,
    _too_large,
    _not_json,
    _another_schema,
    _another_package,
    _major_is_text,
    _server_error,
    _unreachable,
]


def test_a_correctly_signed_manifest_gives_the_api_major_of_each_version():
    with update_site() as site:
        site.serve_manifest(PRIVATE_KEY)
        manifest = fetch_platform_manifest(site.manifest_url, PUBLIC_KEY)
    assert manifest is not None
    assert manifest.latest == "0.2.0"
    assert manifest.public_api_major("0.1.0") == 1
    assert manifest.public_api_major("0.2") == 2, "versions compare as versions, not as text"
    assert manifest.public_api_major("0.3.0") is None


def test_the_built_in_key_does_not_accept_another_publisher():
    with update_site() as site:
        site.serve_manifest(PRIVATE_KEY)
        with pytest.raises(ManifestError, match="signature"):
            fetch_platform_manifest(site.manifest_url)


@pytest.mark.parametrize("spoil", BAD_MANIFESTS)
def test_a_bad_manifest_is_refused_and_leaves_only_the_api_major_unknown(
    spoil: Callable[[UpdateSite], None], tmp_path
):
    with update_site() as site:
        index_url = site.serve_json_index("/simple", [wheel("0.1.0"), wheel("0.2.0")])
        (tmp_path / "uv-receipt.toml").write_text(
            f'[tool]\n[tool.options]\nindex = [{{ url = "{index_url}", default = true }}]\n'
        )
        site.serve_manifest(PRIVATE_KEY)
        spoil(site)
        with pytest.raises(ManifestError) as refusal:
            fetch_platform_manifest(site.manifest_url, PUBLIC_KEY)
        result = check_for_updates(
            "0.1.0",
            settings_files=(),
            prefix=tmp_path,
            environ={"UV_NO_CONFIG": "1", "HOME": str(tmp_path)},
            manifest_url=site.manifest_url,
            public_key=PUBLIC_KEY,
        )
    assert result.unavailable_reason is None
    assert result.newest_version == "0.2.0"
    assert result.newest_public_api_major is None
    assert result.newest_public_api_major_reason == str(refusal.value) != ""


def test_a_signature_over_reformatted_json_is_refused():
    with update_site() as site:
        site.serve_manifest(PRIVATE_KEY)
        reformatted = json.dumps(json.loads(manifest_body()), indent=2).encode()
        site.serve(
            MANIFEST_PATH + ".sig", sign_statement(PRIVATE_KEY, reformatted).encode(), "text/plain"
        )
        with pytest.raises(ManifestError, match="signature"):
            fetch_platform_manifest(site.manifest_url, PUBLIC_KEY)

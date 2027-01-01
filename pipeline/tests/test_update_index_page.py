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

"""The files a package index lists for the platform, read from its JSON and its HTML page.

The update check and scripts/release-platform-manifest.py share this reader.
"""

import pytest
from packaging.version import Version

from artalized_pipeline.update_index_page import read_index_files
from tests._update_site import update_site

_DIGEST = "ab" * 32
_WHEEL, _SDIST = "artalized-0.2.0-py3-none-any.whl", "Artalized-0.3.0.tar.gz"
_HTML = f"""<!DOCTYPE html><html><body>
<a href="../../files/{_WHEEL}#sha256={_DIGEST}">{_WHEEL}</a>
<a href="../../files/{_SDIST}" data-yanked="" data-requires-python="&gt;=3.12">{_SDIST}</a>
<a href="../../files/other-9.0.0.tar.gz">other</a><a href="../">up</a>
</body></html>"""
_FILES = [
    {"filename": _WHEEL, "url": f"../../files/{_WHEEL}", "hashes": {"sha256": _DIGEST}},
    {
        "filename": _SDIST,
        "url": f"../../files/{_SDIST}",
        "hashes": {},
        "yanked": "",
        "requires-python": ">=3.12",
    },
    {"filename": "other-9.0.0.tar.gz", "url": "../../files/other-9.0.0.tar.gz", "hashes": {}},
]


@pytest.mark.parametrize("form", ["json", "html"])
def test_both_forms_of_the_page_give_the_same_files(form):
    with update_site() as site:
        site.serve_json_index("/simple", _FILES)
        if form == "html":
            site.serve("/simple/artalized/", _HTML.encode())
        files = read_index_files(f"{site.base_url}/simple", timeout_seconds=5)
        base_url = site.base_url
    wheel, sdist = files
    assert (wheel.filename, wheel.version, wheel.yanked) == (_WHEEL, Version("0.2.0"), False)
    assert (wheel.url, wheel.sha256) == (f"{base_url}/files/{_WHEEL}", _DIGEST)
    assert {str(tag) for tag in wheel.tags} == {"py3-none-any"}
    assert (sdist.version, sdist.yanked, sdist.sha256) == (Version("0.3.0"), True, None)
    assert (sdist.requires_python, sdist.tags) == (">=3.12", None)

#!/usr/bin/env python3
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

"""Project the pipeline authoring handbook into the ``artalized`` pack.

Build tooling, not engine code. ``doc/pipeline-authoring.md`` is the single authored copy of the
handbook. An agent node runs in the user's workspace and cannot read the repository's ``doc/``
directory, so the pack ships a generated copy beside its other artifacts
(``packs/artalized/docs/pipeline-authoring.md``). The copy is the authored text under a generated
header, never edited by hand; ``pipeline/tests/test_pack_handbook_projection.py`` fails when it
drifts from its source, the way the optimizer's ``context.md`` projection does.

The pipeline schema travels the same way (``packs/artalized/docs/pipeline.schema.json``): the
pipeline generator reads both, and a user's project holds neither.

Run without arguments to rewrite the copies, or with ``--check`` to exit non-zero when one is stale.
"""

import argparse
import re
import sys
from pathlib import Path

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
HANDBOOK_SOURCE = _REPOSITORY_ROOT / "doc" / "pipeline-authoring.md"
HANDBOOK_PACK_COPY = _REPOSITORY_ROOT / "packs" / "artalized" / "docs" / "pipeline-authoring.md"
SCHEMA_SOURCE = (
    _REPOSITORY_ROOT / "pipeline/artalized_pipeline/templates/artalized/schemas/pipeline.schema.json"
)
SCHEMA_PACK_COPY = HANDBOOK_PACK_COPY.with_name("pipeline.schema.json")

_HEADER = (
    "<!-- Generated from doc/pipeline-authoring.md by tools/project_pack_handbook.py. Do not edit\n"
    "     by hand: edit the source and regenerate. A relative link to another repository file does\n"
    "     not resolve beside this file, so it is written out as its text followed by the repository\n"
    "     path; links to a section of this document keep working. -->\n\n"
)

_FENCE_LINE = re.compile(r"^\s*(```|~~~)")
_INLINE_CODE_SPAN = re.compile(r"`[^`]*`")
_INLINE_LINK = re.compile(r"(?<!!)\[([^\]]+)\]\(([^)\s]+)\)")
_URL_SCHEME = re.compile(r"^(?:[a-zA-Z][a-zA-Z0-9+.-]*:|//)")
_PLACEHOLDER = "\x00{index}\x00"


def _repository_path_of(target: str) -> str | None:
    """Return the repository-relative path a relative link names from the source, or None when it leaves the repository."""
    resolved = (HANDBOOK_SOURCE.parent / target).resolve()
    repository_path = None
    if resolved.is_relative_to(_REPOSITORY_ROOT):
        repository_path = resolved.relative_to(_REPOSITORY_ROOT).as_posix()
        if target.endswith("/"):
            repository_path += "/"
    return repository_path


def _restore_code_spans(text: str, protected_spans: list[str]) -> str:
    """Return the text with every placeholder replaced by the inline code span it stands for."""
    restored = text
    for index, span in enumerate(protected_spans):
        restored = restored.replace(_PLACEHOLDER.format(index=index), span)
    return restored


def _rewrite_link(match: re.Match[str], protected_spans: list[str]) -> str:
    """Return the link unchanged when it resolves beside the pack copy, else its text followed by the repository path."""
    text, destination = match.group(1), match.group(2)
    path_part, separator, fragment = destination.partition("#")
    unchanged = (
        not path_part
        or _URL_SCHEME.match(destination) is not None
        or (HANDBOOK_PACK_COPY.parent / path_part).exists()
    )
    repository_path = None if unchanged else _repository_path_of(path_part)
    rewritten = match.group(0)
    if repository_path is not None:
        named_path = repository_path + separator + fragment
        text_without_code_marks = _restore_code_spans(text, protected_spans).replace("`", "")
        restates_path = text_without_code_marks in (named_path, repository_path)
        rewritten = text if restates_path else f"{text} (`{named_path}`)"
    return rewritten


def _rewrite_links_of_line(line: str) -> str:
    """Rewrite the links of one prose line, leaving inline code spans untouched."""
    protected_spans: list[str] = []

    def protect(match: re.Match[str]) -> str:
        protected_spans.append(match.group(0))
        return _PLACEHOLDER.format(index=len(protected_spans) - 1)

    prose = _INLINE_CODE_SPAN.sub(protect, line)
    rewritten = _INLINE_LINK.sub(lambda match: _rewrite_link(match, protected_spans), prose)
    return _restore_code_spans(rewritten, protected_spans)


def rewrite_relative_links(source_text: str) -> str:
    """Return the text with every relative link that cannot resolve beside the pack copy written out as plain text."""
    rewritten_lines: list[str] = []
    inside_fence = False
    for line in source_text.split("\n"):
        if _FENCE_LINE.match(line):
            inside_fence = not inside_fence
        rewritten_lines.append(line if inside_fence or _FENCE_LINE.match(line) else _rewrite_links_of_line(line))
    return "\n".join(rewritten_lines)


def project_handbook(source_text: str) -> str:
    """Return the pack copy of the handbook: a generated header over the authored text, its dead links written out."""
    return _HEADER + rewrite_relative_links(source_text)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Write nothing; exit 1 when a committed pack copy differs from its projection",
    )
    args = parser.parse_args()

    projections = {
        HANDBOOK_PACK_COPY: project_handbook(HANDBOOK_SOURCE.read_text(encoding="utf-8")),
        SCHEMA_PACK_COPY: SCHEMA_SOURCE.read_text(encoding="utf-8"),
    }
    if args.check:
        stale = [path for path, text in projections.items() if not _holds(path, text)]
        for path in stale:
            print(
                f"{path.relative_to(_REPOSITORY_ROOT)} is stale: run tools/project_pack_handbook.py",
                file=sys.stderr,
            )
        return 1 if stale else 0

    for path, text in projections.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        print(f"wrote {path}")
    return 0


def _holds(path: Path, text: str) -> bool:
    return path.is_file() and path.read_text(encoding="utf-8") == text


if __name__ == "__main__":
    sys.exit(main())

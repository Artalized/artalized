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

"""A review gate as the terminal shows and decides it.

A ``type: review`` node asks for an approval or a rejection of another node's
output. The server carries what is reviewed in the turn's ``review`` content
block and takes the decision through ``hitl.review.decide``, never as free text.
"""

import json

from artalized_cli.client import RequestCapableClient

REVIEW_BLOCK_TYPE = "review"

DECISION_APPROVED = "approved"
DECISION_REJECTED = "rejected"

_DECIDE_RESPONSE_TYPES: tuple[str, ...] = ("hitl.review.decide_ok", "error")

#: More lines than this are not printed at once before the question.
_LONG_REVIEW_LINES = 40

_DECISION_BY_ANSWER: dict[str, str] = {
    "a": DECISION_APPROVED,
    "approve": DECISION_APPROVED,
    "approved": DECISION_APPROVED,
    "y": DECISION_APPROVED,
    "yes": DECISION_APPROVED,
    "r": DECISION_REJECTED,
    "reject": DECISION_REJECTED,
    "rejected": DECISION_REJECTED,
    "n": DECISION_REJECTED,
    "no": DECISION_REJECTED,
}


def review_block(content_blocks: list[dict]) -> dict | None:
    """The turn's ``review`` block, or ``None`` when the turn is not a review."""
    for block in content_blocks:
        if isinstance(block, dict) and block.get("type") == REVIEW_BLOCK_TYPE:
            return block
    return None


def parse_decision(answer: str) -> str | None:
    """The decision a typed answer names, or ``None`` when it names neither."""
    return _DECISION_BY_ANSWER.get(answer.strip().lower())


def format_review(review: dict) -> str:
    """What the reviewer decides on: the producer's output and the files it declares."""
    sections: list[str] = []
    output = review.get("in_band_output")
    if isinstance(output, str) and output.strip():
        sections.append(_format_output(output))
    paths = review.get("out_of_band_paths") or []
    if paths:
        sections.append("\n".join(["files to look at:", *(f"  {path}" for path in paths)]))
    if not sections:
        sections.append("(the node produced no output to show)")
    return "\n\n".join(sections)


def split_long_review(shown: str) -> tuple[str, str]:
    """The part of a review to print at once and the rest, empty when all of it fits.

    A proposal starts with what is decided and goes on with its details. Printing all of it pushes
    the start off the screen right before the question, so a long one is cut at its "Details" heading,
    or else where a section or a paragraph begins.
    """
    lines = shown.split("\n")
    if len(lines) <= _LONG_REVIEW_LINES:
        return shown, ""
    candidates = range(_LONG_REVIEW_LINES // 4, _LONG_REVIEW_LINES)
    details = [index for index in candidates if lines[index].startswith("## Details")]
    headings = [index for index in candidates if lines[index].startswith("#")]
    paragraphs = [index + 1 for index in candidates if not lines[index].strip()]
    cut = max(details or headings or paragraphs or [_LONG_REVIEW_LINES])
    return "\n".join(lines[:cut]).rstrip(), "\n".join(lines[cut:])


def readable_result(result: str) -> str:
    """A run's result as a person reads it: a result with one named text is that text."""
    try:
        document = json.loads(result)
    except ValueError:
        return result
    if isinstance(document, dict) and len(document) == 1:
        (value,) = document.values()
        if isinstance(value, str):
            return value
    return result


def _format_output(output: str) -> str:
    """A typed output as one block per key; any other output as it is."""
    try:
        document = json.loads(output)
    except ValueError:
        return output.strip("\n")
    if not isinstance(document, dict) or not document:
        return output.strip("\n")
    return "\n".join(_format_field(key, value) for key, value in document.items())


def _format_field(key: str, value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, indent=2, ensure_ascii=False)
    if "\n" in text:
        return f"{key}:\n{text.rstrip()}\n"
    return f"{key}: {text}"


async def send_review_decision(
    client: RequestCapableClient,
    run_id: str,
    node_run_id: str,
    decision: str,
    feedback: str | None,
    *,
    timeout: float,
) -> dict:
    """Send ``hitl.review.decide`` and return the server's reply."""
    request: dict = {
        "type": "hitl.review.decide",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "decision": decision,
    }
    if feedback:
        request["feedback"] = feedback
    return await client.request(request, expected_types=_DECIDE_RESPONSE_TYPES, timeout=timeout)

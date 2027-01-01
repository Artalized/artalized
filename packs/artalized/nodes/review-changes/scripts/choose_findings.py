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

"""Ask which of the checked findings to fix, and ask again until the answer is clear.

The answer is ``all``, ``none`` or finding numbers such as ``1,3``. A closed input answers every
question with an empty line, so the third empty answer in a row means ``none``. Typed output:
``selected``, the chosen numbers.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path

POLL_SECONDS = 0.1
EMPTY_ANSWER_LIMIT = 3


def parse_answer(answer: str, count: int) -> list[int] | None:
    """Return the chosen finding numbers, or None when the answer is not understood."""
    text = answer.strip().lower()
    if text in ("all", "none"):
        return list(range(1, count + 1)) if text == "all" else []
    if not re.fullmatch(r"\d+([\s,]+\d+)*", text):
        return None
    numbers = sorted({int(number) for number in re.findall(r"\d+", text)})
    return numbers if all(1 <= number <= count for number in numbers) else None


def ask(prompt: str) -> str:
    dialog = Path(os.environ["ARTALIZED_DIALOG_DIR"])
    request = dialog / "request.json"
    response = dialog / "response.json"
    draft = dialog / "request.json.tmp"
    draft.write_text(json.dumps({"prompt": prompt, "type": "text"}), encoding="utf-8")
    draft.rename(request)
    while not response.exists():
        time.sleep(POLL_SECONDS)
    answer = json.loads(response.read_text(encoding="utf-8"))["response"]
    response.unlink()
    return str(answer)


def choose(first_prompt: str, question: str, count: int) -> list[int]:
    prompt = first_prompt
    empty_answers = 0
    selected = None
    while selected is None:
        answer = ask(prompt)
        empty_answers = 0 if answer.strip() else empty_answers + 1
        selected = [] if empty_answers == EMPTY_ANSWER_LIMIT else parse_answer(answer, count)
        prompt = f"That is not one of 1 to {count}, all or none. {question}"
    return selected


def main() -> int:
    inputs = json.loads(Path(os.environ["ARTALIZED_INPUT_FILE"]).read_text(encoding="utf-8"))
    count = int(inputs["count"])
    question = "Which should be fixed? Type numbers such as 1,3, or all, or none."
    selected = choose(f"\n{inputs['menu']}\n\n{question}", question, count)
    Path(os.environ["ARTALIZED_OUTPUT_FILE"]).write_text(
        json.dumps({"selected": selected}), encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

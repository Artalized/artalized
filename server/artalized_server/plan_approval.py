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

"""What an approval of a stored spending plan may ask for (REQ-PIPELINE-109, REQ-PIPELINE-152).

A deep audit and an audit patch are both paid for only after a person approved a plan. The person
may leave planned entries out and may lower the cap, never raise it above the estimate.
"""

from __future__ import annotations


class ApprovalProblem(ValueError):
    """The approval is refused; `field` names the argument at fault, None the plan itself."""

    def __init__(self, field: str | None, message: str) -> None:
        super().__init__(message)
        self.field = field


def key_list_problem(value: object, key_names: str) -> str | None:
    """Why a request's optional list of keys is malformed; None when it is not.

    `key_names` says in the message what the keys are, in the plural.
    """
    valid = value is None or (
        isinstance(value, list) and all(isinstance(entry, str) and entry for entry in value)
    )
    return None if valid else f"a list of {key_names} (non-empty strings) is expected"


def checked_approval(
    status: str,
    estimates: dict[str, int],
    drop: list[str] | None,
    cap_tokens: int | None,
    *,
    entry_name: str,
    key_names: str,
) -> tuple[list[str], list[str]]:
    """Check an approval against a plan; return the keys it drops and the keys that remain.

    `estimates` holds the planned tokens by the key `drop` names, `entry_name` says in a
    message what such a key stands for, and `key_names` what the keys are, in the plural.

    Raises:
        ApprovalProblem: the plan is not proposed, `drop` is malformed, names an entry the plan
            lacks or leaves none, or `cap_tokens` is malformed or above the estimate.
    """
    if status != "proposed":
        raise ApprovalProblem(
            None, f"the plan is {status}, not proposed; only a proposed plan is approved"
        )
    problem = key_list_problem(drop, key_names)
    if problem is not None:
        raise ApprovalProblem("drop", f"drop: {problem}")
    dropped = list(dict.fromkeys(drop or []))
    unknown = [key for key in dropped if key not in estimates]
    if unknown:
        raise ApprovalProblem("drop", f"the plan does not contain {entry_name}(s): {unknown}")
    remaining = [key for key in estimates if key not in dropped]
    if not remaining:
        raise ApprovalProblem("drop", f"the plan has no {entry_name} left")
    if cap_tokens is not None:
        estimate = sum(estimates.values())
        if isinstance(cap_tokens, bool) or not isinstance(cap_tokens, int) or cap_tokens < 0:
            raise ApprovalProblem("cap_tokens", "cap_tokens is a non-negative integer")
        if cap_tokens > estimate:
            raise ApprovalProblem(
                "cap_tokens",
                f"cap_tokens {cap_tokens} is above the plan's estimate of {estimate} tokens; "
                "an approval can only lower the cap",
            )
    return dropped, remaining

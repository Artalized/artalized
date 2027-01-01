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

"""Confusable catalog-entry name detection, for anti-typosquatting (AC-003).

Two entry names are treated as "confusably similar" when, after folding away
formatting differences and a handful of commonly-swapped lookalike
characters, they are either identical or close enough in edit distance that
a reader skimming search results could mistake one for the other. This is a
deliberately small, dependency-free heuristic -- no Unicode confusables
database, no external library -- sized to the catalog's plain-text `name`
field rather than to the general internationalized-domain-name problem.
"""

_SEPARATOR_CHARS = str.maketrans("", "", "-_. ")
_LOOKALIKE_SUBSTITUTIONS = str.maketrans(
    {
        "0": "o",
        "1": "l",
        "3": "e",
        "5": "s",
        "8": "b",
        "$": "s",
        "@": "a",
    }
)

# Names normalize to <= this many characters use the tighter distance budget:
# a single-character change already rewrites a large fraction of a short name.
_SHORT_NAME_LENGTH = 6
_SHORT_NAME_DISTANCE_BUDGET = 1
_LONG_NAME_DISTANCE_BUDGET = 2


def normalize_for_similarity(name: str) -> str:
    """Fold *name* to the form confusable-name comparison works on.

    Lowercases, strips separator characters, and maps a handful of digits and
    symbols to the letters they visually resemble, so ``branch-ops``,
    ``branch_ops`` and ``branch0ps`` all normalize to the same string.
    """
    lowered = name.strip().lower()
    substituted = lowered.translate(_LOOKALIKE_SUBSTITUTIONS)
    return substituted.translate(_SEPARATOR_CHARS)


def _levenshtein_distance(left: str, right: str) -> int:
    """Standard single-row dynamic-programming edit distance."""
    if left == right:
        return 0
    if not left:
        return len(right)
    if not right:
        return len(left)

    previous_row = list(range(len(right) + 1))
    for i, left_char in enumerate(left, start=1):
        current_row = [i]
        for j, right_char in enumerate(right, start=1):
            insert_cost = current_row[j - 1] + 1
            delete_cost = previous_row[j] + 1
            substitute_cost = previous_row[j - 1] + (left_char != right_char)
            current_row.append(min(insert_cost, delete_cost, substitute_cost))
        previous_row = current_row
    return previous_row[-1]


def is_confusable_name(candidate: str, existing: str) -> bool:
    """True when *candidate* is confusably similar to an already-listed *existing* name.

    Identical after normalization is always confusable (this also catches a
    plain exact-name collision, the most confusable case there is). Otherwise
    the two normalized forms must fall within a length-scaled edit-distance
    budget -- tighter for short names, where a single edit already changes
    most of the string.
    """
    normalized_candidate = normalize_for_similarity(candidate)
    normalized_existing = normalize_for_similarity(existing)
    if normalized_candidate == normalized_existing:
        return True

    longer_length = max(len(normalized_candidate), len(normalized_existing))
    budget = (
        _SHORT_NAME_DISTANCE_BUDGET
        if longer_length <= _SHORT_NAME_LENGTH
        else _LONG_NAME_DISTANCE_BUDGET
    )
    return _levenshtein_distance(normalized_candidate, normalized_existing) <= budget

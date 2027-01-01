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

"""Tests for confusable-name detection (AC-003)."""

from artalized_catalog.similarity import is_confusable_name, normalize_for_similarity


def test_normalize_strips_separators():
    assert normalize_for_similarity("branch-ops") == normalize_for_similarity("branch_ops")
    assert normalize_for_similarity("branch ops") == normalize_for_similarity("branchops")


def test_normalize_folds_lookalike_characters():
    assert normalize_for_similarity("branch0ps") == normalize_for_similarity("branchops")
    assert normalize_for_similarity("he11o") == normalize_for_similarity("hello")


def test_normalize_lowercases():
    assert normalize_for_similarity("Branch-Ops") == normalize_for_similarity("branch-ops")


def test_identical_name_is_confusable():
    assert is_confusable_name("branch-ops", "branch-ops") is True


def test_separator_only_variant_is_confusable():
    assert is_confusable_name("branch0ps", "branch-ops") is True
    assert is_confusable_name("branchops", "branch-ops") is True


def test_single_substitution_typo_is_confusable_for_short_name():
    # Single-character substitution on a short (<=6 normalized characters) name:
    # edit distance 1, within the tight budget.
    assert is_confusable_name("widgey", "widget") is True


def test_adjacent_transposition_on_a_long_name_is_confusable():
    # "branch-ops" -> "brnach-ops" swaps two adjacent letters (edit distance 2
    # under plain Levenshtein); the combined normalized length exceeds the
    # short-name cutoff, so the wider budget of 2 catches it.
    assert is_confusable_name("brnach-ops", "branch-ops") is True


def test_adjacent_transposition_on_a_short_name_exceeds_the_tight_budget():
    # The same transposition shape on a name whose normalized length is <= 6
    # costs 2, which exceeds the tight budget of 1 -- deliberately not flagged,
    # to avoid false positives on legitimately distinct short names.
    assert is_confusable_name("wigdet", "widget") is False


def test_unrelated_names_are_not_confusable():
    assert is_confusable_name("branch-ops", "widget-tools") is False
    assert is_confusable_name("artalized-server", "artalized-catalog") is False


def test_distinct_longer_names_within_reasonable_edit_distance_are_still_flagged():
    # Edit distance 2 on a long normalized name stays within the wider budget.
    assert is_confusable_name("branch-automation", "branch-autornation") is True


def test_clearly_different_but_similar_length_names_are_not_confusable():
    assert is_confusable_name("deploy-tools", "monitor-tools") is False

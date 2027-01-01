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

"""Declarative ``when`` gate expressions on pipeline nodes (REQ-PIPELINE-021,
REQ-EXTENSION-026, REQ-PIPELINE-142, REQ-PIPELINE-144).

A node may carry an optional ``when: <expr>`` field that gates the node on an
expression -- one comparison or a conjunction of comparisons -- evaluated at pipeline startup against a merged config
mapping: the pipeline's own declared config settings (REQ-PIPELINE-055
AC-001, ``<pipeline>.config.json``) shadow the project's
``.artalized/config.json`` (REQ-EXTENSION-034) -- the engine builds that
merge once (``_merged_when_config``) and this module never reads either
source itself, only the resulting mapping it is handed. A falsy gate skips
the node and, by default, prunes every transitive downstream descendant in
the engine -- the node's ``when_false`` sibling controls which (REQ-PIPELINE-086):
absent or ``"prune"`` keeps that pruning behaviour; ``"continue"`` skips only
this node, resolves its declared outputs to type-appropriate empty values,
and lets its consumers run as though it had completed normally. ``when_false``
is parsed and validated in ``engine.py`` alongside ``when``, not in this
module -- it carries no expression of its own to evaluate.

A second operand namespace, ``nodes.<node_id>.<output_key>``, names an
upstream node's typed output rather than a config key. It powers the
deterministic per-edge condition (REQ-EXTENSION-026 AC-001/AC-002): an
``input:`` map value of the object form ``{from: "...", when: "<expr>"}``
evaluated at edge-traversal time against the resolved value of that output,
not at startup and not against config. This module stays value-in/bool-out
for both namespaces -- it never reaches into engine or config state itself,
only into the mapping or value it is handed -- so the same helpers serve
startup config gates, edge-traversal evaluation (task-03), and static path
enumeration (task-05) without an engine run.

Grammar (conjunction only; REQ-PIPELINE-142):

    <expr>    ::= <clause> ( "&&" <clause> )*            # every clause must hold
    <clause>  ::= <operand>                             # truthy check
                | <operand> <op> <literal>               # scalar comparison
    <operand> ::= "config." <setting_id>                 # a declared or project config setting
                | "nodes." <node_id> "." <key>            # an upstream node's typed output
    <op>      ::= "==" | "!=" | ">" | "<" | ">=" | "<="
    <literal> ::= <number> | <boolean> | <string>
    <string>  ::= "'" ... "'" | '"' ... '"'             # quotes are required
    <boolean> ::= "true" | "false"
    <setting_id> ::= <name> ( "." <name> )*              # a setting id, dotted ids included
    <key>     ::= [A-Za-z_][A-Za-z0-9_]*                # an output key of an upstream node
    <name>    ::= [A-Za-z_][A-Za-z0-9_]*
    <node_id> ::= [A-Za-z_][A-Za-z0-9_]*                # a pipeline node id

The evaluator reads the merged config mapping (the ``config.`` namespace) or a single
resolved node output value (the ``nodes.`` namespace). A setting id is the key the
mapping holds it under, whole: ``config.git.remote_provider`` reads the one setting
declared as ``git.remote_provider``, the same dotted id a prompt region condition and a
``${config.git.remote_provider}`` reference name (REQ-PIPELINE-143, REQ-PIPELINE-144), so
a pipeline declares a setting once. The engine-provided ``engine.*`` settings are read
the same way (REQ-PIPELINE-144). String literals must be quoted so they are never ambiguous with
the boolean keywords or with a bare number. ``&&`` is the only combinator: a
``&&`` inside a quoted string literal is part of the literal, and ``||``,
parentheses and ``!`` are rejected at parse time. The one grammar, parser and
evaluator serve the node ``when:`` gate, the edge ``when`` and ``retry.when``;
which namespaces a site admits is that site's rule (the engine checks it), not
the grammar's. A false conjunction is exactly a false single gate: the
conjunction is one expression with one outcome, so the ``when_false`` pruning
semantics never see its clauses.
"""

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

from . import output_schema

# Namespace names for a parsed expression's left operand.
NAMESPACE_CONFIG = "config"
NAMESPACE_NODES = "nodes"

# Recognised comparison operators. Two-character operators are listed first so
# the alternation prefers ``>=`` over ``>`` (regex alternation is left-greedy on
# order, not length).
_OPERATORS = ("==", "!=", ">=", "<=", ">", "<")

# JSON scalar kinds the gate understands. A config value that is an object,
# array, or null is "other" -- a comparison against it is a type mismatch.
_KIND_BOOLEAN = "boolean"
_KIND_NUMBER = "number"
_KIND_STRING = "string"
_KIND_OTHER = "other"

_SETTING_ID = r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*"

_WHEN_RE = re.compile(
    rf"^\s*config\.(?P<key>{_SETTING_ID})\s*"
    r"(?:(?P<op>==|!=|>=|<=|>|<)\s*(?P<literal>.+?))?\s*$"
)

_NODE_WHEN_RE = re.compile(
    r"^\s*nodes\.(?P<node_id>[A-Za-z_][A-Za-z0-9_]*)\.(?P<key>[A-Za-z_][A-Za-z0-9_]*)\s*"
    r"(?:(?P<op>==|!=|>=|<=|>|<)\s*(?P<literal>.+?))?\s*$"
)


class WhenExpressionError(ValueError):
    """Raised when a ``when`` expression is syntactically invalid."""


@dataclass(frozen=True)
class WhenClause:
    """One comparison of a ``when`` expression.

    ``namespace`` is either :data:`NAMESPACE_CONFIG` (a bare ``config.<key>``
    clause, unchanged since REQ-PIPELINE-021) or :data:`NAMESPACE_NODES`
    (a ``nodes.<node_id>.<key>`` clause, REQ-EXTENSION-026); ``node_id``
    is set only for the latter. ``operator`` and ``literal`` are ``None`` for
    a bare truthy check. Otherwise ``operator`` is one of :data:`_OPERATORS`
    and ``literal`` is the parsed scalar (``bool``, ``int``/``float``, or
    ``str``) with ``literal_kind`` naming its JSON scalar type.

    ``resolved`` is set only on a ``config`` clause of an edge ``when`` or a
    ``retry.when`` once :func:`bind_config_clauses` has decided it against the
    run's merged config; it is the clause's outcome, which is fixed for the run.
    """

    raw: str
    key: str
    namespace: str = NAMESPACE_CONFIG
    node_id: str | None = None
    operator: str | None = None
    literal: str | int | float | bool | None = None
    literal_kind: str | None = None
    resolved: bool | None = None


@dataclass(frozen=True)
class WhenExpression:
    """A parsed ``when`` expression: one or more clauses that must all hold.

    A single comparison is a one-clause conjunction, so there is one shape and
    one evaluation path for every site that carries a ``when``.
    """

    raw: str
    clauses: tuple[WhenClause, ...]

    @property
    def config_clauses(self) -> tuple[WhenClause, ...]:
        """The ``config.<key>`` clauses, decided against the merged config."""
        return tuple(clause for clause in self.clauses if clause.namespace == NAMESPACE_CONFIG)

    @property
    def node_clauses(self) -> tuple[WhenClause, ...]:
        """The ``nodes.<id>.<key>`` clauses, decided against an upstream node's output."""
        return tuple(clause for clause in self.clauses if clause.namespace == NAMESPACE_NODES)

    @property
    def node_refs(self) -> tuple[tuple[str, str], ...]:
        """The ``(node_id, key)`` of every node-output clause: this expression's scheduling reads."""
        return tuple((clause.node_id, clause.key) for clause in self.node_clauses)

    @property
    def node_id(self) -> str | None:
        """The upstream node the first node-output clause reads, ``None`` with none.

        An edge ``when`` and a ``retry.when`` are validated at startup to read
        one node only, so for them this names the producer of every clause.
        """
        node_clauses = self.node_clauses
        return node_clauses[0].node_id if node_clauses else None


def _parse_literal(token: str) -> tuple[object, str]:
    """Parse a literal token into ``(value, kind)`` or raise.

    Booleans are the JSON keywords ``true``/``false``; strings must be quoted
    with single or double quotes; anything else is parsed as a number.
    """
    if token == "true":
        return True, _KIND_BOOLEAN
    if token == "false":
        return False, _KIND_BOOLEAN
    if len(token) >= 2 and token[0] == token[-1] and token[0] in ("'", '"'):
        return token[1:-1], _KIND_STRING
    try:
        return int(token), _KIND_NUMBER
    except ValueError:
        pass
    try:
        return float(token), _KIND_NUMBER
    except ValueError as exc:
        raise WhenExpressionError(
            f"literal {token!r} must be a number, a boolean (true/false), or a quoted string"
        ) from exc


def _split_clauses(raw: str) -> list[str]:
    """Split ``raw`` on ``&&`` outside quoted string literals; reject ``||`` outside them.

    A quote opens a string literal that runs to the matching quote, so a
    ``&&`` or ``||`` written inside one belongs to the literal.
    """
    clauses: list[str] = []
    current: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(raw):
        char = raw[index]
        if quote is not None:
            current.append(char)
            if char == quote:
                quote = None
            index += 1
        elif char in ("'", '"'):
            quote = char
            current.append(char)
            index += 1
        elif raw.startswith("&&", index):
            clauses.append("".join(current))
            current = []
            index += 2
        elif raw.startswith("||", index):
            raise WhenExpressionError(
                f"'when' expression {raw!r} uses '||'; '&&' is the only supported "
                f"combinator (a disjunction is not supported)"
            )
        else:
            current.append(char)
            index += 1
    clauses.append("".join(current))
    return clauses


def parse_when_expression(raw: object) -> WhenExpression:
    """Parse a raw ``when`` value into a :class:`WhenExpression`.

    The value is one clause or several joined by ``&&``. Each clause tries the
    ``config.<key>`` namespace first (unchanged since REQ-PIPELINE-021, so
    every existing single-clause call site parses identically), then the
    ``nodes.<node_id>.<key>`` namespace (REQ-EXTENSION-026).

    Raises :class:`WhenExpressionError` on any syntax error: a non-string or
    empty value, ``||``, an empty clause, a malformed reference, or an
    unparseable literal. An error in one clause of a conjunction names that
    clause and the whole expression.
    """
    if not isinstance(raw, str) or not raw.strip():
        raise WhenExpressionError("'when' must be a non-empty string")
    clause_texts = _split_clauses(raw)
    is_conjunction = len(clause_texts) > 1
    clauses: list[WhenClause] = []
    for clause_text in clause_texts:
        try:
            clauses.append(_parse_clause(clause_text))
        except WhenExpressionError as exc:
            if not is_conjunction:
                raise
            raise WhenExpressionError(
                f"'when' expression {raw!r}: clause {clause_text.strip()!r}: {exc}"
            ) from exc
    return WhenExpression(raw=raw.strip(), clauses=tuple(clauses))


def _parse_clause(raw: str) -> WhenClause:
    """Parse one comparison into a :class:`WhenClause`."""
    if not raw.strip():
        raise WhenExpressionError("'when' has an empty clause around '&&'")
    match = _WHEN_RE.match(raw)
    if match is not None:
        return _build_clause(raw, namespace=NAMESPACE_CONFIG, match=match)
    match = _NODE_WHEN_RE.match(raw)
    if match is not None:
        return _build_clause(raw, namespace=NAMESPACE_NODES, match=match)
    raise WhenExpressionError(
        f"'when' expression {raw!r} is not valid; expected 'config.<setting_id>' "
        f"or 'nodes.<node_id>.<key>', optionally followed by "
        f"'<op> <literal>' where <op> is one of {list(_OPERATORS)}; "
        f"clauses combine only with '&&'"
    )


def _build_clause(raw: str, *, namespace: str, match: re.Match) -> WhenClause:
    """Build a :class:`WhenClause` from a matched namespace regex."""
    key = match.group("key")
    node_id = match.groupdict().get("node_id")
    operator = match.group("op")
    if operator is None:
        return WhenClause(raw=raw.strip(), key=key, namespace=namespace, node_id=node_id)
    literal_token = match.group("literal").strip()
    literal, literal_kind = _parse_literal(literal_token)
    return WhenClause(
        raw=raw.strip(),
        key=key,
        namespace=namespace,
        node_id=node_id,
        operator=operator,
        literal=literal,
        literal_kind=literal_kind,
    )


def config_value_kind(value: object) -> str:
    """Return the JSON scalar kind of a config value.

    ``bool`` is checked before ``int`` because ``bool`` is a subclass of
    ``int`` in Python and must not be classified as a number.
    """
    if isinstance(value, bool):
        return _KIND_BOOLEAN
    if isinstance(value, (int, float)):
        return _KIND_NUMBER
    if isinstance(value, str):
        return _KIND_STRING
    return _KIND_OTHER


def validate_when_expression(expr: WhenExpression, project_config: dict) -> str | None:
    """Validate the ``config`` clauses of ``expr`` against the merged config mapping.

    ``project_config`` here is the merged mapping the engine builds: the
    pipeline's own declared config settings shadowing the project's
    ``.artalized/config.json`` (see the module docstring). Node-output
    clauses are judged by :func:`validate_node_when_expression`, not here.

    Returns ``None`` when every config clause is valid, or a human-readable
    reason string (without a node prefix) for the first one that is not. A
    reason on a conjunction names the failing clause. Two failure modes exist:

    * the referenced key is absent from the merged mapping (AC-002); and
    * a comparison operand's config value type does not match the literal's
      scalar type (AC-001a) -- no runtime coercion is performed.
    """
    for clause in expr.config_clauses:
        reason = _validate_config_clause(clause, project_config)
        if reason is not None:
            return reason if len(expr.clauses) == 1 else f"clause {clause.raw!r} {reason}"
    return None


def _validate_config_clause(clause: WhenClause, project_config: dict) -> str | None:
    """Return why one ``config`` clause is invalid against the merged mapping, or ``None``."""
    if clause.key not in project_config:
        return (
            f"references config key '{clause.key}' which is not present in "
            f"the pipeline's declared config settings or in "
            f".artalized/config.json"
        )
    if clause.operator is None:
        return None
    stored_kind = config_value_kind(project_config[clause.key])
    if stored_kind != clause.literal_kind:
        return (
            f"compares config key '{clause.key}' (type {stored_kind}) against a "
            f"{clause.literal_kind} literal; operand types must match "
            f"(no runtime coercion)"
        )
    return None


def _apply_operator(operator: str | None, value: object, literal: object) -> bool:
    """Apply a validated ``when`` operator between a value and a literal.

    The single owner of the operator semantics shared by the ``config.`` and
    ``nodes.<id>.<key>`` namespaces: :func:`evaluate_when_expression` and
    :func:`evaluate_node_when_expression` differ only in where the left
    operand comes from, and each previously carried its own verbatim copy of
    this ladder. ``operator is None`` is a bare reference, i.e. a truthiness
    test. The expression is assumed already validated, so the operator is
    one of the six recognised spellings and the operands are type-matched.
    """
    if operator is None:
        return bool(value)
    if operator == "==":
        return value == literal
    if operator == "!=":
        return value != literal
    if operator == ">":
        return value > literal
    if operator == "<":
        return value < literal
    if operator == ">=":
        return value >= literal
    return value <= literal


def evaluate_when_expression(
    expr: WhenExpression,
    project_config: Mapping[str, object],
    resolve_node_value: Callable[[str, str], object] | None = None,
) -> bool:
    """Evaluate a validated ``expr``: true only when every clause holds.

    The one evaluation path for every site that carries a ``when``. A
    ``config`` clause reads the merged config mapping, or its ``resolved``
    outcome when :func:`bind_config_clauses` already decided it for the run. A
    ``nodes`` clause reads ``resolve_node_value(node_id, key)``, the
    already-resolved typed value of that upstream output; the caller owns
    where it comes from, this module never reaches into engine state. A bare
    reference is a truthiness test, otherwise the operator is applied between
    the value and the literal. Clauses are decided left to right and the first
    false one decides the expression.

    The expression must have passed :func:`validate_when_expression` (and
    :func:`validate_node_when_expression` for its node clauses) first: a
    config key is assumed present and type-matched. A node clause with no
    ``resolve_node_value`` is a caller error and raises ``ValueError``.
    """
    return all(_clause_holds(clause, project_config, resolve_node_value) for clause in expr.clauses)


def _clause_holds(
    clause: WhenClause,
    project_config: Mapping[str, object],
    resolve_node_value: Callable[[str, str], object] | None,
) -> bool:
    """Decide one clause against its own namespace."""
    if clause.namespace == NAMESPACE_NODES:
        if resolve_node_value is None:
            raise ValueError(f"'when' clause {clause.raw!r} reads a node output but none was given")
        value = resolve_node_value(clause.node_id, clause.key)
    elif clause.resolved is not None:
        return clause.resolved
    else:
        value = project_config[clause.key]
    return _apply_operator(clause.operator, value, clause.literal)


def bind_config_clauses(
    expr: WhenExpression, merged_config: Mapping[str, object]
) -> WhenExpression:
    """Return ``expr`` with each ``config`` clause decided against ``merged_config``.

    A config clause is constant for a run, while an edge ``when`` or a
    ``retry.when`` is evaluated deep in the dispatch loop with no config
    mapping in reach. The engine binds them once at run start, so the
    dispatch-time evaluation is the same :func:`evaluate_when_expression` call
    a pure node-output expression takes. Returns ``expr`` itself when it has
    no config clause.
    """
    if not expr.config_clauses:
        return expr
    bound = tuple(
        replace(
            clause,
            resolved=_apply_operator(clause.operator, merged_config[clause.key], clause.literal),
        )
        if clause.namespace == NAMESPACE_CONFIG
        else clause
        for clause in expr.clauses
    )
    return replace(expr, clauses=bound)


def validate_node_when_expression(expr: WhenExpression, output_schema_for_node: dict) -> str | None:
    """Validate the ``nodes.<id>.<key>`` clauses of ``expr`` against their producer's output schema.

    ``output_schema_for_node`` is the ``{key: OutputField}`` output schema
    (:class:`output_schema.OutputField`, per :mod:`output_schema`) declared
    by the node the clauses name. Resolving *which* node's schema that is
    (edge/node-id wiring) and that every clause names that one node is the
    caller's concern -- this function only judges the operands against the
    schema it is handed.

    Mirrors the two failure modes of :func:`validate_when_expression`:

    * the referenced key is absent from ``output_schema_for_node`` (AC-002's
      "unknown key" failure mode); and
    * a comparison's literal does not fit the declared field's type, per
      :func:`output_schema.type_accepts_value` (operand kind mismatch) -- no
      runtime coercion is performed. An ``enum`` field accepts any scalar
      literal kind, matching :func:`output_schema.types_compatible`'s
      enum-as-string subtyping.

    Returns ``None`` when every node clause is valid, or a human-readable
    reason string (without a node prefix) for the first one that is not; the
    reason names the failing clause's ``nodes.<id>.<key>``.
    """
    for clause in expr.node_clauses:
        spec_field = output_schema_for_node.get(clause.key)
        if spec_field is None:
            return (
                f"references nodes.{clause.node_id}.{clause.key} which is not a "
                f"declared output of node '{clause.node_id}'"
            )
        if clause.operator is None:
            continue
        if not output_schema.type_accepts_value(spec_field.type, clause.literal):
            return (
                f"compares nodes.{clause.node_id}.{clause.key} (type {spec_field.type}) "
                f"against a {clause.literal_kind} literal; operand types must be "
                f"compatible (no runtime coercion)"
            )
    return None


def evaluate_node_when_expression(
    expr: WhenExpression, resolve_node_value: Callable[[str, str], object]
) -> bool:
    """Evaluate ``expr`` for a site that has no config mapping in reach.

    Every ``config`` clause must already be decided by
    :func:`bind_config_clauses`; an unbound one raises ``KeyError``. The
    expression must have passed :func:`validate_node_when_expression` first.
    """
    return evaluate_when_expression(expr, {}, resolve_node_value)


def holds_on_suppressed_producer(expr: WhenExpression) -> bool:
    """Decide ``expr`` for a producer that was suppressed and so never wrote a value.

    The producer's value is absent: a bare reference or an equality test is
    evaluated against it, and an operator that cannot compare an absent value
    (an ordered comparison) decides the condition false. Shared by the engine's
    suppression step and the stub-path simulator so both decide it alike.
    """
    try:
        return bool(evaluate_node_when_expression(expr, lambda _node_id, _key: None))
    except TypeError:
        return False

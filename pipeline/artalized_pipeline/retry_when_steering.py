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

"""The satisfy/violate convention for steering a forced bounded-retry path.

Two modules need it and must agree exactly: :mod:`runner`, which synthesizes a
stubbed node's typed output at dispatch, and :mod:`stub_paths`, which
enumerates the paths a stub run must cover. `stub_paths` previously reached
into `runner` for the private `_apply_forced_retry_when_value`, which coupled
path enumeration to dispatch internals with nothing enforcing that the two
change together. The convention is the shared concern, so it lives here and
both import it.
"""

from collections.abc import Mapping

from .models import PipelineConfig, RetryConfig
from .output_schema import OutputField
from .when_expr import WhenClause, WhenExpression

#: Operators this steering understands. The bounded-retry generator only ever
#: emits ``==``, and anything else is left alone rather than guessed at: this
#: module deliberately does not re-derive the full `when`-grammar comparison
#: semantics that :mod:`when_expr` owns.
STEERABLE_OPERATORS = ("==", "!=")

#: An ordering comparison against a numeric literal, mapped to the offset from
#: that literal of a value that satisfies it and of one that violates it.
#: Without it a forced ``"true"`` on ``score > 5`` synthesized ``0`` exactly
#: like ``"false"`` did, so the forced path was never actually taken.
_ORDERING_OFFSETS = {">": (1, 0), ">=": (0, -1), "<": (-1, 0), "<=": (0, 1)}

#: The one forced label that predicts the un-retried, condition-not-met
#: terminal. Every other label -- the retry decision's own ``retry-taken`` and
#: ``retry-exhausted``, and a conditional edge's ``true`` -- asks the same
#: question and is steered to satisfy the comparison.
VIOLATING_LABEL = "false"


def apply_forced_retry_when_value(
    retry: RetryConfig,
    forced_value: str,
    synthesized: dict[str, object],
    schema: Mapping[str, OutputField] | None = None,
) -> None:
    """Steer a retry-declaring node's synthesized schema to match a forced path label.

    REQ-EXTENSION-026: path enumeration forces this node along one of four
    aliased labels -- the retry decision's own ``"retry-taken"``/
    ``"retry-exhausted"`` (:func:`stub_paths._decision_points`) and, when this
    same node is also a conditional-edge producer over its own output, the
    edge condition's ``"true"``/``"false"`` -- all of which really ask the
    same question: does ``retry.when``'s key satisfy its comparison. Every
    label except :data:`VIOLATING_LABEL` is steered to satisfy it.

    Mutates *synthesized* in place. A key the node does not declare, or an
    operator outside :data:`STEERABLE_OPERATORS`, leaves it untouched.
    """
    apply_forced_when_value(retry.when, forced_value, synthesized, schema)


def primary_edge_condition(config: PipelineConfig, producer_id: str) -> WhenExpression | None:
    """The one edge condition a forced ``"true"``/``"false"`` label steers for ``producer_id``.

    A producer is usually read by several conditions over the same key, and
    they are rarely independent: a generated interaction gates its decline
    node on ``== 'decline'`` and every continuation on ``!= 'decline'``, an
    outcome-bearing script gates its halt on ``!= 'success'`` and each outcome
    arm on ``== '<outcome>'``. One concrete value decides all of them at once,
    so a forced label cannot "make every condition hold"; it steers exactly one
    -- the first one declared, in pipeline node order -- and every other
    condition is then whatever that one value makes it. Stub dispatch and path
    enumeration both pick it here, so the value a stubbed run synthesizes and
    the terminal the static simulator predicts for it always agree.
    """
    return next(
        (
            condition
            for consumer in config.nodes
            for condition in consumer.input_conditions.values()
            if condition.node_id == producer_id
        ),
        None,
    )


def apply_forced_when_value(
    when: WhenExpression,
    forced_value: str,
    synthesized: dict[str, object],
    schema: Mapping[str, OutputField] | None = None,
) -> None:
    """Steer ``synthesized`` to satisfy (or, for ``"false"``, violate) ``when``.

    The same convention serves a non-retry agent that only produces an edge
    condition over its own typed output (a generated ``runtime_gate``): path
    enumeration forces it along ``"true"``/``"false"`` and the stub must emit
    a schema-valid value that makes the consumer's condition come out that way.

    A conjunction (REQ-PIPELINE-142) holds only when every node-output clause
    does, so ``"true"`` steers every clause it can and ``"false"`` violates the
    first one it can, which falsifies the whole conjunction. Config clauses are
    constant for a run and are not steered.
    """
    satisfy = forced_value != VIOLATING_LABEL
    for clause in when.node_clauses:
        if clause.key not in synthesized:
            continue
        if _steer_clause(clause, satisfy, synthesized, schema) and not satisfy:
            return


def _steer_clause(
    clause: WhenClause,
    satisfy: bool,
    synthesized: dict[str, object],
    schema: Mapping[str, OutputField] | None,
) -> bool:
    """Steer ``synthesized[clause.key]`` for one clause; ``False`` when it is not steerable."""
    if _steer_ordering(clause, satisfy, synthesized):
        return True
    if clause.operator not in STEERABLE_OPERATORS:
        return False
    if clause.operator == "!=":
        satisfy = not satisfy
    literal = clause.literal
    field_spec = (schema or {}).get(clause.key)
    others = [
        value for value in (field_spec.values if field_spec is not None else ()) if value != literal
    ]
    if satisfy:
        synthesized[clause.key] = literal
    elif others:
        # An enum output only validates a declared value, so violate with another one.
        synthesized[clause.key] = others[0]
    elif isinstance(literal, str):
        synthesized[clause.key] = f"not-{literal}"
    elif isinstance(literal, bool):
        synthesized[clause.key] = not literal
    elif isinstance(literal, (int, float)):
        synthesized[clause.key] = literal + 1
    else:
        synthesized[clause.key] = None
    return True


def _steer_ordering(clause: WhenClause, satisfy: bool, synthesized: dict[str, object]) -> bool:
    """Steer an ordering comparison against a numeric literal; ``False`` when it is not one."""
    offsets = _ORDERING_OFFSETS.get(clause.operator) if clause.operator is not None else None
    literal = clause.literal
    if offsets is None or isinstance(literal, bool) or not isinstance(literal, (int, float)):
        return False
    satisfying_offset, violating_offset = offsets
    synthesized[clause.key] = literal + (satisfying_offset if satisfy else violating_offset)
    return True

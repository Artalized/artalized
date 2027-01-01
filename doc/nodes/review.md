# `review` node

## Purpose

A `review` node pauses a run for a human approve/reject decision on its single producer's
output — and/or the producer's declared out-of-band side effects — reusing the codebase's
existing HITL (`hitl_items`) pause/resume lifecycle. Approving forwards the producer's output
downstream unchanged, or the reviewer's own edit when the approval carries one; rejecting re-runs the producer directly with the human's feedback injected,
then re-opens a fresh review turn on the revised output. The DAG itself stays acyclic — only this
bounded, direct re-invocation loops.

## Properties

`review` nodes use the general `PipelineNode` fields
(`pipeline/artalized_pipeline/models.py`); the arity and loop-back rules are validated by
`engine.py::_parse_node` and `_validate_review_loop_back`.

| Property | Required | Type | Default | Validation | Honored on |
| --- | --- | --- | --- | --- | --- |
| `input` | Yes | map, exactly one entry | — | Must contain exactly one `${nodes.<producer>.<channel>}` reference to the producer node under review; zero, or more than one, node reference is a startup error even if the map itself has exactly one key; both checks run at parse time in `_parse_node` | both paths |
| — (producer-side) `produces` | No, declared on the **producer** node, not on `review` itself | map | `in_band: true`, no out-of-band paths | `OutputContract` — declares whether the producer's output is an in-band payload (`in_band`), out-of-band side effects (`out_of_band_paths`, a declared list of workspace paths), or both. The review surface renders whichever the producer declares | both paths |
| `side_effects` | No | `none` \| `workspace` \| `external` | `external` (a missing value resolves to it) | Must be one of the three values; any other value is refused at startup. Selects the environment a replay of this node's recorded execution runs in — see Gotchas | both paths |
| — (producer-side) `produces.decision_form` | No, declared on the **producer** node | map | absent | Names the producer's row-list output and which row keys the gate shows and lets the reviewer edit (see "Decision form" below); validated at startup by `parse_decision_form` and the producer's output schema | both paths |

### Reject loop-back constraint

The producer referenced by `input:` must be one of the node types the engine can directly
re-invoke on rejection (`_REVIEW_RERUNNABLE_PRODUCER_TYPES`): `agent`, `script`,
or `agent_router`. A `review` node whose producer is any other type (e.g.
`fan-out`, `merge`, `pipeline`, `watch`, `start`) is rejected at startup — those types are not
re-invocable through the direct-rerun path `execute_node`/`_dispatch_node` handle.

### Decision form

A producer whose typed output is a list of proposals can declare a `decision_form` under
`produces:` so the review gate shows one decision row per proposal instead of the raw output
(REQ-PIPELINE-129). The form maps keys of the producer's typed output onto the surface:

| Field | Required | Meaning |
| --- | --- | --- |
| `rows` | Yes | The producer output key holding the row list; it must be a typed output of type `list` |
| `label` | Yes | The row key holding each row's display title (a string) |
| `context` | Yes | The row key holding each row's supporting text (a string) |
| `choice.key` | Yes | The row key holding the selected choice |
| `choice.choices` | Yes | The closed, non-empty set of unique values the choice may take |
| `text_fields` | No | Row keys the reviewer may edit as free text (each a string, possibly empty) |
| `pictures` | No | The row key holding the pictures shown under the row, for looking at only (see below) |

`label`, `context`, `choice.key`, `pictures` and every text field must name distinct row keys. An unknown
key, a missing or non-string `rows`/`label`/`context`, a malformed `choice`, `text_fields` or
`pictures`, or a `rows` key that is not a declared `list` output is refused at startup. A `decision_form` also
requires `in_band: true` and a typed output declaration on the producer.

The value under the `pictures` key is a list, in the order the pictures are shown; a row without
pictures leaves the key out or gives an empty list. Each picture is an object of strings:

| Key | Required | Meaning |
| --- | --- | --- |
| `url` | Yes | The `http` or `https` address of the picture, or `""` for a picture that has none |
| `caption` | Yes | Where the picture stands, in a few words (`Step 2`) |
| `description` | No | What the picture shows |

The app shows each picture small, with its caption and description, and large when the reviewer
clicks it. A picture with no address, or one that does not load, is shown as one that cannot be
shown, never left out. The reviewer's app fetches the address itself, so its host sees that request:
a producer whose rows an agent writes should check the addresses by script before the gate opens.

## Lifecycle

1. Execution reaches the `review` node from its single producer, whose output has already
   completed.
2. The engine reads the producer's recorded output and declared `out_of_band_paths`, and creates
   a review HITL item (`create_review_hitl_item`) carrying both — this is the same
   `hitl_items` mechanism every other HITL pause in the codebase uses (dialog-channel pauses,
   `interactive: true` nodes), so it surfaces identically in the monitor.
3. The node's status transitions to `hitl_needed` and the run blocks at `wait_for_review_decision`
   until a human responds through the monitor.
4. **Approved** — the producer's output becomes the `review` node's own output unchanged, the
   node completes, and execution continues downstream.
4a. **Approved with an edit** (REQ-SERVER-041) — the decision carries the reviewer's own
   `edited_output`. For a producer with a typed output schema (agent contract `output`, script
   `outputs:`) it is a `{key: value}` object the server validated against that schema before
   resolving the item; otherwise it is a string. It becomes the `review` node's output (the JSON of a
   typed edit, the string itself otherwise), a typed edit also replaces the producer's stored typed
   outputs, the producer is **not** run again, and execution continues downstream. The review
   node's `node_runs` row records the edited output as its `output` and an `output_detail` of kind
   `review_edited_approval` carrying `original_output`, `edited_output` and `deciding_identity`.
4b. **Form validation** (REQ-PIPELINE-129) — when the producer declares a `decision_form`, its
   outputs are also checked against the form on node exit: each row needs a string label and
   context, a choice from the closed set and every text field as a string; pictures, where the form
   declares them, need the shape above. A mismatch fails the
   node with `output_validation_failed` whose `key` is the row path, for example
   `rows[1].decision`. The same checks run on an edited approval, which must additionally change
   only the choice and text fields of the producer's original rows.
5. **Rejected** — the producer is re-invoked directly with the human's feedback folded into its
   `additional_context` (for `agent`/`agent_router`) or delivered via `$ARTALIZED_ADDITIONAL_CONTEXT`
   (for `script`). Each reject attempt gets its own `node_runs` row
   (`<producer_key>__review_retry_<n>`), since the producer's original row already reached the
   terminal `completed` state and cannot be reused. The engine records the fresh output and loops
   back to step 2, opening a new review turn on the revised result.
6. This whole node blocks the run's single-threaded traversal exactly as any other
   `interactive: true` dialog pause already does — a concurrent run of this or another pipeline
   remains a separate process, which is where "the rest of the pipeline stays unblocked" is
   actually satisfied.

## Examples

Minimal isolated example — `produces:` with a declared out-of-band path, plus the review gate
itself (`packs/reference/pipelines/example-review.yaml`):

```yaml
pipeline:
  id: example-review
  pack: artalized/reference
  user_invocable: true

  nodes:
    begin:
      type: start
      run_lane: main

    draft:
      type: script
      label: "Draft a summary"
      script: 'echo "draft summary of the change"'
      input:
        upstream_output: "${nodes.begin.output}"

    apply_change:
      type: script
      label: "Apply the change"
      # Round-trips ARTALIZED_ADDITIONAL_CONTEXT so a rejection's feedback is
      # visible in the revised output on re-run.
      script: |
        if [ -n "$ARTALIZED_ADDITIONAL_CONTEXT" ]; then
          printf "revised change, feedback applied: %s" "$ARTALIZED_ADDITIONAL_CONTEXT"
        else
          printf "applied change v1"
        fi
      input:
        upstream_output: "${nodes.draft.output}"
      produces:
        in_band: true
        out_of_band:
          - "src/example_module.py"

    gate:
      type: review
      label: "Review the applied change"
      input:
        subject: "${nodes.apply_change.output}"

    announce:
      type: script
      label: "Announce the approved change"
      script: 'echo "approved: $(cat)"'
      input:
        upstream_output: "${nodes.gate.output}"
```

Decision form — a producer declaring one row per proposal, and the gate that reviews it:

```yaml
    propose:
      type: agent
      label: "Propose changes"
      produces:
        in_band: true
        decision_form:
          rows: proposals
          label: title
          context: rationale
          choice:
            key: decision
            choices: [apply, skip]
          text_fields: [comment]
      # The producer's typed output declares `proposals` as a list of
      # {title, rationale, decision, comment} objects.

    gate:
      type: review
      label: "Decide each proposal"
      input:
        subject: "${nodes.propose.output}"
```

## Gotchas / common misreads

- **`review` requires exactly one node reference in `input:`, not merely one map key.** A single
  key whose expression contains zero or more than one `${nodes.*}` token still fails validation —
  the engine counts actual node references, not input-map keys, because the runtime picks the
  producer via `next(iter(...))` on that reference set.
- **`produces:` (the output contract) is declared on the producer node, not on the `review`
  node itself.** The `review` node has no `produces:` field of its own — it only reads whatever
  its producer declared.
- **Not every node type can sit upstream of a `review` node.** Only `agent`, `script`,
  and `agent_router` producers support the reject loop-back re-run; a `fan-out`,
  `merge`, `pipeline`, `watch`, or `start` producer is rejected at startup, because there is no
  direct-rerun path for those types.
- **An edit is not a rejection.** An approval with `edited_output` records `review_edited_approval`
  on the review node's own row and runs the producer once; a rejection records
  `review_reject_rerun` on the producer's retry row and runs it again. The editor fix helper's
  `edited_content` loop-back is a rejection and keeps working. `edited_output` is refused with
  `invalid_edited_output` when it does not satisfy the producer's schema, and with `invalid_field`
  alongside a rejection or for a producer with no in-band output; a refusal leaves the gate open.
- **Each reject attempt gets a distinct `node_runs` row** (`<producer>__review_retry_<n>`) rather
  than overwriting the producer's original row — the D5 node-run state machine has no outgoing
  transition from `completed`, so a full per-attempt audit trail is kept instead of an in-place
  retry.
- **The feedback-injection channel depends on the producer's type**: `additional_context` for
  `agent`/`agent_router`, the `$ARTALIZED_ADDITIONAL_CONTEXT` environment variable for
  `script` — see those types' own docs for the mechanism.
- **This is structurally similar to, but distinct from, an `interactive: true` script/agent
  node.** Both pause via the same underlying HITL mechanism, but `review` is specifically an
  approve/reject gate on an upstream producer's output with a built-in reject-and-rerun loop;
  `interactive: true` is a general-purpose dialogue the node's own script/agent logic drives.
- **`side_effects` selects what a replay of this node may touch, and a missing value means `external`.**
  `none` replays in place. `workspace` replays in a throwaway worktree at the recorded
  execution-root commit with the recorded uncommitted diff applied. `external` never replays live:
  it uses only recorded responses or, for an agent node in a pipeline with a `mock` binding
  profile, that profile; otherwise the replay is refused. A `review` node is AI-bound, so a replay runs it N times per side (original definition and patched definition) and compares the two distributions.

  ```yaml
  nodes:
    summarise:
      type: review
      side_effects: workspace   # replays in a throwaway worktree, never the live checkout
  ```
- **A decision form has one closed choice set.** Every row draws its choice from the same
  `choice.choices` list; per-row choice sets are not expressible.
- **An edit may change only the choice and the declared text fields.** Adding, removing or
  reordering rows, or changing a row's label, context, pictures or any other key, is refused with
  `invalid_edited_output` (the item stays open). The edit is the producer's full typed output with
  only the row values changed.
- **Rejecting discards row edits.** A rejection carries feedback only; the producer re-runs and the
  next review turn starts from its fresh rows.
- **The `decision_form` key is absent from the review block when no form is declared.** A producer
  without one is reviewed exactly as before.

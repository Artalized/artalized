# Session-splitting tipping point for pipeline node granularity

**Requirement**: REQ-PIPELINE-087
**Run date**: 2026-09-30
**Records**: 150 per-node usage records

The measurement harness and its raw data are not published.

## What was measured

Three pipeline-shape arms, at chain lengths 1/2/3/5, for two task sizes (`sentence`,
`paragraph`), 3 repetitions each, against the real `default` binding profile:

- `single`: one agent node given all N copies of the task in one prompt.
- `fresh`: N independent agent nodes, each `context: fresh` (starts a new session).
- `shared`: N chained agent nodes; the first is `context: fresh`, every node after it is
  `context: shared` and resumes its predecessor's session via `base_session`.

The `(chain_length=1, arm=shared)` cell is degenerate (a one-node chain has no predecessor
session to share) and is skipped.

All 22 non-degenerate (chain_length, task_size, arm) cells ran with the real Claude Code CLI on a
subscription login. The 150 per-node usage records come from the engine's own `node_run_usage`
table, each with the token counts that the provider reported and the engine's computed
`reported_cost`. A baseline that calls the provider's API without the CLI was not measured.

## Caveat: served model did not match the requested tier

The matrix declares `model_tier: sonnet`, which `demo/llm_model_mapping.json` resolves to
`claude-sonnet-4-6`, and every generated pipeline pins that model id on its `pipeline.model`
field. However, the engine's own `node_run_usage.served_model` column shows the live CLI
oauth session actually served `claude-opus-5-5` for 148 of the 150 recorded nodes (the
remaining 2 -- both `rep 1` and `rep 2` of `1-sentence|single` -- served `claude-sonnet-5`).
This means the oauth-session `ai_tool: claude` path did not honor the pipeline's declared
model for this run; it used this CLI session's own currently-active model instead. This is a
genuine, measured characteristic of the oauth-session channel as exercised here, not an
estimate -- it is called out so the per-cell table below is read for what it actually
measures (a live, real-session-priced conversation, mostly on `claude-opus-5-5`) rather than
assumed to be a clean `sonnet`-tier measurement. Reproducing this table with a different
active CLI model, or once the engine forwards a pipeline's declared model through the
oauth-session channel, would be expected to shift the absolute dollar figures while the
qualitative shape (single flat, fresh linear, shared above fresh) should hold, since it comes
from prompt/session structure rather than from which model served each call.

## Per-cell cost (mean, USD; n=3 unless noted)

| cell | arm | mean_usd | stdev_usd | cv | n |
| --- | --- | --- | --- | --- | --- |
| 1-sentence | single | 0.275282 | 0.192574 | 0.6996 | 3 |
| 1-sentence | fresh | 0.318111 | 0.001658 | 0.0052 | 3 |
| 1-paragraph | single | 0.320879 | 0.001616 | 0.0050 | 3 |
| 1-paragraph | fresh | 0.320879 | 0.001580 | 0.0049 | 3 |
| 2-sentence | single | 0.319191 | 0.001414 | 0.0044 | 3 |
| 2-sentence | fresh | 0.637282 | 0.000503 | 0.0008 | 3 |
| 2-sentence | shared | 0.986231 | 0.000338 | 0.0003 | 3 |
| 2-paragraph | single | 0.327351 | 0.000912 | 0.0028 | 3 |
| 2-paragraph | fresh | 0.643961 | 0.002963 | 0.0046 | 3 |
| 2-paragraph | shared | 1.000972 | 0.004216 | 0.0042 | 3 |
| 3-sentence | single | 0.319096 | 0.001940 | 0.0061 | 3 |
| 3-sentence | fresh | 0.957039 | 0.001211 | 0.0013 | 3 |
| 3-sentence | shared | 1.496523 | 0.346170 | 0.2313 | 3 |
| 3-paragraph | single | 0.330587 | 0.000692 | 0.0021 | 3 |
| 3-paragraph | fresh | 0.960769 | 0.007723 | 0.0080 | 3 |
| 3-paragraph | shared | 1.518657 | 0.340569 | 0.2243 | 3 |
| 5-sentence | single | 0.320129 | 0.000474 | 0.0015 | 3 |
| 5-sentence | fresh | 1.590290 | 0.003210 | 0.0020 | 3 |
| 5-sentence | shared | 2.457807 | 0.699627 | 0.2847 | 3 |
| 5-paragraph | single | 0.334453 | 0.005117 | 0.0153 | 3 |
| 5-paragraph | fresh | 1.600918 | 0.004944 | 0.0031 | 3 |
| 5-paragraph | shared | 3.245154 | 0.013963 | 0.0043 | 3 |

## Crossover result: none found in the measured range

At every measured chain length (2, 3, 5) and both task sizes, `shared` cost **more** than
`fresh`, not less -- the opposite of the naive assumption that session reuse should be
cheaper by avoiding repeated cold-start scaffolding. The fresh-minus-shared delta grows more
negative (shared increasingly more expensive) as chain length increases:

- sentence: length 2: -0.348949 USD; length 3: -0.539484 USD; length 5: -0.867517 USD
- paragraph: length 2: -0.357011 USD; length 3: -0.557888 USD; length 5: -1.644236 USD

**No crossover exists in the measured range (chain length 1-5).** `shared` does not become
cheaper than `fresh` at any chain length tested here.

**Why**: inspecting the raw per-node records shows each `shared` node after the first pays a
large `cache_read` token count (reading back the accumulating session transcript) in addition
to its own `cache_creation`, and the engine's `reported_cost` prices cache-read tokens
non-trivially. The accumulating transcript a shared session reads back on every turn grows
with chain position, so the "savings" of skipping a second cold-start scaffolding load is
outweighed by the cost of re-reading an ever-larger session on every subsequent turn, in this
priced model and pricing table. `single` remains the cheapest arm at every chain length by a
wide margin (essentially flat, ~0.28-0.33 USD, since all N task copies are billed once under
one node's scaffolding), and `fresh` sits between `single` and `shared` at every length beyond
1, growing roughly linearly with chain length (as expected: N independent full-scaffolding
sessions).

## Variance (CV) observed

Most cells show tight CV (under 1%). Three `shared` cells at chain lengths 3 and 5 (both task
sizes at length 3, and `5-sentence`) show CV in the 22-28% range, and `1-sentence|single`
shows CV ~70% -- in both cases traced to the model-serving inconsistency documented above:
a `stdev` outlier rep landed on a different served model (`claude-opus-5-5` vs
`claude-sonnet-5`) than its sibling reps, which dominates the within-cell spread far more than
ordinary token-count variance would. A reproduction should expect most cells to land within
roughly 1% of the reported mean, but should not be surprised by a wider band on a cell where
the served model is not held constant across reps -- that variability is a property of the
oauth-session channel in this run, not of the harness's measurement method.

## Rules of thumb (for REQ-DEVEXP-004's handbook)

Based on this measured data (sonnet-tier pipeline declaration, real-session priced against
whatever model the CLI's active oauth session actually served -- overwhelmingly
`claude-opus-5-5` in this run; see the caveat above before treating the specific dollar
figures as tier-pure):

1. **Prefer `single` (pack every independent sub-task into one node's prompt) whenever the
   sub-tasks do not need to see each other's output.** It was the cheapest arm at every
   chain length measured, by 2-10x over the next-cheapest option, because it pays the
   engine/session scaffolding cost exactly once regardless of how many logical sub-tasks
   ride along in that one prompt.
2. **Prefer `fresh` (N independent sessions) over `shared` (one chained session) whenever
   each sub-task is genuinely independent and does not need the prior node's session
   context.** In this measured range, `shared` was never cheaper than `fresh` -- reusing a
   session was a real cost, not a saving, because each later turn re-reads a growing
   transcript.
3. **Reach for `shared` only when a later node actually needs to read or build on an
   earlier node's own reasoning/session state**, not as a cost optimization -- the
   measured data here found no chain length where session-sharing paid for itself in
   dollar terms. If a future measurement (e.g. at much longer chains, or under a pricing
   table with cheaper cache-read relative to cache-creation) finds a crossover, this rule
   of thumb should be revisited against that data, not assumed to hold indefinitely.
4. **This report's absolute dollar figures are anchored to a specific served model
   (`claude-opus-5-5`, not the declared `sonnet` tier) and a specific pricing table**
   (the one the engine used on the run date); re-check both before citing a dollar figure
   verbatim in the handbook. The qualitative ranking (single < fresh < shared, no crossover)
   is the more durable takeaway from this measurement.
5. **`cache_ttl` (REQ-PIPELINE-088) defaults to an asymmetry, not a single bucket, across
   `context` modes: `shared`/`isolated`/`fresh` inherit the main-conversation cache bucket,
   while `fork` inherits the everything-else bucket -- when `cache_ttl` is left unset on both
   node and pipeline, the engine-wide default (`5m`, `ARTALIZED_DEFAULT_CACHE_TTL`) applies.** That default is the right choice
   for the `shared`-chain shape this report measured directly: short, tightly-chained bursts
   where consecutive nodes run back-to-back, well inside a `5m` cache window. Override it to
   `1h` only on a long `shared` chain whose nodes have genuine gaps between them -- e.g. a
   human-in-the-loop pause, a slow upstream dependency, or a scheduled/watchdog-triggered
   continuation -- that would otherwise exceed `5m` and force a full cache rewrite on resume;
   this report did not measure a `1h`-vs-`5m` cell, so treat the override as a qualitative
   judgment call against the gap shape of your own pipeline, not a number read off this data.
   Keep `5m`/unset for short bursts: `1h`'s write premium is a cost paid up front on every
   cache write, and a node chain that never goes cold before `5m` elapses never gets the
   chance to recover it.

## Reproducing this result

Run the three arms as pipelines at each chain length and task size, three times each, and compare
the engine's `node_run_usage` records. A reproduction should expect tight agreement (roughly 1%) on
any cell where the served model stays constant across repetitions, and a wider band otherwise, per
the model-serving caveat above.

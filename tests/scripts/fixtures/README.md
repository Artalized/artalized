# Fixtures

## split_response_transcript.jsonl

Source: session `598691ac-12f6-461c-80f6-7038ebf449f3`, subagent transcript
`subagents/agent-a141e2686e5ef3235.jsonl`, project directory
`<claude-project-directory-for-the-bench-worktree>`
(2026-09-24 bench run).

Six consecutive records: one `requestId` (`req_011CfNcSgaUpcLheX3mXieFv`) split across three
`assistant` records with differing `output_tokens` (4, 4, 1085) and a nonzero
`thinking_tokens` (104) on the final record only, one intervening `user` and `attachment`
record, and one unsplit `assistant` request (`req_011CfNcjU8LzUk1dV9nhQSqY`).

Sanitization: kept `type`, `uuid`, `parentUuid`, `requestId`, `sessionId`, `isSidechain`,
`timestamp`, `gitBranch`, `message.model`, and `message.usage` verbatim (byte-for-byte, since
that is the field this fixture exists to prove). Replaced `text`/`thinking` bodies and
`tool_use` names/inputs with short placeholders, and replaced `user`/`attachment` message
bodies with placeholders. No absolute paths or `cwd` values are present in this slice.

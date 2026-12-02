# DimAgent fixtures

`real-store-rows.json` holds one session captured read-only from a real DimAgent
(`dimcode`, alpha channel) store at `~/.dimcode-alpha/rust/dimcode.sqlite`,
store format 53, on 2026-11-27. The database is event-sourced, so the capture is
`agent_sessions`, `session_catalog`, `session_metadata`, `timeline_branches`,
`timeline_events` and `timeline_output_ids` rows for that session. `schema.sql`
is the same store's `sqlite_master` DDL for exactly those tables (no session
data, no FTS tables, no triggers).

The session is a full agent run: 9 runtime-injected `input/message` events
(`<dim-rule>` / `<dim-state>` blocks), one human submission, 10 model requests
with thinking, tool calls and tool results, `model/usage`, and the
`timeline_output_ids` rows that order streamed deltas. Events the adapter does
not project (`context/*`, `prompt/*`, `input/applied`, `input/consumed`,
`step/model-start`, `step/model-output-end`, `step/tool-use*`, `turn/*`) were
dropped from the capture: 61 of the session's 165 events remain, and every
event kind the projection reads is present.

What was changed: every prose value (`delta`, `text`, `content`, `preview`,
`title`, `system`, tool `command`s and paths, model ids) was replaced with
neutral text; injected blocks keep their tag name and lose their body and
attributes; `cwd` is `/fixture/workspace`. Ids, sequences, `create_at`,
`logical_sequence`, kinds, JSON keys and NULLs are unchanged, because the
adapter keys and orders on them. Upstream's tags (`<dim-rule`, `<dim-state`, …)
are structural text and stay recognisable, because classification reads the tag
name and nothing inside the block.

Not captured here — the shapes this session has none of — stay synthetic in
`tests/dimcode-provider.test.mjs`: a withdrawn or deleted input, an
image-only submission, a notification block, a sub-agent (member) session, a
non-`main` branch, and a compaction. Each is documented at its test.
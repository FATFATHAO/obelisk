# DS Bot fixtures

Sanitized real output from DS Bot (Fei2411) running as a DSH plugin. The
captured sessions were written by DSH v4 in December 2026; their event shapes,
sequence numbers, timings, producer objects, content-part types and usage
numbers are verbatim.

Redacted before committing:

- every message, reasoning and tool text (replaced with short placeholders);
- tool arguments and results;
- attachment names, media types and ids;
- workspace paths, sender names, exchange/room/transfer ids;
- session ids and `cwd` (synthetic values).

Preserved because the parser reads them: `type`, `seq`, `time` (epoch
milliseconds), `data.source.{kind,form,role,silent}`, `data.role`, content part
`type`s, turn/step, tool call/result ids and status, and usage numbers.

Layout:

```
sessions/--dsbot-fixture-workspace--/<session-id>/session.v4.jsonl
```

Sessions:

- `session-dsbot-main` — a bot's own chat: one `kickoff` relay plus a native
  `kind:"user"` prompt, assistant/tool/usage rows.
- `session-dsbot-group` — group relays (`source.kind:"bot", form:"relay",
  role:"room"`) with tool calls and image attachments.
- `session-dsbot-peer` — a `kickoff` relay and a bot-to-bot `role:"request"`
  relay.

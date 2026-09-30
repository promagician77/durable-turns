# durable-turns

A small spike for the "agent felt stuck" class of bugs, on Cloudflare Workers and Durable Objects.
I built it against the problems in the BrokerBot posting: turns that finish but never reach the user,
streams that look frozen, resume paths that drift, and turns where nobody can say where the time went.

Work is simulated (no model keys needed). The durability, ordering, streaming, and timing logic is real,
and the tests run inside **workerd**, not a mock.

```bash
pnpm install
pnpm test        # 10 tests in workerd via @cloudflare/vitest-pool-workers
pnpm dev         # console at http://localhost:8787 - start a turn, then break the connection
pnpm deploy      # wrangler deploy (SQLite-backed Durable Objects work on the free plan)
```

## The one idea

Every change in a chat is an event with a strictly increasing `seq`, written to the Durable Object's
SQLite **before** anything is sent. The stream, reconnect, back/forward, tab switching, and
"did that turn finish?" all read from the same log. A client that knows the last `seq` it saw can
always catch up exactly, and a turn is complete only if its `turn.completed` event exists.

## How each posting problem maps to the code

**A completed turn can't go missing.** A step's events, the new cursor, and for the last step the
final text plus `turn.completed` commit in one `transactionSync`. There is no state where the answer is
saved but the completion event isn't, or the reverse. Test: a client absent for the entire turn
reconnects and gets the answer.

**Work is driven by alarms, not by the request.** `startTurn` returns immediately and schedules an
alarm. Each alarm runs one step from the saved cursor. If the object is evicted mid-turn, the next alarm
continues where it left off. Test: evict at step 3 of 6; progress arrives as exactly 1..6, once each.

**Replay and subscribe can't race.** On connect, the object reads missed events and adds the client to
the live set with no `await` in between. The object is single-threaded, so nothing can land in the gap.
This is the bug I'd look for first in any "sometimes the last message never shows" report.

**Honest progress.** Long sub-agent work emits `progress` events per unit ("Parsed listing_3.pdf, 3 of 6")
instead of one spinner. Keepalive comments go out every 15s so proxies don't drop a quiet stream, and so
the client can tell "slow" from "dead".

**Client resume.** The console uses `fetch` plus a stream reader, not `EventSource`, because
`EventSource` hides keepalive comments from JavaScript, so it can't detect a stall. On
`visibilitychange` and `pageshow` (bfcache) it asks `/state` where the server is, then resumes from its
last seq. `Last-Event-ID` is also honoured for plain `EventSource` clients. The duplicate counter stays at 0.

**Latency budget.** Each provider attempt gets a first-token budget (8s here). Miss it and the turn moves
to the next provider instead of waiting out a 38s upstream; miss them all and the turn fails loudly with
`turn.failed`. Every turn ends with timings that add up to its total: tools, time lost to slow providers,
time to first token, generation.

## What I'd do next, in production

- **Idempotent steps.** If a step calls a real tool and the object is evicted after the tool returns but
  before commit, the step runs again. Tool calls need a step key (turn id + cursor) so results are cached
  or the call is idempotent. The spike's steps are pure, so it doesn't show this yet.
- **Tracing from the log.** Each event already has `turn_id` and `seq`. Emitting an OpenTelemetry span per
  step with those as attributes, and using the turn id as the Langfuse trace id, means any complaint can
  be rebuilt from server data, ad blockers or not.
- **Real provider routing.** Map the budget onto OpenRouter's provider preferences and an `AbortController`
  per attempt, and record which upstream actually served each turn, so the 15-30 minute outliers become
  traceable instead of anecdotal.
- **AI SDK stream protocol.** Map these events onto the Vercel AI SDK's data stream parts, so the existing
  React client gets resume without a rewrite.
- **Log retention.** Compact old events into the turn row once a turn has been completed for a while, so
  the log doesn't grow without bound.

## Layout

| Path | |
|---|---|
| `src/chat.ts` | The Durable Object: event log, alarm-driven steps, resumable SSE, keepalives |
| `src/plan.ts` | Simulated turns: six PDFs, slow provider, all providers down, quick |
| `src/index.ts` | Hono gateway; passes the stream through without buffering |
| `public/index.html` | Console: start a turn, drop the connection, tab away, reload |
| `test/turns.test.ts` | The ten tests |

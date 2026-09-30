import { DurableObject } from 'cloudflare:workers';
import { planFor, type Scenario, type Step } from './plan';

type Env = { SIM_SPEED?: string };
type Timings = { toolsMs: number; waitingOnProviderMs: number; ttftMs: number; generationMs: number };
type Row = { seq: number; type: string; data: string };

const enc = new TextEncoder();
const KEEPALIVE_MS = 15_000;

export class Chat extends DurableObject<Env> {
  private sql: SqlStorage;
  private clients = new Set<ReadableStreamDefaultController<Uint8Array>>();
  private keepalive: ReturnType<typeof setInterval> | null = null;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    // Every change is an event with a strictly increasing seq. The stream,
    // resume, and the "did this turn finish?" question all read from here.
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        turn_id TEXT NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL, at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS turns (
        id TEXT PRIMARY KEY, status TEXT NOT NULL, scenario TEXT NOT NULL,
        plan TEXT NOT NULL, cursor INTEGER NOT NULL, timings TEXT NOT NULL,
        text TEXT NOT NULL DEFAULT '', started_at INTEGER NOT NULL, finished_at INTEGER);
    `);
  }

  // ---------- turns ----------

  async startTurn(prompt: string, scenario: Scenario): Promise<{ turnId: string } | { error: string }> {
    const running = this.sql.exec(`SELECT id FROM turns WHERE status = 'running'`).toArray();
    if (running.length) return { error: 'A turn is already running in this chat.' };
    const turnId = crypto.randomUUID();
    const plan = planFor(scenario);
    const zero: Timings = { toolsMs: 0, waitingOnProviderMs: 0, ttftMs: 0, generationMs: 0 };
    const rows = this.ctx.storage.transactionSync(() => {
      this.sql.exec(`INSERT INTO turns (id, status, scenario, plan, cursor, timings, started_at)
                     VALUES (?, 'running', ?, ?, 0, ?, ?)`, turnId, scenario, JSON.stringify(plan), JSON.stringify(zero), Date.now());
      return [this.append(turnId, 'turn.started', { turnId, prompt, scenario, steps: plan.length })];
    });
    this.broadcast(rows);
    // Work is driven by alarms, not by the request that started it. If this
    // object is evicted mid-turn, the next alarm picks up at the saved cursor.
    await this.ctx.storage.setAlarm(Date.now());
    return { turnId };
  }

  async alarm(): Promise<void> {
    const turn = this.sql.exec(`SELECT * FROM turns WHERE status = 'running' LIMIT 1`).toArray()[0];
    if (!turn) return;
    const plan = JSON.parse(turn.plan as string) as Step[];
    const cursor = turn.cursor as number;
    const t = JSON.parse(turn.timings as string) as Timings;
    const id = turn.id as string;
    const step = plan[cursor];

    // One step = one transaction: its events, the new cursor, and (for the last
    // step) the final answer plus turn.completed all commit together or not at all.
    let delayMs = 0;
    const rows = this.ctx.storage.transactionSync(() => {
      const out: Row[] = [];
      let text = turn.text as string;
      let failed: string | null = null;

      if (step.kind === 'progress') {
        t.toolsMs += step.simMs;
        delayMs = step.simMs;
        out.push(this.append(id, 'progress', { label: step.label, done: step.done, total: step.total, stepMs: step.simMs }));
      } else if (step.kind === 'provider') {
        let answered = false;
        for (const [i, a] of step.attempts.entries()) {
          out.push(this.append(id, 'provider.attempt', { provider: a.provider, budgetMs: step.budgetTtftMs }));
          if (a.ttftMs !== null && a.ttftMs <= step.budgetTtftMs) {
            t.ttftMs += a.ttftMs;
            delayMs += a.ttftMs;
            out.push(this.append(id, 'provider.first_token', { provider: a.provider, ttftMs: a.ttftMs }));
            answered = true;
            break;
          }
          // Abort at the budget instead of waiting out a slow upstream.
          t.waitingOnProviderMs += step.budgetTtftMs;
          delayMs += step.budgetTtftMs;
          const next = step.attempts[i + 1]?.provider ?? null;
          out.push(this.append(id, 'provider.fallback', {
            from: a.provider, to: next, afterMs: step.budgetTtftMs,
            reason: `no first token within ${(step.budgetTtftMs / 1000).toFixed(1)}s`,
          }));
        }
        if (!answered) failed = 'Every provider missed the first-token budget.';
      } else {
        t.generationMs += step.simMs;
        delayMs = step.simMs;
        text += step.text;
        out.push(this.append(id, 'text.delta', { text: step.text }));
      }

      const last = cursor + 1 >= plan.length;
      if (failed) {
        const totalMs = sum(t);
        this.sql.exec(`UPDATE turns SET status = 'failed', cursor = ?, timings = ?, finished_at = ? WHERE id = ?`,
          cursor + 1, JSON.stringify(t), Date.now(), id);
        out.push(this.append(id, 'turn.failed', { turnId: id, reason: failed, timings: t, totalMs }));
      } else if (last) {
        const totalMs = sum(t);
        this.sql.exec(`UPDATE turns SET status = 'completed', cursor = ?, timings = ?, text = ?, finished_at = ? WHERE id = ?`,
          cursor + 1, JSON.stringify(t), text, Date.now(), id);
        out.push(this.append(id, 'turn.completed', { turnId: id, text, timings: t, totalMs }));
      } else {
        this.sql.exec(`UPDATE turns SET cursor = ?, timings = ?, text = ? WHERE id = ?`, cursor + 1, JSON.stringify(t), text, id);
      }
      return out;
    });

    this.broadcast(rows);
    const stillRunning = rows.every((r) => r.type !== 'turn.completed' && r.type !== 'turn.failed');
    if (stillRunning) {
      const speed = Math.max(1, Number(this.env.SIM_SPEED ?? '10'));
      await this.ctx.storage.setAlarm(Date.now() + Math.max(30, delayMs / speed));
    }
  }

  state() {
    const turns = this.sql.exec(`SELECT id, status, scenario, cursor, text, timings, started_at, finished_at
                                 FROM turns ORDER BY started_at`).toArray()
      .map((r) => ({ ...r, timings: JSON.parse(r.timings as string) }));
    return { lastSeq: this.lastSeq(), turns };
  }

  // ---------- streaming ----------

  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (!url.pathname.endsWith('/stream')) return new Response('Not found', { status: 404 });
    // EventSource sends Last-Event-ID on its own reconnects; ?after= covers manual resumes.
    const after = Number(req.headers.get('Last-Event-ID') ?? url.searchParams.get('after') ?? 0) || 0;
    let self: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({
      start: (c) => {
        self = c;
        // Replay and subscribe happen with no await in between. This object is
        // single-threaded, so no event can slip in between the two.
        const missed = this.sql.exec(`SELECT seq, type, data FROM events WHERE seq > ? ORDER BY seq`, after).toArray() as unknown as Row[];
        c.enqueue(enc.encode(`retry: 2000\n\n`));
        for (const r of missed) c.enqueue(frame(r));
        c.enqueue(enc.encode(`event: sync\ndata: ${JSON.stringify({ replayed: missed.length, lastSeq: this.lastSeq(), running: this.isRunning() })}\n\n`));
        this.clients.add(c);
        this.ensureKeepalive();
      },
      cancel: () => { this.clients.delete(self); this.ensureKeepalive(); },
    });
    return new Response(body, {
      headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', 'X-Accel-Buffering': 'no' },
    });
  }

  private broadcast(rows: Row[]) {
    for (const c of this.clients) {
      try { for (const r of rows) c.enqueue(frame(r)); } catch { this.clients.delete(c); }
    }
  }

  // Proxies and browsers drop quiet connections. A comment line every 15s keeps
  // the stream open during long tool work, and lets the client tell "slow" from "dead".
  private ensureKeepalive() {
    if (this.clients.size && !this.keepalive) {
      this.keepalive = setInterval(() => {
        const ping = enc.encode(`: keepalive ${Date.now()}\n\n`);
        for (const c of this.clients) { try { c.enqueue(ping); } catch { this.clients.delete(c); } }
      }, KEEPALIVE_MS);
    } else if (!this.clients.size && this.keepalive) {
      clearInterval(this.keepalive);
      this.keepalive = null;
    }
  }

  // ---------- helpers ----------

  private append(turnId: string, type: string, data: unknown): Row {
    const json = JSON.stringify(data);
    const seq = this.sql.exec(`INSERT INTO events (turn_id, type, data, at) VALUES (?, ?, ?, ?) RETURNING seq`,
      turnId, type, json, Date.now()).one().seq as number;
    return { seq, type, data: json };
  }
  private lastSeq(): number {
    return (this.sql.exec(`SELECT COALESCE(MAX(seq), 0) AS s FROM events`).one().s as number) ?? 0;
  }
  private isRunning(): boolean {
    return this.sql.exec(`SELECT 1 FROM turns WHERE status = 'running'`).toArray().length > 0;
  }
}

const sum = (t: Timings) => t.toolsMs + t.waitingOnProviderMs + t.ttftMs + t.generationMs;
const frame = (r: Row) => enc.encode(`id: ${r.seq}\nevent: ${r.type}\ndata: ${r.data}\n\n`);

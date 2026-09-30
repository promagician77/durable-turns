import { SELF, env, runDurableObjectAlarm, evictDurableObject, runInDurableObject } from 'cloudflare:test';
import { describe, it, expect } from 'vitest';

type Ev = { id: number | null; event: string; data: any };

// Reads an SSE response until `until` matches or the stream goes quiet.
async function readSse(res: Response, until: (e: Ev) => boolean, maxMs = 3000): Promise<Ev[]> {
  const reader = res.body!.getReader();
  const dec = new TextDecoder();
  const out: Ev[] = [];
  let buf = '';
  const deadline = Date.now() + maxMs;
  try {
    while (Date.now() < deadline) {
      const chunk = await Promise.race([reader.read(), new Promise<null>((r) => setTimeout(() => r(null), 200))]);
      if (chunk === null) continue;
      if (chunk.done) break;
      buf += dec.decode(chunk.value, { stream: true });
      let i;
      while ((i = buf.indexOf('\n\n')) !== -1) {
        const block = buf.slice(0, i); buf = buf.slice(i + 2);
        const f: Record<string, string> = {};
        for (const line of block.split('\n')) { const m = /^(\w+): ?(.*)$/.exec(line); if (m) f[m[1]] = m[2]; }
        if (!f.event) continue;
        const e = { id: f.id ? Number(f.id) : null, event: f.event, data: JSON.parse(f.data) };
        out.push(e);
        if (until(e)) return out;
      }
    }
    return out;
  } finally { await reader.cancel().catch(() => {}); }
}

const start = (chat: string, scenario: string) =>
  SELF.fetch(`https://x/api/chats/${chat}/turns`, { method: 'POST', body: JSON.stringify({ prompt: 'test', scenario }) });
const stub = (chat: string) => env.CHAT.get(env.CHAT.idFromName(chat));
// Drives the turn to the end. Real alarms also fire on their own clock, so this
// waits on the turn's stored state rather than counting alarm runs.
async function runAll(chat: string, onCursor?: (cursor: number) => Promise<void>) {
  const seen = new Set<number>();
  for (let i = 0; i < 500; i++) {
    const ran = await runDurableObjectAlarm(stub(chat));
    const turn = (await stub(chat).state()).turns.at(-1) as any;
    if (onCursor && !seen.has(turn.cursor)) { seen.add(turn.cursor); await onCursor(turn.cursor); }
    if (turn.status !== 'running') return turn;
    if (!ran) await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error('turn did not finish');
}
const all = (chat: string, after = 0) =>
  SELF.fetch(`https://x/api/chats/${chat}/stream?after=${after}`).then((r) => readSse(r, (e) => e.event === 'sync'));

describe('a completed turn cannot go missing', () => {
  it('a client that was gone for the whole turn gets the full answer on reconnect', async () => {
    expect((await start('away', 'six-pdfs')).status).toBe(202);
    await runAll('away'); // the turn runs start to finish with nobody listening
    const evs = await all('away');
    const done = evs.find((e) => e.event === 'turn.completed');
    expect(done?.data.text).toMatch(/median price per square foot/);
  });

  it('survives the Durable Object being evicted mid-turn, with no step run twice', async () => {
    await start('evict', 'six-pdfs');
    let evicted = false;
    await runAll('evict', async (cursor) => { if (cursor >= 3 && !evicted) { evicted = true; await evictDurableObject(stub('evict')); } });
    expect(evicted).toBe(true);
    const evs = await all('evict');
    const progress = evs.filter((e) => e.event === 'progress').map((e) => e.data.done);
    expect(progress).toEqual([1, 2, 3, 4, 5, 6]);
    expect(evs.filter((e) => e.event === 'turn.completed')).toHaveLength(1);
  });

  it('never stores a completed turn without its answer and completion event', async () => {
    await start('atomic', 'quick');
    await runAll('atomic');
    await runInDurableObject(stub('atomic'), (_o, state) => {
      const turns = state.storage.sql.exec(`SELECT id, status, text FROM turns`).toArray();
      for (const t of turns) {
        const ev = state.storage.sql.exec(`SELECT COUNT(*) AS n FROM events WHERE turn_id = ? AND type = 'turn.completed'`, t.id).one().n;
        expect(t.status).toBe('completed');
        expect(String(t.text).length).toBeGreaterThan(0);
        expect(ev).toBe(1);
      }
    });
  });
});

describe('resume and reconnect', () => {
  it('replays only what was missed after the last seen event, in order, with no duplicates', async () => {
    await start('resume', 'six-pdfs');
    await runAll('resume');
    const full = (await all('resume')).filter((e) => e.id !== null);
    const ids = full.map((e) => e.id!);
    expect(ids).toEqual([...ids].sort((a, b) => a - b));
    expect(new Set(ids).size).toBe(ids.length);
    const cut = ids[4];
    const rest = (await all('resume', cut)).filter((e) => e.id !== null);
    expect(rest.map((e) => e.id)).toEqual(ids.filter((i) => i > cut));
  });

  it('honours the Last-Event-ID header that EventSource sends on its own reconnects', async () => {
    await start('header', 'quick');
    await runAll('header');
    const ids = (await all('header')).filter((e) => e.id !== null).map((e) => e.id!);
    const res = await SELF.fetch('https://x/api/chats/header/stream', { headers: { 'Last-Event-ID': String(ids[1]) } });
    const got = (await readSse(res, (e) => e.event === 'sync')).filter((e) => e.id !== null).map((e) => e.id);
    expect(got).toEqual(ids.slice(2));
  });

  it('a live listener sees events as each step commits', async () => {
    await start('live', 'quick');
    const res = await SELF.fetch('https://x/api/chats/live/stream');
    const reading = readSse(res, (e) => e.event === 'turn.completed', 5000);
    await runAll('live');
    const evs = await reading;
    expect(evs.at(-1)?.event).toBe('turn.completed');
  });
});

describe('honest progress and latency', () => {
  it('long sub-agent work reports each file as it finishes, not one silent spinner', async () => {
    await start('progress', 'six-pdfs');
    await runAll('progress');
    const p = (await all('progress')).filter((e) => e.event === 'progress');
    expect(p).toHaveLength(6);
    expect(p[0].data).toMatchObject({ done: 1, total: 6 });
  });

  it('a slow provider is abandoned at the first-token budget, and timings add up to the whole turn', async () => {
    await start('slow', 'slow-provider');
    await runAll('slow');
    const evs = await all('slow');
    const fb = evs.find((e) => e.event === 'provider.fallback');
    expect(fb?.data).toMatchObject({ from: 'provider-a', to: 'provider-b', afterMs: 8000 });
    const done = evs.find((e) => e.event === 'turn.completed')!;
    const t = done.data.timings;
    expect(t.toolsMs + t.waitingOnProviderMs + t.ttftMs + t.generationMs).toBe(done.data.totalMs);
    expect(t.waitingOnProviderMs).toBe(8000); // not the 38s the slow upstream would have taken
  });

  it('when every provider misses the budget the turn fails loudly instead of hanging', async () => {
    await start('down', 'providers-down');
    await runAll('down');
    const evs = await all('down');
    expect(evs.some((e) => e.event === 'turn.failed')).toBe(true);
    expect((await (await SELF.fetch('https://x/api/chats/down/state')).json<any>()).turns[0].status).toBe('failed');
  });

  it('rejects a second turn while one is running', async () => {
    await start('busy', 'six-pdfs');
    expect((await start('busy', 'quick')).status).toBe(409);
  });
});

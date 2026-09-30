// A turn is a list of steps. In production each step wraps real work
// (a tool call, a sub-agent, a model request). Here the work is simulated,
// but the durability, ordering, and timing logic is the real thing.

export type Attempt = { provider: string; ttftMs: number | null }; // null = never answers
export type Step =
  | { kind: 'progress'; label: string; done: number; total: number; simMs: number }
  | { kind: 'provider'; attempts: Attempt[]; budgetTtftMs: number }
  | { kind: 'text'; text: string; simMs: number };

export type Scenario = 'six-pdfs' | 'slow-provider' | 'providers-down' | 'quick';
export const SCENARIOS: Scenario[] = ['six-pdfs', 'slow-provider', 'providers-down', 'quick'];

const TTFT_BUDGET_MS = 8_000;

const answer = (s: string, msPerChunk = 400): Step[] =>
  s.match(/.{1,28}(\s|$)/g)!.map((text) => ({ kind: 'text', text, simMs: msPerChunk }));

export function planFor(scenario: Scenario): Step[] {
  switch (scenario) {
    case 'six-pdfs':
      return [
        ...Array.from({ length: 6 }, (_, i): Step => ({
          kind: 'progress', label: `Parsed listing_${i + 1}.pdf`, done: i + 1, total: 6, simMs: 25_000,
        })),
        { kind: 'provider', attempts: [{ provider: 'provider-a', ttftMs: 1_300 }], budgetTtftMs: TTFT_BUDGET_MS },
        ...answer('Across the six listings, median price per square foot is $412, and the two newest have the shortest days on market.'),
      ];
    case 'slow-provider':
      return [
        { kind: 'provider', attempts: [{ provider: 'provider-a', ttftMs: 38_000 }, { provider: 'provider-b', ttftMs: 1_400 }], budgetTtftMs: TTFT_BUDGET_MS },
        ...answer('Here is a first draft of the open house email, in a friendly tone with the three highlights up front.'),
      ];
    case 'providers-down':
      return [
        { kind: 'provider', attempts: [{ provider: 'provider-a', ttftMs: null }, { provider: 'provider-b', ttftMs: null }], budgetTtftMs: TTFT_BUDGET_MS },
      ];
    case 'quick':
      return [
        { kind: 'provider', attempts: [{ provider: 'provider-a', ttftMs: 900 }], budgetTtftMs: TTFT_BUDGET_MS },
        ...answer('Sure - the CRM shows 14 open leads this week.', 250),
      ];
  }
}

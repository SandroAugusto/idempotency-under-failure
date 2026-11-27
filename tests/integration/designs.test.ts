/**
 * Mechanism tests: one deterministic fault per scenario, and the exact number of
 * provider charges each design lets through for a single logical request. These
 * pin down *how* each design fails; the fault runner measures *how often* under
 * random faults.
 *
 * Expected counts follow from each design's code path, worked out by hand in the
 * comments. The provider fake's ledger is the source of truth throughout.
 */

import { afterEach, describe, expect, it } from 'vitest';

import type { Design } from '../../src/api/designs.ts';
import { startHarness } from './harness.ts';
import type { Attempt, Harness, HarnessOptions } from './harness.ts';

let harness: Harness | undefined;

afterEach(async () => {
  await harness?.close();
  harness = undefined;
});

async function start(options: HarnessOptions): Promise<Harness> {
  harness = await startHarness(options);
  return harness;
}

const keyFor = (design: Design): string | null => (design === 'A' ? null : 'key-1');

async function chargesFor(h: Harness, reference = 'ref-1'): Promise<number> {
  return (await h.charges()).get(reference) ?? 0;
}

function statusOf(attempt: Attempt): number | 'dropped' {
  return attempt.status;
}

describe('a retry after a success', () => {
  // A has no key, so the retry is a new payment. Every other design finds the
  // recorded result and answers with it.
  it.each([
    ['A', 2, false],
    ['B', 1, true],
    ['C', 1, true],
    ['D', 1, true],
    ['E', 1, true],
    ['F', 1, true],
  ] as const)('design %s: %d charge(s), replayed: %s', async (design, charges, replayed) => {
    const h = await start({ design });
    const first = await h.pay(keyFor(design), 'ref-1');
    const second = await h.pay(keyFor(design), 'ref-1');
    expect(statusOf(first)).toBe(201);
    expect(statusOf(second)).toBe(201);
    expect(second.status === 201 && second.replayed).toBe(replayed);
    if (replayed && first.status === 201 && second.status === 201) {
      expect(second.body).toEqual(first.body);
    }
    expect(await chargesFor(h)).toBe(charges);
  });
});

describe('eight concurrent copies of one request', () => {
  // The provider takes 200 ms, so every copy reaches its check before any copy
  // records a result. A and B (no constraint, no lock) charge eight times. C and F
  // reserve with a unique constraint: one wins, seven get 409. D and E serialise on
  // a lock held through the provider call: one charges, seven wait and replay it.
  it.each([
    ['A', 8, { 201: 8 }],
    ['B', 8, { 201: 8 }],
    ['C', 1, { 201: 1, 409: 7 }],
    ['D', 1, { 201: 8 }],
    ['E', 1, { 201: 8 }],
    ['F', 1, { 201: 1, 409: 7 }],
  ] as const)('design %s: %d charge(s)', async (design, charges, statuses) => {
    const h = await start({ design, providerDelayMs: 200 });
    const attempts = await Promise.all(
      Array.from({ length: 8 }, () => h.pay(keyFor(design), 'ref-1')),
    );
    const counts: Record<string, number> = {};
    for (const a of attempts) {
      counts[String(a.status)] = (counts[String(a.status)] ?? 0) + 1;
    }
    expect(counts).toEqual(statuses);
    expect(await chargesFor(h)).toBe(charges);
  });
});

describe('the process dies after the charge, before recording it, then the client retries', () => {
  // A, B: nothing was recorded, so the retry charges again. D, E: the record was
  // in the transaction that died with the process, so the same. C with no expiry:
  // the reservation stays pending forever and the retry is refused (stranded: the
  // customer was charged and gets no answer). C with immediate expiry: the retry
  // takes the reservation over and charges again. F: the same takeover, but the
  // provider recognises the forwarded key and returns the original charge.
  it.each([
    ['A', {}, 2, 201],
    ['B', {}, 2, 201],
    ['C', { reservationTtlMs: null }, 1, 409],
    ['C', { reservationTtlMs: 0 }, 2, 201],
    ['D', {}, 2, 201],
    ['E', {}, 2, 201],
    ['F', { reservationTtlMs: 0, honourKeys: true }, 1, 201],
  ] as const)(
    'design %s %j: %d charge(s), retry answered %d',
    async (design, extra, charges, retryStatus) => {
      const h = await start({ design, crashOnceAt: 'after_charge', ...extra });
      expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe('dropped');
      const retry = await h.pay(keyFor(design), 'ref-1');
      expect(statusOf(retry)).toBe(retryStatus);
      expect(await chargesFor(h)).toBe(charges);
    },
  );
});

describe('the process dies after reserving, before charging, then the client retries', () => {
  // Nothing was charged. C with no expiry strands the request with no charge at
  // all; every other design lets the retry charge once (D's reservation rolled
  // back with its transaction; E and B never wrote one).
  it.each([
    ['B', {}, 1, 201],
    ['C', { reservationTtlMs: null }, 0, 409],
    ['C', { reservationTtlMs: 0 }, 1, 201],
    ['D', {}, 1, 201],
    ['E', {}, 1, 201],
    ['F', { reservationTtlMs: 0, honourKeys: true }, 1, 201],
  ] as const)(
    'design %s %j: %d charge(s), retry answered %d',
    async (design, extra, charges, retryStatus) => {
      const h = await start({ design, crashOnceAt: 'after_reserve', ...extra });
      expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe('dropped');
      const retry = await h.pay(keyFor(design), 'ref-1');
      expect(statusOf(retry)).toBe(retryStatus);
      expect(await chargesFor(h)).toBe(charges);
    },
  );
});

describe('the provider charges but answers after the API gave up, then the client retries', () => {
  // First provider call: 300 ms against a 100 ms timeout, so the API answers 502
  // without knowing a charge happened; later calls answer at once. Every design but
  // F treats the 502 as "nothing happened" (C releases its reservation, D and E
  // roll back), so the retry charges again. F forwards the key, and the provider
  // returns the first charge.
  it.each([
    ['A', {}, 2],
    ['B', {}, 2],
    ['C', {}, 2],
    ['D', {}, 2],
    ['E', {}, 2],
    ['F', { honourKeys: true }, 1],
  ] as const)('design %s %j: %d charge(s)', async (design, extra, charges) => {
    const h = await start({
      design,
      providerTimeoutMs: 100,
      providerDelayMs: (n) => (n === 1 ? 300 : 0),
      ...extra,
    });
    expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe(502);
    await new Promise((resolve) => setTimeout(resolve, 400));
    expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe(201);
    expect(await chargesFor(h)).toBe(charges);
  });
});

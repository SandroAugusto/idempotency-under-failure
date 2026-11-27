/**
 * Interleavings raised in review of PR #2, made deterministic: the provider fake's
 * `beforeRespond` hook holds each provider answer until the test releases it, so
 * the order of events is set by the test, not by timing. The only sleeps left wait
 * for a reservation lease to expire, which is what a lease is.
 */

import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';

import pg from 'pg';
import { afterEach, describe, expect, it } from 'vitest';

import { resetApiSchema } from '../../src/api/designs.ts';
import { createApiServer } from '../../src/api/server.ts';
import { noCrash } from '../../src/faults.ts';
import { chargesPerReference, createPspServer, resetPspSchema } from '../../src/psp/server.ts';
import { DATABASE_URL, startHarness } from './harness.ts';
import type { Attempt, Harness } from './harness.ts';

let harness: Harness | undefined;
afterEach(async () => {
  await harness?.close();
  harness = undefined;
});

/** A promise with its resolver exposed. */
function deferred<T = void>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Provider control: `reached(n)` resolves once the n-th charge is committed;
 * the n-th answer waits for `release(n)` unless `auto` includes n.
 */
function providerControl(auto: readonly number[] = []) {
  const reached = new Map<number, ReturnType<typeof deferred<string>>>();
  const gates = new Map<number, ReturnType<typeof deferred<'respond' | 'break'>>>();
  const at = <T>(map: Map<number, ReturnType<typeof deferred<T>>>, n: number) => {
    let d = map.get(n);
    if (d === undefined) {
      d = deferred<T>();
      map.set(n, d);
    }
    return d;
  };
  return {
    hook: (n: number, chargeId: string): Promise<'respond' | 'break'> => {
      at(reached, n).resolve(chargeId);
      return auto.includes(n) ? Promise.resolve('respond') : at(gates, n).promise;
    },
    reached: (n: number) => at(reached, n).promise,
    release: (n: number, action: 'respond' | 'break' = 'respond') => {
      at(gates, n).resolve(action);
    },
  };
}

function chargeIdOf(attempt: Attempt): unknown {
  return attempt.status === 201 ? attempt.body.chargeId : undefined;
}

describe('a reservation expires while its first holder is still charging', () => {
  // A reserves and charges; its provider answer is held. The lease expires and B
  // takes the reservation over and charges too. Then A's answer arrives.
  it.each([
    // C: two charges are unavoidable once the lease expired under a live holder.
    // The record must keep B's charge (the current owner), and A, which lost the
    // reservation, must not answer 201 with a charge nobody recorded.
    ['C', false, 2],
    // F: the provider sees the same key twice and returns A's charge to B.
    ['F', true, 1],
    // G: B's takeover asks the provider, finds A's charge (committed, answer held)
    // and records it instead of charging.
    ['G', false, 1],
  ] as const)(
    'design %s (provider honours keys: %s): %d charge(s), one consistent result',
    async (design, honourKeys, charges) => {
      const provider = providerControl([2]);
      harness = await startHarness({
        design,
        honourKeys,
        reservationTtlMs: 300,
        beforeProviderResponds: provider.hook,
      });
      const h = harness;
      const a = h.pay('key-1', 'ref-1');
      await provider.reached(1);
      await sleep(400);
      const b = await h.pay('key-1', 'ref-1');
      provider.release(1);
      const aResult = await a;

      expect(await h.charges()).toEqual(new Map([['ref-1', charges]]));
      expect(b.status).toBe(201);
      const [row] = await h.paymentRows('key-1');
      expect(row?.status).toBe('completed');
      expect(row?.charge_id).toBe(chargeIdOf(b));
      // Whatever A answers, it must not contradict the record.
      if (aResult.status === 201) {
        expect(chargeIdOf(aResult)).toBe(row?.charge_id);
      } else {
        expect(aResult.status).toBe(409);
      }
    },
  );
});

describe('a stale holder releases a reservation it no longer owns', () => {
  // A reserves; its provider call times out (1.5 s) after its lease (1 s) has
  // expired and B has taken over. A then releases "its" reservation. A third
  // request must still see B's reservation, and B's completion must be recorded.
  it('design C: the third request is refused and B is recorded', async () => {
    // The third request's provider call, if it happens, answers at once.
    const provider = providerControl([3]);
    harness = await startHarness({
      design: 'C',
      reservationTtlMs: 1_000,
      providerTimeoutMs: 1_500,
      beforeProviderResponds: provider.hook,
    });
    const h = harness;
    const a = h.pay('key-1', 'ref-1');
    await provider.reached(1);
    await sleep(1_100);
    const b = h.pay('key-1', 'ref-1');
    await provider.reached(2);
    expect((await a).status).toBe(502);
    const third = await h.pay('key-1', 'ref-1');
    provider.release(2);
    const bResult = await b;
    provider.release(1);

    expect(third.status).toBe(409);
    expect(bResult.status).toBe(201);
    const rows = await h.paymentRows('key-1');
    expect(rows).toHaveLength(1);
    expect(rows[0]?.status).toBe('completed');
    expect(rows[0]?.charge_id).toBe(chargeIdOf(bResult));
  });
});

describe('a key reused with a different payload', () => {
  // Replaying the first result for a different amount or reference would answer
  // a payment the client never made. The keyed designs refuse it.
  it.each(['B', 'C', 'D', 'E', 'F', 'G'] as const)(
    'design %s: 422 and no charge',
    async (design) => {
      harness = await startHarness({ design, honourKeys: design === 'F' });
      const h = harness;
      expect((await h.pay('key-1', 'ref-1', 1_000)).status).toBe(201);
      expect((await h.pay('key-1', 'ref-1', 2_000)).status).toBe(422);
      expect((await h.pay('key-1', 'ref-2', 1_000)).status).toBe(422);
      expect(await h.charges()).toEqual(new Map([['ref-1', 1]]));
    },
  );
});

describe('the provider charges, sends headers, and the body never arrives', () => {
  it.each(['A', 'C', 'F'] as const)('design %s answers 502, not 500', async (design) => {
    const provider = providerControl();
    harness = await startHarness({
      design,
      honourKeys: design === 'F',
      beforeProviderResponds: provider.hook,
    });
    const h = harness;
    const attempt = h.pay(design === 'A' ? null : 'key-1', 'ref-1');
    await provider.reached(1);
    provider.release(1, 'break');
    expect((await attempt).status).toBe(502);
    expect(await h.charges()).toEqual(new Map([['ref-1', 1]]));
  });
});

describe('the provider answers 201 with a body that is not a charge', () => {
  it.each([
    ['null', 'null'],
    ['a string', '"ok"'],
    ['malformed JSON', '{"chargeId":'],
    ['a numeric id', '{"chargeId":42}'],
  ])('%s: 502', async (_name, text) => {
    const provider = createServer((_request, response) => {
      response.writeHead(201, { 'content-type': 'application/json' });
      response.end(text);
    });
    await new Promise<void>((resolve) => provider.listen(0, '127.0.0.1', resolve));
    const pool = new pg.Pool({ connectionString: DATABASE_URL });
    await resetApiSchema(pool, 'A');
    const api = createApiServer({
      pool,
      design: 'A',
      crash: noCrash,
      providerUrl: `http://127.0.0.1:${String((provider.address() as AddressInfo).port)}`,
      providerTimeoutMs: 1_000,
      reservationTtlMs: null,
    });
    await new Promise<void>((resolve) => api.listen(0, '127.0.0.1', resolve));
    try {
      const response = await fetch(
        `http://127.0.0.1:${String((api.address() as AddressInfo).port)}/payments`,
        { method: 'POST', body: JSON.stringify({ amount: 1_000, reference: 'ref-1' }) },
      );
      expect(response.status).toBe(502);
    } finally {
      api.closeAllConnections();
      provider.closeAllConnections();
      await new Promise((resolve) => api.close(resolve));
      await new Promise((resolve) => provider.close(resolve));
      await pool.end();
    }
  });
});

describe('a key reused with a different payload after an ambiguous provider failure', () => {
  // The provider charges 1000 but its answer is cut off; the API answers 502 and
  // does not know whether it charged. The client then reuses the key for 2000. The
  // record must never show 2000 against the 1000 charge, and no 2000 charge may
  // happen under a key that already has a payment.
  it.each([
    ['C', false],
    ['F', true],
    ['G', false],
  ] as const)(
    'design %s (provider honours keys: %s): 422, ledger unchanged',
    async (design, honourKeys) => {
      const provider = providerControl();
      harness = await startHarness({ design, honourKeys, beforeProviderResponds: provider.hook });
      const h = harness;
      // The ambiguity is induced only once the charge is observed as committed: the
      // answer is then cut off after its headers, so the API cannot know it charged.
      const first = h.pay('key-1', 'ref-1', 1_000);
      await provider.reached(1);
      provider.release(1, 'break');
      expect((await first).status).toBe(502);
      // Released at once in case the reuse ever reaches the provider (it must not).
      provider.release(2);
      expect((await h.pay('key-1', 'ref-1', 2_000)).status).toBe(422);
      expect(await h.charges()).toEqual(new Map([['ref-1', 1]]));
      const rows = await h.paymentRows('key-1');
      expect(rows.filter((r) => r.status === 'completed')).toEqual([]);
    },
  );
});

describe('the provider fake, given a forwarded key twice', () => {
  // Tested on its own: in F the API's local check usually refuses a reused key
  // first, so without this test the provider's own check could break unnoticed.
  it('returns the original charge for the same payload and refuses another payload', async () => {
    const pool = new pg.Pool({ connectionString: DATABASE_URL });
    await resetPspSchema(pool);
    const psp = createPspServer({ pool, honourKeys: true });
    await new Promise<void>((resolve) => psp.listen(0, '127.0.0.1', resolve));
    const url = `http://127.0.0.1:${String((psp.address() as AddressInfo).port)}/charges`;
    const charge = async (amount: number, reference: string) => {
      const response = await fetch(url, {
        method: 'POST',
        body: JSON.stringify({ amount, reference, idempotencyKey: 'key-1' }),
      });
      return { status: response.status, body: await response.json() };
    };
    try {
      const first = await charge(1_000, 'ref-1');
      expect(first.status).toBe(201);
      expect(await charge(1_000, 'ref-1')).toEqual(first);
      expect(await charge(2_000, 'ref-1')).toEqual({
        status: 422,
        body: { error: 'key_reused' },
      });
      expect((await charge(1_000, 'ref-2')).status).toBe(422);
      expect(await chargesPerReference(pool)).toEqual(new Map([['ref-1', 1]]));
    } finally {
      psp.closeAllConnections();
      await new Promise((resolve) => psp.close(resolve));
      await pool.end();
    }
  });
});

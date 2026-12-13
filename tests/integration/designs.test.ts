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
    ['G', 1, true],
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
  // Ordering is enforced, not hoped for: the provider fake holds its answers until
  // the condition each design's race needs is observed.

  const DEADLINE_MS = 10_000;

  /** Fails the test if `promise` has not settled within the deadline; clears its timer either way. */
  async function within<T>(promise: Promise<T>, what: string): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        promise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new Error(`timed out waiting for ${what}`));
          }, DEADLINE_MS);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  function countStatuses(attempts: readonly Attempt[]): Record<string, number> {
    const counts: Record<string, number> = {};
    for (const a of attempts) {
      counts[String(a.status)] = (counts[String(a.status)] ?? 0) + 1;
    }
    return counts;
  }

  // A and B: every copy reaches the provider before any is answered, which
  // proves all eight passed their check before any recorded a result.
  it.each([
    ['A', 8],
    ['B', 8],
  ] as const)('design %s: all copies pass the check, %d charges', async (design, charges) => {
    let all: () => void = () => undefined;
    const allArrived = new Promise<void>((resolve) => {
      all = resolve;
    });
    const h = await start({
      design,
      beforeProviderResponds: async (n) => {
        if (n === 8) all();
        await within(allArrived, 'eight provider calls');
        return 'respond';
      },
    });
    const attempts = await Promise.all(
      Array.from({ length: 8 }, () => h.pay(keyFor(design), 'ref-1')),
    );
    expect(countStatuses(attempts)).toEqual({ 201: 8 });
    expect(await chargesFor(h)).toBe(charges);
  });

  // C, F and G: the winner's provider answer is held until the seven others have
  // been refused, so they were refused while the winner was still charging.
  it.each(['C', 'F', 'G'] as const)(
    'design %s: seven refused while one charges, 1 charge',
    async (design) => {
      let refused = 0;
      let sevenRefused: () => void = () => undefined;
      const allRefused = new Promise<void>((resolve) => {
        sevenRefused = resolve;
      });
      const h = await start({
        design,
        honourKeys: design === 'F',
        beforeProviderResponds: async () => {
          await within(allRefused, 'seven refusals');
          return 'respond';
        },
      });
      const attempts = await Promise.all(
        Array.from({ length: 8 }, () =>
          h.pay(keyFor(design), 'ref-1').then((a) => {
            if (a.status === 409 && ++refused === 7) sevenRefused();
            return a;
          }),
        ),
      );
      expect(countStatuses(attempts)).toEqual({ 201: 1, 409: 7 });
      expect(await chargesFor(h)).toBe(1);
    },
  );

  // D and E: the winner's provider answer is held until Postgres shows the seven
  // others waiting on a lock (the unique-index insert for D, the advisory lock for
  // E); they never reach the provider, and replay the winner's result.
  it.each(['D', 'E'] as const)('design %s: seven wait on a lock, 1 charge', async (design) => {
    // The hook runs inside the harness, so it reaches the harness through this box.
    const box: { harness?: Harness } = {};
    // The loop carries its own deadline: a race in within() would not stop it,
    // and it must not keep querying after the test (and its pool) is gone.
    const sevenWaiting = async (): Promise<void> => {
      const deadline = Date.now() + DEADLINE_MS;
      while ((await box.harness?.apiConnectionsWaitingOnLocks()) !== 7) {
        if (Date.now() > deadline) {
          throw new Error('timed out waiting for seven connections waiting on a lock');
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    };
    const h = await start({
      design,
      beforeProviderResponds: async () => {
        await sevenWaiting();
        return 'respond';
      },
    });
    box.harness = h;
    const attempts = await Promise.all(
      Array.from({ length: 8 }, () => h.pay(keyFor(design), 'ref-1')),
    );
    expect(countStatuses(attempts)).toEqual({ 201: 8 });
    expect(attempts.filter((a) => a.status === 201 && a.replayed)).toHaveLength(7);
    expect(await chargesFor(h)).toBe(1);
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
    // F's guarantee needs the reservation to expire: with no expiry it strands the
    // request exactly like C, charged once and never answered.
    ['F', { reservationTtlMs: null, honourKeys: true }, 1, 409],
    // G: the takeover asks the provider first, finds the charge and records it,
    // with a provider that ignores keys. With no expiry it strands like C and F.
    ['G', { reservationTtlMs: 0 }, 1, 201],
    ['G', { reservationTtlMs: null }, 1, 409],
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
    // G: the takeover finds no charge for the reference, so it charges once.
    ['G', { reservationTtlMs: 0 }, 1, 201],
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
  // returns the first charge. G's 502 expires its lease, so the retry is a
  // takeover: it asks the provider, finds the first charge and records it.
  it.each([
    ['A', {}, 2],
    ['B', {}, 2],
    ['C', {}, 2],
    ['D', {}, 2],
    ['E', {}, 2],
    ['F', { honourKeys: true }, 1],
    ['G', {}, 1],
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

describe('the process dies after recording, before answering, then the client retries', () => {
  // The result is durable but the client never saw it. Every keyed design finds
  // the record and replays the same payment and charge; A charges again.
  it.each([
    ['A', {}, 2, false],
    ['B', {}, 1, true],
    ['C', {}, 1, true],
    ['D', {}, 1, true],
    ['E', {}, 1, true],
    ['F', { honourKeys: true }, 1, true],
    ['G', {}, 1, true],
  ] as const)(
    'design %s %j: %d charge(s), replayed: %s',
    async (design, extra, charges, replayed) => {
      const h = await start({ design, crashOnceAt: 'after_record', ...extra });
      expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe('dropped');
      const retry = await h.pay(keyFor(design), 'ref-1');
      expect(statusOf(retry)).toBe(201);
      expect(retry.status === 201 && retry.replayed).toBe(replayed);
      expect(await chargesFor(h)).toBe(charges);
      if (replayed && retry.status === 201) {
        const rows = await h.paymentRows('key-1');
        expect(rows).toHaveLength(1);
        expect(retry.body).toEqual({ paymentId: rows[0]?.id, chargeId: rows[0]?.charge_id });
      }
    },
  );
});

describe('the idempotency key contract', () => {
  // One limit at the API boundary, the same for every design: a key the API
  // accepts is one the provider accepts when F forwards it.
  it.each(['B', 'C', 'D', 'E', 'F', 'G'] as const)(
    'design %s: 200 characters accepted, 201 refused',
    async (design) => {
      const h = await start({ design, honourKeys: design === 'F' });
      expect(statusOf(await h.pay('k'.repeat(200), 'ref-1'))).toBe(201);
      expect(statusOf(await h.pay('k'.repeat(201), 'ref-2'))).toBe(400);
      expect(await h.charges()).toEqual(new Map([['ref-1', 1]]));
    },
  );
});

describe('the provider forgets keys, then the client retries', () => {
  // As above, the first provider call charges and the API gives up on it. The
  // order of events is set by the test, not by timing: the provider's answer is
  // held until the charge is known to be committed and the API has answered 502,
  // and the key is then aged by two seconds in the provider's table. A provider
  // that keeps keys for one second has forgotten F's key and charges again; one
  // that keeps them for a minute has not. G does not rely on keys: its takeover
  // finds the charge by reference.
  it.each([
    ['F', 60_000, 1],
    ['F', 1_000, 2],
    ['G', 1_000, 1],
  ] as const)(
    'design %s, keys kept %d ms, retry when the key is 2 s old: %d charge(s)',
    async (design, keyRetentionMs, charges) => {
      let firstChargeCommitted!: () => void;
      const committed = new Promise<void>((resolve) => {
        firstChargeCommitted = resolve;
      });
      let releaseFirstAnswer!: () => void;
      const held = new Promise<'respond'>((resolve) => {
        releaseFirstAnswer = () => {
          resolve('respond');
        };
      });
      const h = await start({
        design,
        honourKeys: true,
        keyRetentionMs,
        providerTimeoutMs: 100,
        // Called after the charge is committed, before the provider answers.
        beforeProviderResponds: (n) => {
          if (n !== 1) {
            return Promise.resolve('respond');
          }
          firstChargeCommitted();
          return held;
        },
      });
      try {
        const first = h.pay(keyFor(design), 'ref-1');
        await committed;
        expect(statusOf(await first)).toBe(502);
        expect(await chargesFor(h)).toBe(1);

        await h.ageProviderKeys(2_000);
        expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe(201);
        expect(await chargesFor(h)).toBe(charges);
      } finally {
        releaseFirstAnswer();
      }
    },
  );
});

describe('the retry arrives while the first request has not charged yet', () => {
  // The first provider request arrives and is held before it charges; the API
  // gives up on it (502). The retry then runs to the end, and only afterwards is
  // the first request let through. G's takeover looks the reference up, finds
  // nothing, and charges: its lookup is check-then-act against the provider
  // (README, prediction 10). F's key makes the late request return the retry's
  // charge instead. C has neither protection.
  it.each([
    ['C', 2],
    ['F', 1],
    ['G', 2],
  ] as const)('design %s: %d charge(s)', async (design, charges) => {
    let firstArrived!: () => void;
    const arrived = new Promise<void>((resolve) => {
      firstArrived = resolve;
    });
    let letFirstCharge!: () => void;
    const held = new Promise<void>((resolve) => {
      letFirstCharge = resolve;
    });
    const h = await start({
      design,
      honourKeys: true,
      providerTimeoutMs: 100,
      beforeProviderCharges: (n) => {
        if (n !== 1) {
          return Promise.resolve();
        }
        firstArrived();
        return held;
      },
    });
    try {
      const first = h.pay(keyFor(design), 'ref-1');
      await arrived;
      expect(statusOf(await first)).toBe(502);
      // Nothing is charged yet, and nothing can be found.
      expect(await chargesFor(h)).toBe(0);

      expect(statusOf(await h.pay(keyFor(design), 'ref-1'))).toBe(201);
      expect(await chargesFor(h)).toBe(1);
    } finally {
      letFirstCharge();
    }
    await h.providerIdle();
    expect(await chargesFor(h)).toBe(charges);
  });
});

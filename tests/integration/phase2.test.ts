/**
 * Mechanism tests for phase 2 (README, predictions 6, 7, 12, 13, 14 and 15): one
 * deterministic fault per test, charges counted in the provider's own table
 * after the drain, and K3's committed output read from the results topic. How
 * often each failure happens under random faults is for the fault runner.
 */

import { afterEach, describe, expect, it } from 'vitest';

import { CONSUMERS } from '../../src/phase2/schema.ts';
import type { ConsumerDesign } from '../../src/phase2/schema.ts';
import { startPhase2, waitFor } from './phase2-harness.ts';
import type { Phase2Harness, Phase2Options } from './phase2-harness.ts';

let harness: Phase2Harness | undefined;

afterEach(async () => {
  await harness?.close();
  harness = undefined;
});

async function start(options: Phase2Options): Promise<Phase2Harness> {
  harness = await startPhase2(options);
  return harness;
}

/** Sends one request until it is accepted (202), as the client would. */
async function payUntilAccepted(h: Phase2Harness, key: string, reference: string): Promise<void> {
  for (let attempt = 0; attempt < 5; attempt++) {
    const result = await h.pay(key, reference);
    if (result !== 'dropped' && result.status === 202) {
      return;
    }
  }
  throw new Error(`${key} was never accepted`);
}

describe('producers, consumer fixed at K5', () => {
  it.each(['DW', 'OB'] as const)('%s charges once with no fault', async (producer) => {
    const h = await start({ producer, consumer: 'K5' });
    await payUntilAccepted(h, 'k-1', 'ref-1');
    await h.drain();
    expect((await h.charges()).get('ref-1')).toBe(1);
  });

  it('DW loses the request when it dies after the commit, before publishing (prediction 12)', async () => {
    const h = await start({ producer: 'DW', consumer: 'K5', crashOnceAt: 'after_commit' });
    expect(await h.pay('k-1', 'ref-1')).toBe('dropped');
    // The retry finds the recorded request and replays it without publishing.
    expect(await h.pay('k-1', 'ref-1')).toEqual({ status: 202, replayed: true });
    await h.drain();
    expect(await h.published()).toBe(0);
    expect((await h.charges()).get('ref-1')).toBeUndefined();
  });

  it('OB publishes twice when the relay dies after publishing, before marking (prediction 6)', async () => {
    const h = await start({ producer: 'OB', consumer: 'K5', crashOnceAt: 'after_publish' });
    await payUntilAccepted(h, 'k-1', 'ref-1');
    await h.drain();
    expect(await h.published()).toBe(2);
    // K5 collapses the two deliveries into one charge.
    expect((await h.charges()).get('ref-1')).toBe(1);
  });
});

describe('consumers, producer fixed at OB', () => {
  const afterCharge: Record<ConsumerDesign, number> = { K1: 1, K2: 2, K3: 2, K4: 2, K5: 1 };

  it.each(CONSUMERS)(
    '%s, crash after the charge and before the offset commit (prediction 15)',
    async (consumer) => {
      const h = await start({ producer: 'OB', consumer, crashOnceAt: 'after_charge' });
      await payUntilAccepted(h, 'k-1', 'ref-1');
      await h.drain();
      expect((await h.charges()).get('ref-1')).toBe(afterCharge[consumer]);
      // K3 charges as K2 does; what its transaction adds is Kafka output committed
      // with the offset: exactly one result, from the delivery that committed.
      expect(await h.committedResults()).toHaveLength(consumer === 'K3' ? 1 : 0);
    },
  );

  it('K1 loses the charge when it dies after the offset commit, before the charge', async () => {
    const h = await start({ producer: 'OB', consumer: 'K1', crashOnceAt: 'after_offset_commit' });
    await payUntilAccepted(h, 'k-1', 'ref-1');
    await h.drain();
    expect((await h.charges()).get('ref-1')).toBeUndefined();
  });

  it('K1 does not retry after an ambiguous provider failure; K2 does, and charges again', async () => {
    const results: Record<string, number | undefined> = {};
    for (const consumer of ['K1', 'K2'] as const) {
      const h = await start({
        producer: 'OB',
        consumer,
        // The first charge is committed and its answer is cut off mid-body.
        beforeProviderResponds: (n) => Promise.resolve(n === 1 ? 'break' : 'respond'),
      });
      await payUntilAccepted(h, 'k-1', 'ref-1');
      await h.drain();
      results[consumer] = (await h.charges()).get('ref-1');
      await h.close();
      harness = undefined;
    }
    expect(results).toEqual({ K1: 1, K2: 2 });
  });
});

describe('zombie consumer (prediction 13)', () => {
  // Session timeout at the broker's default minimum; the client doubles the poll
  // interval, so a handler stalled past 2 × 3 s loses its partition.
  const zombie: Record<Exclude<ConsumerDesign, 'K1'>, number> = { K2: 2, K3: 2, K4: 1, K5: 1 };

  it.each(['K2', 'K3', 'K4', 'K5'] as const)(
    '%s, a consumer that loses its partition while charging',
    async (consumer) => {
      let release: () => void = () => undefined;
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      const h = await start({
        producer: 'OB',
        consumer,
        consumers: 1,
        providerTimeoutMs: 60_000,
        maxPollIntervalMs: 3_000,
        sessionTimeoutMs: 6_000,
        // The first delivery stalls before charging until the partition has moved.
        beforeProviderCharges: (n) => (n === 1 ? released : Promise.resolve()),
      });
      const second = await h.addConsumer();
      // One partition, two instances: once the group is stable one of them owns
      // it and the other is idle. The owner receives the payment and stalls.
      await waitFor(
        () => h.assignment(0).includes(0) !== h.assignment(second).includes(0),
        30_000,
        'group stable',
      );
      const idle = h.assignment(0).includes(0) ? second : 0;
      await payUntilAccepted(h, 'k-1', 'ref-1');
      // Waits for the group coordinator, not for time: the partition moves only
      // once the stalled instance has exceeded its poll interval.
      await waitFor(() => h.assignment(idle).includes(0), 45_000, 'partition moved');
      release();
      await h.drain();
      expect((await h.charges()).get('ref-1')).toBe(zombie[consumer]);
      // Both instances charge, but only the new owner's transaction commits: the
      // stalled one is out of the group generation, so its offsets are rejected
      // and its result is aborted with them.
      expect(await h.committedResults()).toHaveLength(consumer === 'K3' ? 1 : 0);
    },
    90_000,
  );
});

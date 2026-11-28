/**
 * Run metrics on hand-built runs; every expected number is counted by hand from
 * the fixture in the same test.
 */

import { describe, expect, it } from 'vitest';

import type { AttemptOutcome, AttemptResult, RequestResult } from '../../src/runner/client.ts';
import { computeMetrics, percentile } from '../../src/runner/metrics.ts';

function attempt(
  outcome: AttemptOutcome,
  startedAtMs = 0,
  durationMs = 10,
  ids: { paymentId?: string; chargeId?: string } = {},
): AttemptResult {
  return { outcome, startedAtMs, durationMs, ...ids };
}

function request(reference: string, attempts: AttemptResult[]): RequestResult {
  const paid = attempts
    .filter((a) => a.outcome === 'paid' || a.outcome === 'replayed')
    .map((a) => a.startedAtMs + a.durationMs);
  return {
    key: `key-${reference}`,
    reference,
    attempts,
    ...(paid.length === 0 ? {} : { firstPaidAtMs: Math.min(...paid) }),
  };
}

describe('computeMetrics', () => {
  // r1: paid once, one charge.                         → fine
  // r2: dropped, then paid; two charges (c2, c3).      → duplicated, c2 orphan
  // r3: dropped ×2, never paid, one charge (c4).       → stranded, charged once, c4 orphan
  // r4: timeout ×2, never paid, no charge.             → stranded, never charged
  // r5: paid then replayed with another charge id.     → inconsistent replay
  // r6: dropped ×2, never paid, two charges (c7, c8).  → stranded, charged twice
  const requests = [
    request('r1', [attempt('paid', 0, 30, { paymentId: 'p1', chargeId: 'c1' })]),
    request('r2', [
      attempt('dropped', 0, 5),
      attempt('paid', 100, 20, { paymentId: 'p2', chargeId: 'c3' }),
    ]),
    request('r3', [attempt('dropped'), attempt('dropped', 100)]),
    request('r4', [attempt('timeout'), attempt('timeout', 100)]),
    request('r5', [
      attempt('paid', 0, 40, { paymentId: 'p5', chargeId: 'c5' }),
      attempt('replayed', 100, 10, { paymentId: 'p5', chargeId: 'c6' }),
    ]),
    request('r6', [attempt('dropped'), attempt('dropped', 100)]),
  ];
  const ledger = [
    { id: 'c1', reference: 'r1' },
    { id: 'c2', reference: 'r2' },
    { id: 'c3', reference: 'r2' },
    { id: 'c4', reference: 'r3' },
    { id: 'c5', reference: 'r5' },
    { id: 'c6', reference: 'r5' },
    { id: 'c7', reference: 'r6' },
    { id: 'c8', reference: 'r6' },
  ];
  const payments = [
    { reference: 'r1', status: 'completed', chargeId: 'c1' },
    { reference: 'r2', status: 'completed', chargeId: 'c3' },
    { reference: 'r3', status: 'pending', chargeId: null },
    { reference: 'r5', status: 'completed', chargeId: 'c5' },
    // Points at r1's charge: the record contradicts the ledger.
    { reference: 'r6', status: 'completed', chargeId: 'c1' },
  ] as const;
  const metrics = computeMetrics(requests, ledger, payments);

  it('counts every request in the denominator, including the never-charged r4', () => {
    expect(metrics.requests).toBe(6);
    expect(metrics.safety.chargesHistogram).toEqual({ '0': 1, '1': 2, '2': 3 });
  });

  it('safety: r2, r5 and r6 were charged twice', () => {
    expect(metrics.safety.duplicated).toBe(3);
    expect(metrics.safety.rate).toBeCloseTo(3 / 6, 15);
  });

  it('liveness: r3, r4 and r6 were never answered 201, split by charges', () => {
    expect(metrics.liveness.stranded).toBe(3);
    expect(metrics.liveness.rate).toBeCloseTo(3 / 6, 15);
    expect(metrics.liveness.strandedByCharges).toEqual({ zero: 1, one: 1, more: 1 });
  });

  it('ledger: r6 points at r1 charge; c2, c4, c6, c7 and c8 are orphans', () => {
    expect(metrics.ledger).toEqual({
      recordedUnknownCharge: 0,
      recordedOtherRequestsCharge: 1,
      orphanCharges: 5,
    });
  });

  it('replay: r5 got two different results', () => {
    expect(metrics.replay.inconsistent).toBe(1);
  });

  it('latency: first 201 at 30, 120 and 40 ms', () => {
    // Nearest rank over [30, 40, 120]: p50 is the 2nd value, p99 the 3rd.
    expect(metrics.latencyMs).toEqual({ p50: 40, p99: 120 });
  });

  it('attempts by outcome', () => {
    expect(metrics.attempts).toEqual({
      total: 11,
      byOutcome: { paid: 3, replayed: 1, dropped: 5, timeout: 2 },
    });
  });

  it('counts a recorded charge id the provider never issued', () => {
    const m = computeMetrics(
      [request('r1', [attempt('paid', 0, 1, { paymentId: 'p', chargeId: 'ghost' })])],
      [],
      [{ reference: 'r1', status: 'completed', chargeId: 'ghost' }],
    );
    expect(m.ledger.recordedUnknownCharge).toBe(1);
    expect(m.safety.chargesHistogram).toEqual({ '0': 1 });
  });

  // README: stranded is every request with no 201 by the end of the retry
  // budget. A refusal is one of them; `refused` says why, it does not remove it.
  it('counts a refused request as stranded, and as refused', () => {
    const m = computeMetrics(
      [
        request('r1', [attempt('key_reused')]),
        request('r2', [attempt('bad_request')]),
        // Refused after an earlier attempt charged: stranded with one charge.
        request('r3', [attempt('timeout'), attempt('key_reused')]),
      ],
      [{ id: 'c1', reference: 'r3' }],
      [],
    );
    expect(m.refused).toBe(3);
    expect(m.liveness.stranded).toBe(3);
    expect(m.liveness.rate).toBe(1);
    expect(m.liveness.strandedByCharges).toEqual({ zero: 2, one: 1, more: 0 });
    expect(m.latencyMs).toBeNull();
  });

  it('is all zeros for an empty run, without dividing by zero', () => {
    const m = computeMetrics([], [], []);
    expect(m.safety.rate).toBe(0);
    expect(m.liveness.rate).toBe(0);
  });
});

describe('percentile', () => {
  it('uses the nearest rank', () => {
    const values = Array.from({ length: 100 }, (_, i) => i + 1);
    expect(percentile(values, 0.5)).toBe(50);
    expect(percentile(values, 0.99)).toBe(99);
    expect(percentile(values, 1)).toBe(100);
    expect(percentile([7], 0.01)).toBe(7);
  });

  it('refuses an empty list and q outside (0, 1]', () => {
    expect(() => percentile([], 0.5)).toThrow(RangeError);
    expect(() => percentile([1], 0)).toThrow(RangeError);
    expect(() => percentile([1], 1.5)).toThrow(RangeError);
  });
});

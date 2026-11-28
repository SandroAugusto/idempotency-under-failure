/**
 * Metrics of one run, as defined in the README ("Metrics, defined before any
 * run"). Pure: computed from what the client saw, the provider's ledger and the
 * API's rows, all read after the run. Every rate is over all logical requests,
 * including those that were never charged.
 */

import type { AttemptOutcome, RequestResult } from './client.ts';

export interface LedgerCharge {
  readonly id: string;
  readonly reference: string;
}

export interface RecordedPayment {
  readonly reference: string;
  readonly status: 'pending' | 'completed';
  readonly chargeId: string | null;
}

export interface RunMetrics {
  readonly requests: number;
  /** Requests with more than one provider charge. */
  readonly safety: {
    readonly duplicated: number;
    readonly rate: number;
    /** Requests by number of provider charges, e.g. `{ "0": 3, "1": 95, "2": 2 }`. */
    readonly chargesHistogram: Readonly<Record<string, number>>;
  };
  /** Requests with no 201 by the end of the client's retry budget. */
  readonly liveness: {
    readonly stranded: number;
    readonly rate: number;
    readonly strandedByCharges: {
      readonly zero: number;
      readonly one: number;
      readonly more: number;
    };
  };
  /**
   * Requests ended by a 422 or 400 with no 201. They have no 201 by the end of the
   * retry budget, so they are stranded too and are counted there; this is the
   * same requests seen as a diagnostic. The experiment never reuses keys, so any
   * is a defect of the harness or the API.
   */
  readonly refused: number;
  readonly ledger: {
    /** Completed payments whose charge id is not in the provider's ledger. */
    readonly recordedUnknownCharge: number;
    /** Completed payments pointing at a charge made for another request. */
    readonly recordedOtherRequestsCharge: number;
    /** Provider charges that no completed payment points to. */
    readonly orphanCharges: number;
  };
  /** Requests answered 201 with more than one distinct (payment id, charge id). */
  readonly replay: { readonly inconsistent: number };
  /** Milliseconds from a request's start to its first 201, over requests that got one. */
  readonly latencyMs: { readonly p50: number; readonly p99: number } | null;
  readonly attempts: {
    readonly total: number;
    readonly byOutcome: Readonly<Record<string, number>>;
  };
}

const ratio = (part: number, whole: number) => (whole === 0 ? 0 : part / whole);

/** Nearest-rank percentile of a non-empty list; `q` in (0, 1]. */
export function percentile(values: readonly number[], q: number): number {
  if (values.length === 0) {
    throw new RangeError('percentile of an empty list');
  }
  if (!(q > 0 && q <= 1)) {
    throw new RangeError(`q must be in (0, 1], got ${String(q)}`);
  }
  const sorted = [...values].sort((a, b) => a - b);
  const value = sorted[Math.ceil(q * sorted.length) - 1];
  /* c8 ignore next 3 -- the index is within bounds for any q in (0, 1] */
  if (value === undefined) {
    throw new Error('unreachable');
  }
  return value;
}

export function computeMetrics(
  requests: readonly RequestResult[],
  ledger: readonly LedgerCharge[],
  payments: readonly RecordedPayment[],
): RunMetrics {
  const chargesByReference = new Map<string, number>();
  const referenceOfCharge = new Map<string, string>();
  for (const charge of ledger) {
    chargesByReference.set(charge.reference, (chargesByReference.get(charge.reference) ?? 0) + 1);
    referenceOfCharge.set(charge.id, charge.reference);
  }

  const histogram: Record<string, number> = {};
  let duplicated = 0;
  const stranded = { zero: 0, one: 0, more: 0 };
  let refused = 0;
  let inconsistentReplays = 0;
  const latencies: number[] = [];
  const byOutcome: Record<string, number> = {};
  let attemptsTotal = 0;

  for (const request of requests) {
    const charges = chargesByReference.get(request.reference) ?? 0;
    histogram[String(charges)] = (histogram[String(charges)] ?? 0) + 1;
    if (charges > 1) duplicated += 1;

    const paid = request.attempts.filter((a) => a.outcome === 'paid' || a.outcome === 'replayed');
    if (paid.length === 0) {
      const ended = request.attempts.at(-1)?.outcome;
      if (ended === 'key_reused' || ended === 'bad_request') {
        refused += 1;
      }
      if (charges === 0) {
        stranded.zero += 1;
      } else if (charges === 1) {
        stranded.one += 1;
      } else {
        stranded.more += 1;
      }
    }
    if (new Set(paid.map((a) => `${a.paymentId ?? ''}/${a.chargeId ?? ''}`)).size > 1) {
      inconsistentReplays += 1;
    }
    if (request.firstPaidAtMs !== undefined) {
      latencies.push(request.firstPaidAtMs);
    }
    for (const attempt of request.attempts) {
      attemptsTotal += 1;
      byOutcome[attempt.outcome] = (byOutcome[attempt.outcome] ?? 0) + 1;
    }
  }

  let recordedUnknownCharge = 0;
  let recordedOtherRequestsCharge = 0;
  const pointedTo = new Set<string>();
  for (const payment of payments) {
    if (payment.status !== 'completed' || payment.chargeId === null) continue;
    pointedTo.add(payment.chargeId);
    const chargedFor = referenceOfCharge.get(payment.chargeId);
    if (chargedFor === undefined) {
      recordedUnknownCharge += 1;
    } else if (chargedFor !== payment.reference) {
      recordedOtherRequestsCharge += 1;
    }
  }
  const orphanCharges = ledger.filter((c) => !pointedTo.has(c.id)).length;

  const strandedTotal = stranded.zero + stranded.one + stranded.more;
  return {
    requests: requests.length,
    safety: { duplicated, rate: ratio(duplicated, requests.length), chargesHistogram: histogram },
    liveness: {
      stranded: strandedTotal,
      rate: ratio(strandedTotal, requests.length),
      strandedByCharges: stranded,
    },
    refused,
    ledger: { recordedUnknownCharge, recordedOtherRequestsCharge, orphanCharges },
    replay: { inconsistent: inconsistentReplays },
    latencyMs:
      latencies.length === 0
        ? null
        : { p50: percentile(latencies, 0.5), p99: percentile(latencies, 0.99) },
    attempts: { total: attemptsTotal, byOutcome },
  };
}

export type { AttemptOutcome };

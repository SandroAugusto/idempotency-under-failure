/**
 * The phase 1 matrix: every design variant under every fault, with one shared
 * client policy. Changing anything here changes every rate, so the values are
 * printed with each report.
 */

import type { Design } from '../api/designs.ts';
import type { RetryPolicy } from './client.ts';
import type { Scenario } from './run.ts';

export interface Variant {
  readonly variant: string;
  readonly design: Design;
  /** Overrides the default reservation lease (designs C, F and G). */
  readonly reservationTtlMs?: number | null;
}

export const VARIANTS: readonly Variant[] = [
  { variant: 'A', design: 'A' },
  { variant: 'B', design: 'B' },
  { variant: 'C', design: 'C' },
  { variant: 'C (no expiry)', design: 'C', reservationTtlMs: null },
  { variant: 'D', design: 'D' },
  { variant: 'E', design: 'E' },
  { variant: 'F', design: 'F' },
  { variant: 'G', design: 'G' },
];

export const CLIENT_POLICY: RetryPolicy = {
  maxAttempts: 8,
  attemptTimeoutMs: 2_000,
  backoffBaseMs: 100,
  backoffMaxMs: 2_000,
};

/** Default lease for C, F and G: shorter than the client's retry budget, so recovery is possible. */
export const DEFAULT_RESERVATION_TTL_MS = 2_000;
export const DEFAULT_PROVIDER_TIMEOUT_MS = 1_000;

type FaultSettings = Pick<Scenario, 'duplicates' | 'provider'> &
  Partial<Pick<Scenario, 'crash'>> & {
    readonly api?: Partial<Scenario['api']>;
    readonly client?: Partial<RetryPolicy>;
  };

export const FAULTS: Readonly<Record<string, FaultSettings>> = {
  /** No fault: the cost of each design when nothing goes wrong. */
  none: { duplicates: { probability: 0, copies: 1 }, provider: { baseDelayMs: 5 } },
  'crash-after-reserve': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5 },
    crash: { point: 'after_reserve', probability: 0.1 },
  },
  'crash-after-charge': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5 },
    crash: { point: 'after_charge', probability: 0.1 },
  },
  /** crash-after-charge at a lower and a higher probability, for the same reason. */
  'crash-after-charge-p0.05': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5 },
    crash: { point: 'after_charge', probability: 0.05 },
  },
  'crash-after-charge-p0.2': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5 },
    crash: { point: 'after_charge', probability: 0.2 },
  },
  'crash-after-record': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5 },
    crash: { point: 'after_record', probability: 0.1 },
  },
  /** One provider answer in ten arrives after the API gave up: charged, outcome unknown. */
  'slow-provider': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.1, delayMs: 1_500 } },
  },
  /**
   * The slow-provider fault against a provider that forgets idempotency keys
   * after 200 ms. A slow answer arrives 1.5 s after the charge and the API gives
   * up at 1 s, so every retry of such a request reaches the provider when its key
   * is already forgotten (README, prediction 11).
   */
  'provider-forgets-keys': {
    duplicates: { probability: 0, copies: 1 },
    provider: {
      baseDelayMs: 5,
      slow: { probability: 0.1, delayMs: 1_500 },
      keyRetentionMs: 200,
    },
  },
  /**
   * One provider request in ten takes 1.5 s to **start** charging, and the API
   * gives up at 1 s. A retry then finds no charge at the provider, although one
   * is on its way: the check-then-act window of a lookup (README, prediction 10).
   */
  'provider-slow-to-commit': {
    duplicates: { probability: 0, copies: 1 },
    provider: {
      baseDelayMs: 5,
      slow: { probability: 0.1, delayMs: 1_500, beforeCommit: true },
    },
  },
  /**
   * The same fault at a lower and a higher probability. A design that charges
   * twice under it should do so at a rate that follows the probability; a design
   * that is safe should stay at zero whatever it is.
   */
  'slow-provider-p0.05': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.05, delayMs: 1_500 } },
  },
  'slow-provider-p0.2': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.2, delayMs: 1_500 } },
  },
  /** Three in ten requests start as three concurrent copies. */
  'concurrent-duplicates': {
    duplicates: { probability: 0.3, copies: 3 },
    provider: { baseDelayMs: 50 },
  },
  /**
   * The provider is sometimes slower than the lease, the API waits for it, and
   * the client retries before it answers: a retry finds the lease expired while
   * the first attempt is still charging.
   */
  'lease-shorter-than-provider': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.2, delayMs: 800 } },
    api: { providerTimeoutMs: 3_000, reservationTtlMs: 300 },
    client: { attemptTimeoutMs: 500 },
  },
  /**
   * The same fault with the lease at 0.75 and 1.5 times the slow provider's
   * 800 ms (the fault above is 0.375). Below 1 a retry can take the reservation
   * over while the first attempt is still charging; above 1 it cannot.
   */
  'lease-0.75x-provider': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.2, delayMs: 800 } },
    api: { providerTimeoutMs: 3_000, reservationTtlMs: 600 },
    client: { attemptTimeoutMs: 500 },
  },
  'lease-1.5x-provider': {
    duplicates: { probability: 0, copies: 1 },
    provider: { baseDelayMs: 5, slow: { probability: 0.2, delayMs: 800 } },
    api: { providerTimeoutMs: 3_000, reservationTtlMs: 1_200 },
    client: { attemptTimeoutMs: 500 },
  },
};

export function scenarioFor(
  variant: Variant,
  fault: string,
  options: { readonly requests: number; readonly concurrency: number; readonly seed: number },
): Scenario {
  const settings = FAULTS[fault];
  if (settings === undefined) {
    throw new RangeError(`unknown fault ${fault}; one of ${Object.keys(FAULTS).join(', ')}`);
  }
  const ttl =
    settings.api?.reservationTtlMs !== undefined && variant.reservationTtlMs !== null
      ? settings.api.reservationTtlMs
      : variant.reservationTtlMs === undefined
        ? DEFAULT_RESERVATION_TTL_MS
        : variant.reservationTtlMs;
  return {
    variant: variant.variant,
    design: variant.design,
    fault,
    requests: options.requests,
    concurrency: options.concurrency,
    seed: options.seed,
    duplicates: settings.duplicates,
    ...(settings.crash === undefined ? {} : { crash: settings.crash }),
    provider: settings.provider,
    api: {
      providerTimeoutMs: settings.api?.providerTimeoutMs ?? DEFAULT_PROVIDER_TIMEOUT_MS,
      reservationTtlMs: ttl,
    },
    client: { ...CLIENT_POLICY, ...settings.client },
  };
}

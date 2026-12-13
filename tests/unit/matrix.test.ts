import { describe, expect, it } from 'vitest';

import {
  CLIENT_POLICY,
  DEFAULT_RESERVATION_TTL_MS,
  FAULTS,
  VARIANTS,
  scenarioFor,
} from '../../src/runner/matrix.ts';

const options = { requests: 10, concurrency: 2, seed: 1 };
const variant = (name: string) => {
  const v = VARIANTS.find((x) => x.variant === name);
  if (v === undefined) throw new Error(name);
  return v;
};

describe('scenarioFor', () => {
  it('gives C the default lease, and C (no expiry) none', () => {
    expect(scenarioFor(variant('C'), 'none', options).api.reservationTtlMs).toBe(
      DEFAULT_RESERVATION_TTL_MS,
    );
    expect(scenarioFor(variant('C (no expiry)'), 'none', options).api.reservationTtlMs).toBeNull();
  });

  it('lets a fault shorten the lease, except for the variant with no expiry', () => {
    expect(
      scenarioFor(variant('C'), 'lease-shorter-than-provider', options).api.reservationTtlMs,
    ).toBe(300);
    expect(
      scenarioFor(variant('C (no expiry)'), 'lease-shorter-than-provider', options).api
        .reservationTtlMs,
    ).toBeNull();
  });

  it('merges a fault client override into the shared policy', () => {
    const s = scenarioFor(variant('F'), 'lease-shorter-than-provider', options);
    expect(s.client).toEqual({ ...CLIENT_POLICY, attemptTimeoutMs: 500 });
    expect(scenarioFor(variant('F'), 'none', options).client).toEqual(CLIENT_POLICY);
  });

  it('has a crash plan exactly for the crash faults', () => {
    for (const fault of Object.keys(FAULTS)) {
      expect(scenarioFor(variant('A'), fault, options).crash !== undefined).toBe(
        fault.startsWith('crash-'),
      );
    }
  });

  // Prediction 11 needs the retry to arrive after the key is forgotten: the slow
  // answer must outlast the API's timeout, and the timeout the retention.
  it('makes the provider forget keys before a retry of a slow request can arrive', () => {
    const s = scenarioFor(variant('F'), 'provider-forgets-keys', options);
    const { slow, keyRetentionMs } = s.provider;
    expect(keyRetentionMs).toBe(200);
    expect(slow?.delayMs).toBeGreaterThan(s.api.providerTimeoutMs);
    expect(s.api.providerTimeoutMs).toBeGreaterThan(keyRetentionMs ?? Infinity);
    // No other fault changes the provider's key retention.
    for (const fault of Object.keys(FAULTS).filter((f) => f !== 'provider-forgets-keys')) {
      expect(scenarioFor(variant('F'), fault, options).provider.keyRetentionMs).toBeUndefined();
    }
  });

  // A sweep only says something if the swept setting is the one thing that changes.
  it('changes only the swept setting in each sweep', () => {
    const base = (fault: string) => scenarioFor(variant('C'), fault, options);
    const without = (fault: string, drop: (s: ReturnType<typeof base>) => object) => {
      const s = base(fault);
      return { ...s, fault: '', ...drop(s) };
    };
    for (const p of ['0.05', '0.2']) {
      const noSlowP = (s: ReturnType<typeof base>) => ({
        provider: { ...s.provider, slow: { ...s.provider.slow, probability: 0 } },
      });
      expect(without(`slow-provider-p${p}`, noSlowP)).toEqual(without('slow-provider', noSlowP));
      expect(base(`slow-provider-p${p}`).provider.slow?.probability).toBe(Number(p));
      const noCrashP = (s: ReturnType<typeof base>) => ({
        crash: s.crash === undefined ? undefined : { ...s.crash, probability: 0 },
      });
      expect(without(`crash-after-charge-p${p}`, noCrashP)).toEqual(
        without('crash-after-charge', noCrashP),
      );
      expect(base(`crash-after-charge-p${p}`).crash?.probability).toBe(Number(p));
    }
    const noTtl = (s: ReturnType<typeof base>) => ({ api: { ...s.api, reservationTtlMs: 0 } });
    for (const [fault, ttl] of [
      ['lease-0.75x-provider', 600],
      ['lease-1.5x-provider', 1_200],
    ] as const) {
      expect(without(fault, noTtl)).toEqual(without('lease-shorter-than-provider', noTtl));
      expect(base(fault).api.reservationTtlMs).toBe(ttl);
      expect(ttl / (base(fault).provider.slow?.delayMs ?? NaN)).toBeCloseTo(
        Number(fault.split('x')[0]?.replace('lease-', '')),
      );
    }
  });

  it('refuses an unknown fault', () => {
    expect(() => scenarioFor(variant('A'), 'meteor', options)).toThrow(/unknown fault/);
  });
});

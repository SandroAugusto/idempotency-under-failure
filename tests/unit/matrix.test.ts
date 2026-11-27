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

  it('refuses an unknown fault', () => {
    expect(() => scenarioFor(variant('A'), 'meteor', options)).toThrow(/unknown fault/);
  });
});

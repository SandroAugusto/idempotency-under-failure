import { describe, expect, it } from 'vitest';

import { CRASH_POINTS, CrashError, crashFor, crashFromEnv, noCrash } from '../../src/faults.ts';
import type { CrashPoint } from '../../src/faults.ts';

/** A `die` that records instead of killing. */
function recorder(): { died: CrashPoint[]; die: (point: CrashPoint) => never } {
  const died: CrashPoint[] = [];
  return {
    died,
    die: (point) => {
      died.push(point);
      throw new CrashError(point);
    },
  };
}

describe('crashFor', () => {
  it('dies only at the planned point, when the draw is below the probability', () => {
    const { died, die } = recorder();
    const draws = [0.2, 0.8];
    const crash = crashFor(
      { point: 'after_charge', probability: 0.5 },
      () => draws.shift() ?? 1,
      die,
    );
    crash('after_reserve');
    expect(() => {
      crash('after_charge');
    }).toThrow(CrashError);
    crash('after_charge');
    expect(died).toEqual(['after_charge']);
  });

  it('never dies at probability 0 and always at 1', () => {
    const { died, die } = recorder();
    crashFor({ point: 'after_record', probability: 0 }, () => 0, die)('after_record');
    expect(died).toEqual([]);
    expect(() => {
      crashFor({ point: 'after_record', probability: 1 }, () => 0.999999, die)('after_record');
    }).toThrow(CrashError);
  });

  it.each([-0.1, 1.1, Number.NaN])('refuses probability %d', (probability) => {
    expect(() => crashFor({ point: 'after_charge', probability })).toThrow(RangeError);
  });
});

describe('crashFromEnv', () => {
  it('is no crash when CRASH_AT is unset or empty', () => {
    expect(crashFromEnv({})).toBe(noCrash);
    expect(crashFromEnv({ CRASH_AT: '' })).toBe(noCrash);
  });

  it('accepts every crash point and refuses anything else', () => {
    for (const point of CRASH_POINTS) {
      expect(() => crashFromEnv({ CRASH_AT: point, CRASH_PROBABILITY: '0' })).not.toThrow();
    }
    expect(() => crashFromEnv({ CRASH_AT: 'after_lunch' })).toThrow(/CRASH_AT must be one of/);
    expect(() => crashFromEnv({ CRASH_AT: 'after_charge', CRASH_PROBABILITY: 'often' })).toThrow(
      RangeError,
    );
  });
});

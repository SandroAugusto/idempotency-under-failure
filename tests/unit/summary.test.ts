import { describe, expect, it } from 'vitest';

import { formatRate, median, summarize, toMarkdown } from '../../src/runner/summary.ts';
import type { RunFile } from '../../src/runner/summary.ts';

/** A run file with one report per (variant, fault, duplicated rate, stranded rate). */
function run(seed: number, cells: readonly [string, string, number, number][]): RunFile {
  return {
    options: { requests: 100, seed },
    reports: cells.map(([variant, fault, duplicated, stranded]) => ({
      scenario: { variant, fault, requests: 100 },
      metrics: { safety: { rate: duplicated }, liveness: { rate: stranded } },
    })),
  } as unknown as RunFile;
}

describe('median', () => {
  it('takes the middle value, or the mean of the two middle values', () => {
    expect(median([3, 1, 2])).toBe(2);
    expect(median([4, 1, 3, 2])).toBe(2.5);
  });
});

describe('summarize', () => {
  const [first, ...rest] = [
    run(1, [
      ['A', 'slow', 0.1, 0],
      ['F', 'slow', 0, 0.02],
    ]),
    run(2, [
      ['A', 'slow', 0.14, 0],
      ['F', 'slow', 0, 0],
    ]),
    run(3, [
      ['A', 'slow', 0.08, 0],
      ['F', 'slow', 0, 0.01],
    ]),
  ];
  const files = [first, ...rest];

  it('gives each cell its median and range across seeds', () => {
    const [a] = summarize(files);
    expect(a?.duplicated).toEqual({ median: 0.1, min: 0.08, max: 0.14, zeroUpperBound: null });
    expect(a?.requests).toBe(300);
    expect(a?.seeds).toEqual([1, 2, 3]);
  });

  // Zero cases in every seed is not a rate of zero: the bound is over all requests.
  it('bounds a rate no seed observed by the rule of three over all requests', () => {
    const [, f] = summarize(files);
    expect(f?.duplicated.zeroUpperBound).toBeCloseTo(3 / 300);
    expect(f?.stranded.zeroUpperBound).toBeNull();
  });

  it('refuses runs of different matrices', () => {
    expect(() => summarize([first, run(2, [['A', 'slow', 0.1, 0]])])).toThrow(/different matrix/);
    expect(() =>
      summarize([
        first,
        run(2, [
          ['F', 'slow', 0, 0],
          ['A', 'slow', 0.1, 0],
        ]),
      ]),
    ).toThrow(/different matrix/);
  });

  it('refuses a seed that appears twice', () => {
    expect(() => summarize([first, first])).toThrow(/more than once/);
  });

  it('refuses an empty set of runs', () => {
    expect(() => summarize([])).toThrow(/no runs/);
  });
});

describe('formatting', () => {
  it('writes the median and range, or the bound when nothing was seen', () => {
    expect(formatRate({ median: 0.106, min: 0.098, max: 0.114, zeroUpperBound: null })).toBe(
      '10.6 (9.8–11.4)',
    );
    expect(formatRate({ median: 0, min: 0, max: 0, zeroUpperBound: 0.0012 })).toBe('0.0 (< 0.2)');
    expect(formatRate({ median: 0, min: 0, max: 0, zeroUpperBound: 0.006 })).toBe('0.0 (< 0.6)');
  });

  it('puts faults in rows and variants in columns', () => {
    const md = toMarkdown(
      summarize([
        run(1, [
          ['A', 'slow', 0.1, 0],
          ['F', 'slow', 0, 0],
        ]),
      ]),
    );
    expect(md).toContain('| Fault | A | F |');
    expect(md).toContain('| slow | 10.0 (10.0–10.0) | 0.0 (< 3.0) |');
  });
});

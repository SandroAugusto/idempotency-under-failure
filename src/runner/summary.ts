/**
 * Combines the reports of several runs of the matrix, one per seed, into one
 * table per metric: for each variant and fault, the median rate across seeds and
 * its range. One run gives no interval; several seeds show how far a rate moves
 * between runs, which is what a difference between two designs has to beat.
 */

import type { RunReport } from './run.ts';

export interface RunFile {
  readonly options: { readonly requests: number; readonly seed: number };
  readonly reports: readonly RunReport[];
}

export interface CellSummary {
  readonly variant: string;
  readonly fault: string;
  readonly seeds: readonly number[];
  /** Requests over all seeds of the cell. */
  readonly requests: number;
  readonly duplicated: RateSummary;
  readonly stranded: RateSummary;
}

export interface RateSummary {
  readonly median: number;
  readonly min: number;
  readonly max: number;
  /**
   * When no seed saw a single case: the rule of three over the requests of all
   * seeds, the rate that zero cases still allows at 95 % confidence. Null otherwise.
   */
  readonly zeroUpperBound: number | null;
}

export function median(values: readonly number[]): number {
  if (values.length === 0) throw new RangeError('median of no values');
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? (sorted[mid] ?? NaN)
    : ((sorted[mid - 1] ?? NaN) + (sorted[mid] ?? NaN)) / 2;
}

function rateSummary(rates: readonly number[], requests: number): RateSummary {
  const max = Math.max(...rates);
  return {
    median: median(rates),
    min: Math.min(...rates),
    max,
    zeroUpperBound: max === 0 ? 3 / requests : null,
  };
}

/**
 * Cells in the order of the first file. Every file must hold the same cells and
 * a different seed: a summary that silently mixed matrices or repeated a seed
 * would report a spread that is not there.
 */
export function summarize(files: readonly RunFile[]): CellSummary[] {
  const first = files[0];
  if (first === undefined) throw new RangeError('no runs to summarize');
  const seeds = files.map((f) => f.options.seed);
  if (new Set(seeds).size !== seeds.length) {
    throw new RangeError(`a seed appears more than once: ${seeds.join(', ')}`);
  }
  const key = (r: RunReport) => `${r.scenario.variant}\u0000${r.scenario.fault}`;
  const cells = first.reports.map(key);
  for (const file of files) {
    const these = file.reports.map(key);
    if (these.length !== cells.length || these.some((k, i) => k !== cells[i])) {
      throw new RangeError(`seed ${String(file.options.seed)} ran a different matrix`);
    }
  }
  return first.reports.map((report, i) => {
    const runs = files.map((f) => f.reports[i]).filter((r) => r !== undefined);
    const requests = runs.reduce((sum, r) => sum + r.scenario.requests, 0);
    return {
      variant: report.scenario.variant,
      fault: report.scenario.fault,
      seeds,
      requests,
      duplicated: rateSummary(
        runs.map((r) => r.metrics.safety.rate),
        requests,
      ),
      stranded: rateSummary(
        runs.map((r) => r.metrics.liveness.rate),
        requests,
      ),
    };
  });
}

const pct = (x: number) => (100 * x).toFixed(1);

/** "10.6 (9.8–11.4)", or "0.0 (< 0.1)" when no seed saw a case. */
export function formatRate(rate: RateSummary): string {
  // An upper bound is rounded up: rounding 0.12 % to "< 0.1" would claim more than the data allows.
  if (rate.zeroUpperBound !== null) {
    return `0.0 (< ${(Math.ceil(1000 * rate.zeroUpperBound) / 10).toFixed(1)})`;
  }
  return `${pct(rate.median)} (${pct(rate.min)}–${pct(rate.max)})`;
}

/** One Markdown table per metric: faults as rows, variants as columns. */
export function toMarkdown(cells: readonly CellSummary[]): string {
  const variants = [...new Set(cells.map((c) => c.variant))];
  const faults = [...new Set(cells.map((c) => c.fault))];
  const cell = new Map(cells.map((c) => [`${c.variant}\u0000${c.fault}`, c]));
  const table = (title: string, pick: (c: CellSummary) => RateSummary) => {
    const lines = [
      `**${title}**`,
      '',
      `| Fault | ${variants.join(' | ')} |`,
      `| --- | ${variants.map(() => '---:').join(' | ')} |`,
    ];
    for (const fault of faults) {
      const row = variants.map((v) => {
        const c = cell.get(`${v}\u0000${fault}`);
        return c === undefined ? '' : formatRate(pick(c));
      });
      lines.push(`| ${fault} | ${row.join(' | ')} |`);
    }
    return lines.join('\n');
  };
  const seeds = cells[0]?.seeds ?? [];
  return [
    `Seeds ${seeds.join(', ')}; ${String(cells[0]?.requests ?? 0)} requests per cell over all seeds.`,
    'Each cell: median across seeds, then the lowest and highest seed in brackets, in percent of',
    'all requests. Where no seed saw a case: "< x", the rate that zero cases in all seeds still',
    'allows at 95 % confidence (rule of three).',
    '',
    table('Requests charged more than once', (c) => c.duplicated),
    '',
    table('Requests with no 201 by the end of the retry budget', (c) => c.stranded),
    '',
  ].join('\n');
}

/**
 * `pnpm experiment [--requests N] [--concurrency N] [--seed N] [--only VARIANT[,FAULT]] [--out FILE]`
 *
 * Runs the phase 1 matrix (src/runner/matrix.ts) against DATABASE_URL (default:
 * the compose Postgres), prints one line per run as it finishes, and writes every
 * report, scenario settings included, as JSON to `--out`.
 */

import { mkdir, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import { parseArgs } from 'node:util';

import { FAULTS, VARIANTS, scenarioFor } from './matrix.ts';
import { runScenario } from './run.ts';
import type { RunReport } from './run.ts';

const { values } = parseArgs({
  options: {
    requests: { type: 'string', default: '200' },
    concurrency: { type: 'string', default: '10' },
    seed: { type: 'string', default: '1' },
    only: { type: 'string' },
    out: { type: 'string', default: 'results/phase1.json' },
  },
});

function positiveInteger(name: string, value: string): number {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 1) {
    throw new RangeError(`--${name} must be a positive integer, got "${value}"`);
  }
  return n;
}

const options = {
  requests: positiveInteger('requests', values.requests),
  concurrency: positiveInteger('concurrency', values.concurrency),
  seed: positiveInteger('seed', values.seed),
};
const [onlyVariant, onlyFault] = values.only?.split(',') ?? [];
const databaseUrl = process.env.DATABASE_URL ?? 'postgres://app:app@127.0.0.1:5432/app';

const percent = (x: number) => `${(100 * x).toFixed(1)} %`;
const reports: RunReport[] = [];
process.stdout.write(
  'variant          fault                         crashes  >1 charge  stranded (0/1/>1)  orphans  replay≠  p50 ms  p99 ms\n',
);
for (const fault of Object.keys(FAULTS)) {
  if (onlyFault !== undefined && fault !== onlyFault) continue;
  for (const variant of VARIANTS) {
    if (onlyVariant !== undefined && variant.variant !== onlyVariant) continue;
    const report = await runScenario(scenarioFor(variant, fault, options), databaseUrl);
    reports.push(report);
    const m = report.metrics;
    const s = m.liveness.strandedByCharges;
    process.stdout.write(
      [
        variant.variant.padEnd(16),
        fault.padEnd(29),
        String(report.crashes).padStart(7),
        percent(m.safety.rate).padStart(10),
        `${percent(m.liveness.rate)} (${String(s.zero)}/${String(s.one)}/${String(s.more)})`.padStart(
          18,
        ),
        String(m.ledger.orphanCharges).padStart(8),
        String(m.replay.inconsistent).padStart(8),
        (m.latencyMs?.p50.toFixed(0) ?? '-').padStart(7),
        (m.latencyMs?.p99.toFixed(0) ?? '-').padStart(7),
      ].join(' ') + '\n',
    );
    const ledgerDefects = m.ledger.recordedUnknownCharge + m.ledger.recordedOtherRequestsCharge;
    if (ledgerDefects > 0 || m.refused > 0) {
      process.stdout.write(
        `  ! ${String(ledgerDefects)} recorded payment(s) contradict the ledger, ${String(m.refused)} refused\n`,
      );
    }
  }
}

await mkdir(dirname(values.out), { recursive: true });
await writeFile(
  values.out,
  `${JSON.stringify({ generatedAt: new Date().toISOString(), options, reports }, null, 2)}\n`,
);
process.stdout.write(`\nwrote ${values.out}\n`);

/**
 * The fault runner end to end, with the API as a real child process killed by
 * `SIGKILL` at a crash point and restarted. Checks what review of #2 asked before
 * any quantitative conclusion: real process death, then both the API's rows and
 * the provider's ledger.
 */

import { describe, expect, it } from 'vitest';

import { scenarioFor } from '../../src/runner/matrix.ts';
import type { Variant } from '../../src/runner/matrix.ts';
import { runScenario } from '../../src/runner/run.ts';
import { DATABASE_URL } from './harness.ts';

const small = { requests: 30, concurrency: 5, seed: 7 };

/** A small run with crashes three times as likely as in the matrix, so every run has some. */
async function run(variant: Variant, fault: string) {
  const scenario = scenarioFor(variant, fault, small);
  if (scenario.crash === undefined) {
    throw new Error(`${fault} is not a crash fault`);
  }
  return runScenario({ ...scenario, crash: { ...scenario.crash, probability: 0.3 } }, DATABASE_URL);
}

describe('crash after the charge, with real SIGKILL and restart', () => {
  it('B charges some requests more than once; every recorded payment matches the ledger', async () => {
    const report = await run({ variant: 'B', design: 'B' }, 'crash-after-charge');
    const m = report.metrics;
    expect(report.crashes).toBeGreaterThan(0);
    expect(m.requests).toBe(30);
    expect(m.safety.duplicated).toBeGreaterThan(0);
    // Duplicates are charges nobody recorded, never a record pointing at the wrong charge.
    expect(m.ledger.recordedUnknownCharge).toBe(0);
    expect(m.ledger.recordedOtherRequestsCharge).toBe(0);
    expect(m.ledger.orphanCharges).toBeGreaterThan(0);
    expect(m.refused).toBe(0);
  });

  it('F never charges a request twice, and every charge is accounted for', async () => {
    const report = await run({ variant: 'F', design: 'F' }, 'crash-after-charge');
    const m = report.metrics;
    expect(report.crashes).toBeGreaterThan(0);
    expect(m.safety.duplicated).toBe(0);
    expect(m.ledger.recordedUnknownCharge).toBe(0);
    expect(m.ledger.recordedOtherRequestsCharge).toBe(0);
    expect(m.replay.inconsistent).toBe(0);
    // An orphan in F can only be the single charge of a request still stranded.
    expect(m.ledger.orphanCharges).toBe(m.liveness.strandedByCharges.one);
    expect(m.refused).toBe(0);
  });

  it('G never charges a request twice: the takeover finds the charge at the provider', async () => {
    const report = await run({ variant: 'G', design: 'G' }, 'crash-after-charge');
    const m = report.metrics;
    expect(report.crashes).toBeGreaterThan(0);
    expect(m.safety.duplicated).toBe(0);
    expect(m.ledger.recordedUnknownCharge).toBe(0);
    expect(m.ledger.recordedOtherRequestsCharge).toBe(0);
    expect(m.replay.inconsistent).toBe(0);
    expect(m.refused).toBe(0);
  });
}, 120_000);

/**
 * Provider faults through the whole runner: the scenario's provider settings have
 * to reach the provider fake for these to hold, and the claims are read from the
 * provider's ledger. Half of the provider requests are slow, so that a small run
 * has plenty of them.
 */
async function runProviderFault(variant: Variant, fault: string) {
  const scenario = scenarioFor(variant, fault, { requests: 20, concurrency: 5, seed: 7 });
  const { slow } = scenario.provider;
  if (slow === undefined) {
    throw new Error(`${fault} has no slow provider requests`);
  }
  const report = await runScenario(
    { ...scenario, provider: { ...scenario.provider, slow: { ...slow, probability: 0.5 } } },
    DATABASE_URL,
  );
  expect(report.metrics.requests).toBe(20);
  expect(report.metrics.ledger.recordedUnknownCharge).toBe(0);
  expect(report.metrics.ledger.recordedOtherRequestsCharge).toBe(0);
  return report.metrics;
}

describe('provider faults, through the runner', () => {
  const F = { variant: 'F', design: 'F' } as const;
  const G = { variant: 'G', design: 'G' } as const;

  it('F charges once after a slow answer while the provider keeps its key', async () => {
    expect((await runProviderFault(F, 'slow-provider')).safety.duplicated).toBe(0);
  });

  it('F charges twice once the provider has forgotten the key; G does not', async () => {
    expect((await runProviderFault(F, 'provider-forgets-keys')).safety.duplicated).toBeGreaterThan(
      0,
    );
    expect((await runProviderFault(G, 'provider-forgets-keys')).safety.duplicated).toBe(0);
  });

  it('G charges twice when the first request has not charged yet; F does not', async () => {
    expect(
      (await runProviderFault(G, 'provider-slow-to-commit')).safety.duplicated,
    ).toBeGreaterThan(0);
    expect((await runProviderFault(F, 'provider-slow-to-commit')).safety.duplicated).toBe(0);
  });
}, 180_000);

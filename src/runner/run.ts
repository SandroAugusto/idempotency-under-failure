/**
 * One run of the experiment: a design, a fault, a number of logical requests.
 *
 * The provider fake runs in this process (it is the external system and never
 * crashes); the API runs as a supervised child process and is killed for real at
 * its crash points. A `SIGKILL` kills everything the process was doing, not just
 * the request that reached the crash point: other requests in flight die with it,
 * at whatever step they were. That is what a crash is, so it is measured as such.
 *
 * After the client finishes, the API is stopped gracefully: it finishes the
 * handlers still running (an attempt the client gave up on is still waiting for
 * the provider) before it exits, so that stopping never leaves a charge
 * unrecorded. Then the provider's ledger and the API's rows are read and compared
 * (src/runner/metrics.ts).
 */

import { createServer } from 'node:net';
import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';

import pg from 'pg';

import { resetApiSchema } from '../api/designs.ts';
import type { Design } from '../api/designs.ts';
import type { CrashPlan } from '../faults.ts';
import { createPspServer, providerIdle, resetPspSchema } from '../psp/server.ts';
import { seededRandom } from '../random.ts';
import { runRequest } from './client.ts';
import type { RequestResult, RetryPolicy } from './client.ts';
import { computeMetrics } from './metrics.ts';
import type { LedgerCharge, RecordedPayment, RunMetrics } from './metrics.ts';
import { ApiSupervisor } from './supervisor.ts';

export interface Scenario {
  /** Label of the design variant, e.g. `C` or `C (no expiry)`. */
  readonly variant: string;
  readonly design: Design;
  /** Label of the fault, e.g. `crash-after-charge`. */
  readonly fault: string;
  readonly requests: number;
  /** Logical requests in flight at once. */
  readonly concurrency: number;
  readonly seed: number;
  /** Share of logical requests that start with `copies` concurrent attempts. */
  readonly duplicates: { readonly probability: number; readonly copies: number };
  readonly crash?: CrashPlan;
  readonly provider: {
    /** Delay of every provider answer, after the charge is committed. */
    readonly baseDelayMs: number;
    /**
     * Share of provider requests that take `delayMs`. By default the charge is
     * committed at once and the answer is late. With `beforeCommit`, the request
     * waits that long **before** charging: for the caller the same silence, but
     * the charge does not exist yet when a retry looks for it.
     */
    readonly slow?: {
      readonly probability: number;
      readonly delayMs: number;
      readonly beforeCommit?: boolean;
    };
    /**
     * How long the provider remembers an idempotency key, in milliseconds;
     * forever when absent. Real providers forget keys after a retention period.
     */
    readonly keyRetentionMs?: number;
  };
  readonly api: {
    readonly providerTimeoutMs: number;
    readonly reservationTtlMs: number | null;
  };
  readonly client: RetryPolicy;
}

export interface RunReport {
  readonly scenario: Scenario;
  /** API incarnations killed by a crash point. */
  readonly crashes: number;
  readonly durationMs: number;
  readonly metrics: RunMetrics;
}

/** Waited after stopping the API, so in-flight provider calls can commit or fail. */
const SETTLE_MS = 500;
/**
 * Added to the provider timeout to bound how long the API may take to drain when
 * stopped: a handler waits for the provider at most that long, then does its
 * database work.
 */
const STOP_MARGIN_MS = 2_000;

export async function runScenario(scenario: Scenario, databaseUrl: string): Promise<RunReport> {
  const pool = new pg.Pool({ connectionString: databaseUrl, max: 20 });
  const started = performance.now();
  await resetPspSchema(pool);
  await resetApiSchema(pool, scenario.design);

  const providerRandom = seededRandom(scenario.seed * 7 + 1);
  const { slow } = scenario.provider;
  // The provider behaves like a real one and honours forwarded keys; only design F
  // forwards them, so for every other design this changes nothing.
  const slowBeforeCommit = new Set<number>();
  const psp = createPspServer({
    pool,
    honourKeys: true,
    ...(scenario.provider.keyRetentionMs === undefined
      ? {}
      : { keyRetentionMs: scenario.provider.keyRetentionMs }),
    respondDelayMs: (n) => {
      // One draw per request, whichever side of the commit the delay falls on,
      // so the set of slow requests depends only on the seed.
      if (slow === undefined || providerRandom() >= slow.probability) {
        return scenario.provider.baseDelayMs;
      }
      if (slow.beforeCommit === true) {
        slowBeforeCommit.add(n);
        return scenario.provider.baseDelayMs;
      }
      return slow.delayMs;
    },
    beforeCharge: async (n) => {
      if (slow !== undefined && slowBeforeCommit.delete(n)) {
        await new Promise((resolve) => setTimeout(resolve, slow.delayMs));
      }
    },
  });
  const providerUrl = await listen(psp);
  const port = await freePort();
  const supervisor = new ApiSupervisor({
    port,
    seed: scenario.seed * 7 + 2,
    stopGraceMs: scenario.api.providerTimeoutMs + STOP_MARGIN_MS,
    env: {
      DATABASE_URL: databaseUrl,
      DESIGN: scenario.design,
      PROVIDER_URL: providerUrl,
      PROVIDER_TIMEOUT_MS: String(scenario.api.providerTimeoutMs),
      RESERVATION_TTL_MS:
        scenario.api.reservationTtlMs === null ? 'none' : String(scenario.api.reservationTtlMs),
      ...(scenario.crash === undefined
        ? {}
        : {
            CRASH_AT: scenario.crash.point,
            CRASH_PROBABILITY: String(scenario.crash.probability),
          }),
    },
  });

  let results: RequestResult[];
  try {
    await supervisor.start();
    results = await runRequests(scenario, `http://127.0.0.1:${String(port)}`);
  } finally {
    await supervisor.stop();
    // A request the API gave up on may still be waiting to charge.
    await providerIdle(psp);
    await new Promise((resolve) => setTimeout(resolve, SETTLE_MS));
    psp.closeAllConnections();
    await new Promise((resolve) => psp.close(resolve));
  }
  if (supervisor.unexpectedExit !== undefined) {
    await pool.end();
    throw new Error(`run invalid: ${supervisor.unexpectedExit}`);
  }

  const ledger = (
    await pool.query<LedgerCharge>('SELECT id::text AS id, reference FROM psp.charges')
  ).rows;
  const payments = (
    await pool.query<RecordedPayment>(
      'SELECT reference, status, charge_id AS "chargeId" FROM api.payments',
    )
  ).rows;
  await pool.end();
  return {
    scenario,
    crashes: supervisor.crashes,
    durationMs: performance.now() - started,
    metrics: computeMetrics(results, ledger, payments),
  };
}

async function runRequests(scenario: Scenario, apiUrl: string): Promise<RequestResult[]> {
  const random = seededRandom(scenario.seed * 7 + 3);
  // Decided up front, so the set of duplicated requests depends only on the seed.
  const plans = Array.from({ length: scenario.requests }, (_, i) => ({
    i,
    copies: random() < scenario.duplicates.probability ? scenario.duplicates.copies : 1,
    jitterSeed: Math.floor(random() * 2 ** 31),
  }));
  const results: RequestResult[] = new Array<RequestResult>(scenario.requests);
  let next = 0;
  const worker = async () => {
    for (let plan = plans[next++]; plan !== undefined; plan = plans[next++]) {
      const id = `${String(scenario.seed)}-${String(plan.i)}`;
      results[plan.i] = await runRequest({
        apiUrl,
        key: scenario.design === 'A' ? null : `key-${id}`,
        reference: `ref-${id}`,
        amount: 1_000,
        copies: plan.copies,
        policy: scenario.client,
        random: seededRandom(plan.jitterSeed),
      });
    }
  };
  await Promise.all(Array.from({ length: scenario.concurrency }, worker));
  return results;
}

function listen(server: Server): Promise<string> {
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      resolve(`http://127.0.0.1:${String((server.address() as AddressInfo).port)}`);
    });
  });
}

/** A port that was free a moment ago; the API binds it for every incarnation. */
function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as AddressInfo;
      server.close(() => {
        resolve(port);
      });
    });
  });
}

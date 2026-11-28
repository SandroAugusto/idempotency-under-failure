/**
 * Stopping the API at the end of a run must not create a result of its own. A
 * handler outlives its connection: when the client gives up on an attempt, the
 * handler is still waiting for the provider. If the stop ends the database pool
 * under it, the charge the provider accepted is never recorded and shows up as an
 * orphan that no fault caused (review of #5).
 *
 * The order of events is set by the tests, not by timing. The provider fake
 * runs in this process, so its `beforeRespond` hook tells the test when the
 * charge is committed and holds the answer; the client then gives up, the stop
 * begins, and only when the API has stopped accepting connections is the answer
 * released.
 */

import { connect, createServer } from 'node:net';
import type { AddressInfo } from 'node:net';

import pg from 'pg';
import { afterEach, describe, expect, it } from 'vitest';

import { resetApiSchema } from '../../src/api/designs.ts';
import { createPspServer, resetPspSchema } from '../../src/psp/server.ts';
import { ApiSupervisor } from '../../src/runner/supervisor.ts';
import { DATABASE_URL } from './harness.ts';

const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    await cleanup();
  }
});

interface Scene {
  readonly pool: pg.Pool;
  readonly supervisor: ApiSupervisor;
  readonly port: number;
  /** Resolves once the provider has committed the charge; its answer is then held. */
  readonly committed: Promise<void>;
  /** Lets the provider answer. */
  readonly release: () => void;
}

/** Design B behind a supervised API process, with the provider's answer under the test's control. */
async function scene(options: {
  readonly stopGraceMs: number;
  readonly env?: Readonly<Record<string, string>>;
}): Promise<Scene> {
  const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 5 });
  cleanups.push(() => pool.end());
  await resetPspSchema(pool);
  await resetApiSchema(pool, 'B');

  let markCommitted!: () => void;
  const committed = new Promise<void>((resolve) => {
    markCommitted = resolve;
  });
  let release!: () => void;
  const held = new Promise<'respond'>((resolve) => {
    release = () => {
      resolve('respond');
    };
  });
  // Called after the charge is committed, before the provider answers.
  const psp = createPspServer({
    pool,
    honourKeys: false,
    beforeRespond: () => {
      markCommitted();
      return held;
    },
  });
  await new Promise<void>((resolve) => psp.listen(0, '127.0.0.1', resolve));
  cleanups.push(() => {
    release();
    psp.closeAllConnections();
    return new Promise((resolve) => psp.close(resolve));
  });

  const port = await freePort();
  const supervisor = new ApiSupervisor({
    port,
    seed: 1,
    stopGraceMs: options.stopGraceMs,
    env: {
      DATABASE_URL,
      DESIGN: 'B',
      PROVIDER_URL: `http://127.0.0.1:${String((psp.address() as AddressInfo).port)}`,
      PROVIDER_TIMEOUT_MS: '30000',
      RESERVATION_TTL_MS: 'none',
      ...options.env,
    },
  });
  cleanups.push(() => supervisor.stop());
  await supervisor.start();
  return { pool, supervisor, port, committed, release };
}

/**
 * Sends one payment and gives up on it once the provider has committed the
 * charge: from then on the handler runs with no client.
 */
async function payAndGiveUp(s: Scene, key: string, reference: string): Promise<void> {
  const client = new AbortController();
  const attempt = fetch(`http://127.0.0.1:${String(s.port)}/payments`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': key },
    body: JSON.stringify({ amount: 1_000, reference }),
    signal: client.signal,
  });
  await s.committed;
  client.abort();
  await expect(attempt).rejects.toThrow();
}

/** Resolves once nothing accepts connections on `port`: the API has begun to stop, or is gone. */
async function refusesConnections(port: number): Promise<void> {
  for (;;) {
    const refused = await new Promise<boolean>((resolve) => {
      const socket = connect(port, '127.0.0.1');
      socket.once('connect', () => {
        socket.destroy();
        resolve(false);
      });
      socket.once('error', () => {
        resolve(true);
      });
    });
    if (refused) {
      return;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function rowsFor(pool: pg.Pool, key: string, reference: string) {
  const charges = await pool.query<{ id: string }>(
    'SELECT id::text AS id FROM psp.charges WHERE reference = $1',
    [reference],
  );
  const payments = await pool.query<{ status: string; charge_id: string | null }>(
    'SELECT status, charge_id FROM api.payments WHERE idempotency_key = $1',
    [key],
  );
  return { charges: charges.rows, payments: payments.rows };
}

describe('graceful stop of the API process', () => {
  it('records a charge whose client already gave up before the stop', async () => {
    const s = await scene({ stopGraceMs: 10_000 });
    await payAndGiveUp(s, 'key-stop', 'ref-stop');

    const stopped = s.supervisor.stop();
    await refusesConnections(s.port);
    // The stop has begun and the handler is still waiting for the provider.
    expect((await rowsFor(s.pool, 'key-stop', 'ref-stop')).payments).toEqual([]);
    s.release();
    await stopped;

    expect(s.supervisor.unexpectedExit).toBeUndefined();
    expect(s.supervisor.crashes).toBe(0);
    const { charges, payments } = await rowsFor(s.pool, 'key-stop', 'ref-stop');
    expect(charges).toHaveLength(1);
    expect(payments).toEqual([{ status: 'completed', charge_id: charges[0]?.id }]);
  }, 30_000);

  it('counts a crash point reached while draining, and restarts nothing', async () => {
    const s = await scene({
      stopGraceMs: 10_000,
      env: { CRASH_AT: 'after_charge', CRASH_PROBABILITY: '1' },
    });
    await payAndGiveUp(s, 'key-crash', 'ref-crash');

    const stopped = s.supervisor.stop();
    await refusesConnections(s.port);
    // The handler gets the provider's answer after the stop began, and crashes.
    s.release();
    await stopped;

    expect(s.supervisor.crashes).toBe(1);
    expect(s.supervisor.unexpectedExit).toBeUndefined();
    // What a crash after the charge does: charged, nothing recorded.
    const { charges, payments } = await rowsFor(s.pool, 'key-crash', 'ref-crash');
    expect(charges).toHaveLength(1);
    expect(payments).toEqual([]);
    // Not restarted.
    await refusesConnections(s.port);
  }, 30_000);

  it('marks the run invalid when the API has to be killed to stop', async () => {
    // The provider's answer is never released, so the drain cannot finish and
    // the grace period is the only way out.
    const s = await scene({ stopGraceMs: 200 });
    await payAndGiveUp(s, 'key-kill', 'ref-kill');

    await s.supervisor.stop();

    expect(s.supervisor.unexpectedExit).toMatch(/did not stop within 200 ms/);
    expect(s.supervisor.crashes).toBe(0);
  }, 30_000);
});

/** A port that was free a moment ago. */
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

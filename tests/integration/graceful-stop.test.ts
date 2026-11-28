/**
 * Stopping the API at the end of a run must not create a result of its own. A
 * handler outlives its connection: when the client gives up on an attempt, the
 * handler is still waiting for the provider. If the stop ends the database pool
 * under it, the charge the provider accepted is never recorded and shows up as an
 * orphan that no fault caused (review of #5).
 */

import { createServer } from 'node:net';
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

describe('graceful stop of the API process', () => {
  it('records a charge whose client already gave up before the stop', async () => {
    const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 5 });
    cleanups.push(() => pool.end());
    await resetPspSchema(pool);
    await resetApiSchema(pool, 'B');

    // The provider commits the charge at once and answers 600 ms later.
    const psp = createPspServer({ pool, honourKeys: false, respondDelayMs: 600 });
    await new Promise<void>((resolve) => psp.listen(0, '127.0.0.1', resolve));
    cleanups.push(() => new Promise((resolve) => psp.close(resolve)));
    const providerUrl = `http://127.0.0.1:${String((psp.address() as AddressInfo).port)}`;

    const port = await freePort();
    const supervisor = new ApiSupervisor({
      port,
      seed: 1,
      stopGraceMs: 5_000,
      env: {
        DATABASE_URL,
        DESIGN: 'B',
        PROVIDER_URL: providerUrl,
        PROVIDER_TIMEOUT_MS: '3000',
        RESERVATION_TTL_MS: 'none',
      },
    });
    cleanups.push(() => supervisor.stop());
    await supervisor.start();

    // The client gives up after 150 ms: the handler is still waiting for the provider.
    await expect(
      fetch(`http://127.0.0.1:${String(port)}/payments`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': 'key-stop' },
        body: JSON.stringify({ amount: 1_000, reference: 'ref-stop' }),
        signal: AbortSignal.timeout(150),
      }),
    ).rejects.toThrow();

    await supervisor.stop();
    expect(supervisor.unexpectedExit).toBeUndefined();

    const charges = await pool.query<{ id: string }>(
      "SELECT id::text AS id FROM psp.charges WHERE reference = 'ref-stop'",
    );
    const payments = await pool.query<{ status: string; charge_id: string | null }>(
      "SELECT status, charge_id FROM api.payments WHERE idempotency_key = 'key-stop'",
    );
    expect(charges.rows).toHaveLength(1);
    expect(payments.rows).toEqual([{ status: 'completed', charge_id: charges.rows[0]?.id }]);
  }, 20_000);

  it('counts a crash point reached while draining, and restarts nothing', async () => {
    const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 5 });
    cleanups.push(() => pool.end());
    await resetPspSchema(pool);
    await resetApiSchema(pool, 'B');

    const psp = createPspServer({ pool, honourKeys: false, respondDelayMs: 600 });
    await new Promise<void>((resolve) => psp.listen(0, '127.0.0.1', resolve));
    cleanups.push(() => new Promise((resolve) => psp.close(resolve)));
    const providerUrl = `http://127.0.0.1:${String((psp.address() as AddressInfo).port)}`;

    const port = await freePort();
    const supervisor = new ApiSupervisor({
      port,
      seed: 1,
      stopGraceMs: 5_000,
      env: {
        DATABASE_URL,
        DESIGN: 'B',
        PROVIDER_URL: providerUrl,
        PROVIDER_TIMEOUT_MS: '3000',
        RESERVATION_TTL_MS: 'none',
        CRASH_AT: 'after_charge',
        CRASH_PROBABILITY: '1',
      },
    });
    cleanups.push(() => supervisor.stop());
    await supervisor.start();

    // The client gives up; the handler reaches the crash point 600 ms later,
    // after stop() has been called.
    await expect(
      fetch(`http://127.0.0.1:${String(port)}/payments`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': 'key-crash' },
        body: JSON.stringify({ amount: 1_000, reference: 'ref-crash' }),
        signal: AbortSignal.timeout(150),
      }),
    ).rejects.toThrow();

    await supervisor.stop();
    expect(supervisor.crashes).toBe(1);
    expect(supervisor.unexpectedExit).toBeUndefined();

    // The crash did what a crash after the charge does: charged, nothing recorded.
    const charges = await pool.query("SELECT 1 FROM psp.charges WHERE reference = 'ref-crash'");
    const payments = await pool.query(
      "SELECT 1 FROM api.payments WHERE idempotency_key = 'key-crash'",
    );
    expect(charges.rowCount).toBe(1);
    expect(payments.rowCount).toBe(0);
    // Not restarted: nothing listens on the port any more.
    await expect(fetch(`http://127.0.0.1:${String(port)}/payments`)).rejects.toThrow();
  }, 20_000);

  it('marks the run invalid when the API has to be killed to stop', async () => {
    const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 5 });
    cleanups.push(() => pool.end());
    await resetPspSchema(pool);
    await resetApiSchema(pool, 'B');

    const psp = createPspServer({ pool, honourKeys: false, respondDelayMs: 1_500 });
    await new Promise<void>((resolve) => psp.listen(0, '127.0.0.1', resolve));
    cleanups.push(() => new Promise((resolve) => psp.close(resolve)));
    const providerUrl = `http://127.0.0.1:${String((psp.address() as AddressInfo).port)}`;

    const port = await freePort();
    // A grace period shorter than the provider's answer: the drain cannot finish.
    const supervisor = new ApiSupervisor({
      port,
      seed: 1,
      stopGraceMs: 200,
      env: {
        DATABASE_URL,
        DESIGN: 'B',
        PROVIDER_URL: providerUrl,
        PROVIDER_TIMEOUT_MS: '3000',
        RESERVATION_TTL_MS: 'none',
      },
    });
    await supervisor.start();
    await expect(
      fetch(`http://127.0.0.1:${String(port)}/payments`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': 'key-kill' },
        body: JSON.stringify({ amount: 1_000, reference: 'ref-kill' }),
        signal: AbortSignal.timeout(150),
      }),
    ).rejects.toThrow();

    await supervisor.stop();
    expect(supervisor.unexpectedExit).toMatch(/did not stop within 200 ms/);
    expect(supervisor.crashes).toBe(0);
  }, 20_000);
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

/**
 * In-process harness: the provider fake and the API on ephemeral ports, each with
 * its own connection pool (they are separate systems; a shared pool would let one
 * starve the other). Crashes are simulated (src/faults.ts, `CrashError`).
 */

import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';

import pg from 'pg';

import { resetApiSchema } from '../../src/api/designs.ts';
import type { Design } from '../../src/api/designs.ts';
import { createApiServer } from '../../src/api/server.ts';
import { CrashError } from '../../src/faults.ts';
import type { Crash, CrashPoint } from '../../src/faults.ts';
import {
  chargesPerReference,
  createPspServer,
  providerIdle,
  resetPspSchema,
} from '../../src/psp/server.ts';

export const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://app:app@127.0.0.1:5432/app';

export interface HarnessOptions {
  readonly design: Design;
  readonly honourKeys?: boolean;
  /** See `PspOptions.keyRetentionMs`. */
  readonly keyRetentionMs?: number;
  readonly providerDelayMs?: number | ((requestNumber: number) => number);
  /** See `PspOptions.beforeRespond`. */
  readonly beforeProviderResponds?: (
    requestNumber: number,
    chargeId: string,
  ) => Promise<'respond' | 'break'>;
  /** See `PspOptions.beforeCharge`. */
  readonly beforeProviderCharges?: (requestNumber: number) => Promise<void>;
  readonly providerTimeoutMs?: number;
  readonly reservationTtlMs?: number | null;
  /** Crash the first time this point is reached, and never again. */
  readonly crashOnceAt?: CrashPoint;
}

export interface Harness {
  /** Sends one attempt; a dropped connection (crash) resolves to `{ status: 'dropped' }`. */
  readonly pay: (key: string | null, reference: string, amount?: number) => Promise<Attempt>;
  readonly charges: () => Promise<Map<string, number>>;
  /** Number of API connections waiting on a lock in Postgres right now. */
  readonly apiConnectionsWaitingOnLocks: () => Promise<number>;
  /**
   * Makes every idempotency key the provider holds `ms` milliseconds older, so a
   * test decides whether a key has outlived `keyRetentionMs` without waiting.
   */
  readonly ageProviderKeys: (ms: number) => Promise<void>;
  /** Resolves once the provider is handling no request (see `providerIdle`). */
  readonly providerIdle: () => Promise<void>;
  /** The API's payment rows for a key: id, status, charge id. */
  readonly paymentRows: (
    key: string,
  ) => Promise<{ id: string; status: string; charge_id: string | null }[]>;
  readonly close: () => Promise<void>;
}

export type Attempt =
  | { readonly status: number; readonly body: Record<string, unknown>; readonly replayed: boolean }
  | { readonly status: 'dropped' };

export async function startHarness(options: HarnessOptions): Promise<Harness> {
  const pspPool = new pg.Pool({ connectionString: DATABASE_URL, max: 20 });
  const apiPool = new pg.Pool({
    connectionString: DATABASE_URL,
    max: 20,
    application_name: 'api',
  });
  await resetPspSchema(pspPool);
  await resetApiSchema(apiPool, options.design);

  const psp = createPspServer({
    pool: pspPool,
    honourKeys: options.honourKeys ?? false,
    ...(options.keyRetentionMs === undefined ? {} : { keyRetentionMs: options.keyRetentionMs }),
    ...(options.providerDelayMs === undefined ? {} : { respondDelayMs: options.providerDelayMs }),
    ...(options.beforeProviderCharges === undefined
      ? {}
      : { beforeCharge: options.beforeProviderCharges }),
    ...(options.beforeProviderResponds === undefined
      ? {}
      : { beforeRespond: options.beforeProviderResponds }),
  });
  const pspUrl = await listen(psp);

  let crashed = false;
  const crash: Crash = (point) => {
    if (!crashed && point === options.crashOnceAt) {
      crashed = true;
      throw new CrashError(point);
    }
  };
  const api = createApiServer({
    pool: apiPool,
    design: options.design,
    crash,
    providerUrl: pspUrl,
    providerTimeoutMs: options.providerTimeoutMs ?? 5_000,
    reservationTtlMs: options.reservationTtlMs === undefined ? 30_000 : options.reservationTtlMs,
  });
  const apiUrl = await listen(api);

  return {
    pay: async (key, reference, amount = 1_000) => {
      try {
        const response = await fetch(`${apiUrl}/payments`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            ...(key === null ? {} : { 'idempotency-key': key }),
          },
          body: JSON.stringify({ amount, reference }),
        });
        return {
          status: response.status,
          body: (await response.json()) as Record<string, unknown>,
          replayed: response.headers.get('idempotent-replayed') === 'true',
        };
      } catch {
        return { status: 'dropped' };
      }
    },
    charges: () => chargesPerReference(pspPool),
    apiConnectionsWaitingOnLocks: async () => {
      const { rows } = await pspPool.query<{ n: string }>(
        `SELECT count(*) AS n FROM pg_stat_activity
         WHERE application_name = 'api' AND wait_event_type = 'Lock'`,
      );
      return Number(rows[0]?.n ?? 0);
    },
    ageProviderKeys: async (ms) => {
      await pspPool.query(
        'UPDATE psp.idempotency SET created_at = created_at - make_interval(secs => $1::float8)',
        [ms / 1000],
      );
    },
    providerIdle: () => providerIdle(psp),
    paymentRows: async (key) =>
      (
        await pspPool.query<{ id: string; status: string; charge_id: string | null }>(
          'SELECT id, status, charge_id FROM api.payments WHERE idempotency_key = $1 ORDER BY id',
          [key],
        )
      ).rows,
    close: async () => {
      await Promise.all([close(api), close(psp)]);
      await Promise.all([apiPool.end(), pspPool.end()]);
    },
  };
}

async function listen(server: Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${String(port)}`;
}

function close(server: Server): Promise<void> {
  server.closeAllConnections();
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error === undefined) {
        resolve();
      } else {
        reject(error);
      }
    });
  });
}

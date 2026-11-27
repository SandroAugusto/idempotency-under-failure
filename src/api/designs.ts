/**
 * The six designs of phase 1 (README, "Design"). Each takes one payment request
 * and returns what the API answers. The differences between them are the object
 * of the experiment, so each is kept as plain as the pattern it stands for.
 *
 * Shared vocabulary:
 * - **key**: the client's `Idempotency-Key`, one per logical request.
 * - **reference**: the logical request id, passed to the provider for counting
 *   only (see src/psp/server.ts); no design deduplicates on it.
 * - **crash points**: src/faults.ts. A crash inside an open transaction discards
 *   it, as a killed process's connection would.
 */

import type pg from 'pg';

import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';

export const DESIGNS = ['A', 'B', 'C', 'D', 'E', 'F'] as const;
export type Design = (typeof DESIGNS)[number];

export interface PaymentRequest {
  /** `null` only for design A, which ignores keys. */
  readonly key: string | null;
  readonly reference: string;
  /** Minor units (cents). */
  readonly amount: number;
}

export type Outcome =
  | {
      readonly status: 201;
      readonly body: { readonly paymentId: string; readonly chargeId: string };
      /** Whether this answer repeats a previously recorded result. */
      readonly replayed: boolean;
    }
  | { readonly status: 409; readonly body: { readonly error: 'in_progress' } }
  | { readonly status: 502; readonly body: { readonly error: 'provider_failed' } };

/** The provider call failed or timed out; whether it charged is unknown. */
export class ProviderError extends Error {
  override readonly name = 'ProviderError';
}

export interface DesignContext {
  readonly pool: pg.Pool;
  readonly crash: Crash;
  /**
   * Charges the provider and returns its charge id. `forwardKey` sends the
   * idempotency key along (design F). Throws {@link ProviderError}.
   */
  readonly charge: (request: PaymentRequest, forwardKey: boolean) => Promise<string>;
  /**
   * How long a reservation (designs C and F) blocks other attempts before one
   * may take it over; `null` for never, which strands a request whose process
   * died after reserving.
   */
  readonly reservationTtlMs: number | null;
}

/** Drops and recreates the API schema with the constraint `design` relies on, and no other. */
export async function resetApiSchema(pool: pg.Pool, design: Design): Promise<void> {
  const keyIndex =
    design === 'C' || design === 'D' || design === 'F'
      ? 'CREATE UNIQUE INDEX payments_key ON api.payments (idempotency_key);'
      : design === 'A'
        ? ''
        : 'CREATE INDEX payments_key ON api.payments (idempotency_key);';
  await pool.query(`
    DROP SCHEMA IF EXISTS api CASCADE;
    CREATE SCHEMA api;
    CREATE TABLE api.payments (
      id bigserial PRIMARY KEY,
      idempotency_key text,
      reference text NOT NULL,
      amount bigint NOT NULL CHECK (amount > 0),
      status text NOT NULL CHECK (status IN ('pending', 'completed')),
      charge_id text,
      locked_until timestamptz,
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    ${keyIndex}
  `);
}

export function handlePayment(
  design: Design,
  context: DesignContext,
  request: PaymentRequest,
): Promise<Outcome> {
  switch (design) {
    case 'A':
      return noKey(context, request);
    case 'B':
      return checkThenInsert(context, withKey(request));
    case 'C':
      return reserveFirst(context, withKey(request), false);
    case 'D':
      return rowLock(context, withKey(request));
    case 'E':
      return advisoryLock(context, withKey(request));
    case 'F':
      return reserveFirst(context, withKey(request), true);
  }
}

type KeyedRequest = PaymentRequest & { readonly key: string };

function withKey(request: PaymentRequest): KeyedRequest {
  if (request.key === null) {
    throw new TypeError('this design needs an idempotency key');
  }
  return { ...request, key: request.key };
}

const completed = (paymentId: string, chargeId: string, replayed: boolean): Outcome => ({
  status: 201,
  body: { paymentId, chargeId },
  replayed,
});
const inProgress: Outcome = { status: 409, body: { error: 'in_progress' } };
const providerFailed: Outcome = { status: 502, body: { error: 'provider_failed' } };

interface Row {
  id: string;
  status: 'pending' | 'completed';
  charge_id: string | null;
  expired: boolean;
}

function single<T>(rows: readonly T[]): T | undefined {
  return rows[0];
}

function requireId(rows: readonly { id: string }[]): string {
  const id = rows[0]?.id;
  if (id === undefined) {
    throw new Error('expected a row');
  }
  return id;
}

/** A: no key. Every attempt charges. */
async function noKey({ pool, crash, charge }: DesignContext, request: PaymentRequest) {
  let chargeId: string;
  try {
    chargeId = await charge(request, false);
  } catch (error) {
    if (error instanceof ProviderError) return providerFailed;
    throw error;
  }
  crash('after_charge');
  const { rows } = await pool.query<{ id: string }>(
    `INSERT INTO api.payments (reference, amount, status, charge_id)
     VALUES ($1, $2, 'completed', $3) RETURNING id`,
    [request.reference, request.amount, chargeId],
  );
  crash('after_record');
  return completed(requireId(rows), chargeId, false);
}

/** B: look the key up; if absent, charge, then record. No constraint, no lock. */
async function checkThenInsert({ pool, crash, charge }: DesignContext, request: KeyedRequest) {
  const existing = single(
    (
      await pool.query<{ id: string; charge_id: string }>(
        `SELECT id, charge_id FROM api.payments
         WHERE idempotency_key = $1 AND status = 'completed' ORDER BY id LIMIT 1`,
        [request.key],
      )
    ).rows,
  );
  if (existing !== undefined) {
    return completed(existing.id, existing.charge_id, true);
  }
  crash('after_reserve');
  let chargeId: string;
  try {
    chargeId = await charge(request, false);
  } catch (error) {
    if (error instanceof ProviderError) return providerFailed;
    throw error;
  }
  crash('after_charge');
  const { rows } = await pool.query<{ id: string }>(
    `INSERT INTO api.payments (idempotency_key, reference, amount, status, charge_id)
     VALUES ($1, $2, $3, 'completed', $4) RETURNING id`,
    [request.key, request.reference, request.amount, chargeId],
  );
  crash('after_record');
  return completed(requireId(rows), chargeId, false);
}

/**
 * C (and F with `forwardKey`): reserve the key with a unique constraint, in its
 * own committed statement, then charge, then record. A reservation that is still
 * pending blocks other attempts (409) until it expires; a provider failure
 * releases it so the client can retry.
 */
async function reserveFirst(
  { pool, crash, charge, reservationTtlMs }: DesignContext,
  request: KeyedRequest,
  forwardKey: boolean,
): Promise<Outcome> {
  const lockedUntil =
    reservationTtlMs === null
      ? "'infinity'::timestamptz"
      : `clock_timestamp() + make_interval(secs => ${String(reservationTtlMs / 1000)})`;
  const reserved = await pool.query<{ id: string }>(
    `INSERT INTO api.payments (idempotency_key, reference, amount, status, locked_until)
     VALUES ($1, $2, $3, 'pending', ${lockedUntil})
     ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`,
    [request.key, request.reference, request.amount],
  );
  let id = single(reserved.rows)?.id;
  if (id === undefined) {
    const row = single(
      (
        await pool.query<Row>(
          `SELECT id, status, charge_id, locked_until <= clock_timestamp() AS expired
           FROM api.payments WHERE idempotency_key = $1`,
          [request.key],
        )
      ).rows,
    );
    if (row === undefined) {
      // Released between our insert and this read (provider failure): ask the client to retry.
      return inProgress;
    }
    if (row.status === 'completed' && row.charge_id !== null) {
      return completed(row.id, row.charge_id, true);
    }
    if (!row.expired) {
      return inProgress;
    }
    const takenOver = await pool.query<{ id: string }>(
      `UPDATE api.payments SET locked_until = ${lockedUntil}
       WHERE id = $1 AND status = 'pending' AND locked_until <= clock_timestamp() RETURNING id`,
      [row.id],
    );
    id = single(takenOver.rows)?.id;
    if (id === undefined) {
      return inProgress;
    }
  }
  crash('after_reserve');
  let chargeId: string;
  try {
    chargeId = await charge(request, forwardKey);
  } catch (error) {
    if (error instanceof ProviderError) {
      await pool.query(`DELETE FROM api.payments WHERE id = $1 AND status = 'pending'`, [id]);
      return providerFailed;
    }
    throw error;
  }
  crash('after_charge');
  await pool.query(
    `UPDATE api.payments SET status = 'completed', charge_id = $2, locked_until = NULL
     WHERE id = $1`,
    [id, chargeId],
  );
  crash('after_record');
  return completed(id, chargeId, false);
}

/**
 * D: one transaction around everything: insert the key row, charge, record, commit.
 * Concurrent attempts wait for the whole provider call, and a crash rolls the
 * reservation back with the transaction.
 *
 * What makes them wait is the uncommitted insert itself: a second
 * `INSERT … ON CONFLICT` on the same key blocks on the unique index until the
 * first transaction ends. A `SELECT … FOR UPDATE` on the row, the usual way to
 * write this pattern, adds nothing here: removing it changes no test (README,
 * "Findings so far").
 */
async function rowLock(context: DesignContext, request: KeyedRequest): Promise<Outcome> {
  return inTransaction(
    context.pool,
    async (client) => {
      await client.query(
        `INSERT INTO api.payments (idempotency_key, reference, amount, status)
       VALUES ($1, $2, $3, 'pending') ON CONFLICT (idempotency_key) DO NOTHING`,
        [request.key, request.reference, request.amount],
      );
      const row = single(
        (
          await client.query<{ id: string; status: string; charge_id: string | null }>(
            'SELECT id, status, charge_id FROM api.payments WHERE idempotency_key = $1',
            [request.key],
          )
        ).rows,
      );
      if (row === undefined) {
        throw new Error('expected the key row');
      }
      if (row.status === 'completed' && row.charge_id !== null) {
        return { outcome: completed(row.id, row.charge_id, true), commit: true };
      }
      context.crash('after_reserve');
      let chargeId: string;
      try {
        chargeId = await context.charge(request, false);
      } catch (error) {
        if (error instanceof ProviderError) return { outcome: providerFailed, commit: false };
        throw error;
      }
      context.crash('after_charge');
      await client.query(
        `UPDATE api.payments SET status = 'completed', charge_id = $2 WHERE id = $1`,
        [row.id, chargeId],
      );
      return { outcome: completed(row.id, chargeId, false), commit: true, afterCommit: true };
    },
    context.crash,
  );
}

/**
 * E: one transaction holding an advisory lock on the key's hash for the whole
 * call; the result is recorded only when the charge succeeded. No row exists
 * until then, so a crash leaves nothing behind.
 */
async function advisoryLock(context: DesignContext, request: KeyedRequest): Promise<Outcome> {
  return inTransaction(
    context.pool,
    async (client) => {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [request.key]);
      const row = single(
        (
          await client.query<{ id: string; charge_id: string }>(
            `SELECT id, charge_id FROM api.payments
           WHERE idempotency_key = $1 AND status = 'completed' ORDER BY id LIMIT 1`,
            [request.key],
          )
        ).rows,
      );
      if (row !== undefined) {
        return { outcome: completed(row.id, row.charge_id, true), commit: true };
      }
      context.crash('after_reserve');
      let chargeId: string;
      try {
        chargeId = await context.charge(request, false);
      } catch (error) {
        if (error instanceof ProviderError) return { outcome: providerFailed, commit: false };
        throw error;
      }
      context.crash('after_charge');
      const { rows } = await client.query<{ id: string }>(
        `INSERT INTO api.payments (idempotency_key, reference, amount, status, charge_id)
       VALUES ($1, $2, $3, 'completed', $4) RETURNING id`,
        [request.key, request.reference, request.amount, chargeId],
      );
      return {
        outcome: completed(requireId(rows), chargeId, false),
        commit: true,
        afterCommit: true,
      };
    },
    context.crash,
  );
}

interface TransactionResult {
  readonly outcome: Outcome;
  readonly commit: boolean;
  /** Reach the `after_record` crash point once committed. */
  readonly afterCommit?: boolean;
}

/**
 * Runs `body` in a transaction on a dedicated connection. On a simulated crash
 * the connection is destroyed instead of rolled back, which is what Postgres
 * sees when a process is killed: the open transaction is aborted server-side.
 */
async function inTransaction(
  pool: pg.Pool,
  body: (client: pg.PoolClient) => Promise<TransactionResult>,
  crash: Crash,
): Promise<Outcome> {
  const client = await pool.connect();
  let result: TransactionResult;
  try {
    await client.query('BEGIN');
    result = await body(client);
    await client.query(result.commit ? 'COMMIT' : 'ROLLBACK');
  } catch (error) {
    if (error instanceof CrashError) {
      client.release(error);
    } else {
      await client.query('ROLLBACK').catch(() => undefined);
      client.release();
    }
    throw error;
  }
  client.release();
  if (result.afterCommit === true) {
    crash('after_record');
  }
  return result.outcome;
}

/**
 * The seven designs of phase 1 (README, "Design"). Each takes one payment request
 * and returns what the API answers. The differences between them are the object
 * of the experiment, so each is kept as plain as the pattern it stands for.
 *
 * Shared vocabulary:
 * - **key**: the client's `Idempotency-Key`, one per logical request.
 * - **reference**: the logical request id, passed to the provider for counting
 *   only (see src/psp/server.ts); no design deduplicates on it when charging.
 *   G alone reads it back: on a takeover it asks the provider for a charge with
 *   this reference.
 * - **payload identity**: a key belongs to one payment. A keyed design refuses
 *   (422) a key reused with a different amount or reference once it holds a
 *   durable record of that key: C, F and G from the reservation on, B, D and E only
 *   from a committed result. Before that, B, D and E cannot tell; see the README.
 *   The experiment never reuses a key with another payload.
 * - **crash points**: src/faults.ts. A crash inside an open transaction discards
 *   it, as a killed process's connection would.
 */

import type pg from 'pg';

import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';

export const DESIGNS = ['A', 'B', 'C', 'D', 'E', 'F', 'G'] as const;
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
  | { readonly status: 422; readonly body: { readonly error: 'key_reused' } }
  | { readonly status: 502; readonly body: { readonly error: 'provider_failed' } };

/** The provider call failed or timed out; whether it charged is unknown. */
export class ProviderError extends Error {
  override readonly name = 'ProviderError';
}

/**
 * The provider refused the call because the forwarded key belongs to a different
 * payment: definitely no new charge. Only design F forwards keys.
 */
export class ProviderKeyReusedError extends Error {
  override readonly name = 'ProviderKeyReusedError';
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
   * Asks the provider for a charge it already accepted for `request.reference`,
   * the oldest if several; `null` if none. Design G only. Throws
   * {@link ProviderError} when the provider cannot answer.
   */
  readonly findCharge: (request: PaymentRequest) => Promise<string | null>;
  /**
   * How long a reservation (designs C, F and G) blocks other attempts before one
   * may take it over; `null` for never, which strands a request whose process
   * died after reserving.
   */
  readonly reservationTtlMs: number | null;
}

/** Drops and recreates the API schema with the constraint `design` relies on, and no other. */
export async function resetApiSchema(pool: pg.Pool, design: Design): Promise<void> {
  const keyIndex =
    design === 'C' || design === 'D' || design === 'F' || design === 'G'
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
      -- Designs C, F and G: incremented on every takeover. Only the holder of the
      -- current generation may complete or release the reservation (fencing).
      generation integer NOT NULL DEFAULT 1,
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
      return reserveFirst(context, withKey(request), 'plain');
    case 'D':
      return transactionalInsert(context, withKey(request));
    case 'E':
      return advisoryLock(context, withKey(request));
    case 'F':
      return reserveFirst(context, withKey(request), 'forwardKey');
    case 'G':
      return reserveFirst(context, withKey(request), 'reconcile');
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
const keyReused: Outcome = { status: 422, body: { error: 'key_reused' } };
const providerFailed: Outcome = { status: 502, body: { error: 'provider_failed' } };

/** A stored payment row as the designs read it. `amount` comes back from `bigint` as text. */
interface PaymentRow {
  id: string;
  reference: string;
  amount: string;
  status: 'pending' | 'completed';
  charge_id: string | null;
}

const ROW_COLUMNS = 'id, reference, amount, status, charge_id';

/** Whether a stored row belongs to the same payment as `request`. */
function samePayload(row: PaymentRow, request: PaymentRequest): boolean {
  return row.reference === request.reference && Number(row.amount) === request.amount;
}

/** The answer a recorded row gives to a repeated request, or `undefined` if not completed. */
function replayOf(row: PaymentRow): Outcome | undefined {
  return row.status === 'completed' && row.charge_id !== null
    ? completed(row.id, row.charge_id, true)
    : undefined;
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
      await pool.query<PaymentRow>(
        `SELECT ${ROW_COLUMNS} FROM api.payments
         WHERE idempotency_key = $1 AND status = 'completed' ORDER BY id LIMIT 1`,
        [request.key],
      )
    ).rows,
  );
  if (existing !== undefined) {
    return samePayload(existing, request) ? (replayOf(existing) ?? inProgress) : keyReused;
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
 * How a reservation-first design protects the provider when a reservation is
 * taken over, i.e. when an earlier attempt may already have charged:
 * - `plain` (C): it does not; the new holder charges again.
 * - `forwardKey` (F): the key goes to the provider, which collapses repeats.
 * - `reconcile` (G): the new holder asks the provider whether it already charged
 *   this reference, and records that charge instead of making a new one. For
 *   providers that do not honour keys but can be queried, a common production
 *   answer. It is check-then-act against the provider: an earlier attempt whose
 *   request has not reached the provider yet is not found, and charges later.
 */
type ProviderProtection = 'plain' | 'forwardKey' | 'reconcile';

/**
 * C (and F, G; see {@link ProviderProtection}): reserve the key with a unique constraint, in its
 * own committed statement, then charge, then record. A pending reservation blocks
 * other attempts (409) until its lease expires; then one attempt may take it over.
 * A provider failure expires the lease at once, so the client can retry right
 * away, but keeps the row: the key stays bound to its payload, and a reuse with a
 * different payload is refused (422) even after an ambiguous failure.
 *
 * Every takeover increments the reservation's generation, and completing or
 * expiring it requires the generation the holder got. A holder whose lease
 * expired while it was still working therefore cannot overwrite the new holder's
 * result or release its reservation (fencing). Fencing protects the record, not
 * the provider: in C both holders may already have charged. Only F, by forwarding
 * the key, lets the provider collapse them into one charge.
 */
async function reserveFirst(
  { pool, crash, charge, findCharge, reservationTtlMs }: DesignContext,
  request: KeyedRequest,
  protection: ProviderProtection,
): Promise<Outcome> {
  // A null TTL gives a null interval, and so a lease that never ends.
  const ttlSeconds = reservationTtlMs === null ? null : reservationTtlMs / 1000;
  const lockedUntil =
    "COALESCE(clock_timestamp() + make_interval(secs => $1::float8), 'infinity'::timestamptz)";
  const reserved = await pool.query<{ id: string; generation: number }>(
    `INSERT INTO api.payments (idempotency_key, reference, amount, status, locked_until)
     VALUES ($2, $3, $4, 'pending', ${lockedUntil})
     ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, generation`,
    [ttlSeconds, request.key, request.reference, request.amount],
  );
  let held = single(reserved.rows);
  let tookOver = false;
  if (held === undefined) {
    const row = single(
      (
        await pool.query<PaymentRow & { expired: boolean }>(
          `SELECT ${ROW_COLUMNS}, locked_until <= clock_timestamp() AS expired
           FROM api.payments WHERE idempotency_key = $1`,
          [request.key],
        )
      ).rows,
    );
    if (row === undefined) {
      // Rows are never deleted, so the conflicting row is there; defensive only.
      return inProgress;
    }
    if (!samePayload(row, request)) {
      return keyReused;
    }
    const replay = replayOf(row);
    if (replay !== undefined) {
      return replay;
    }
    if (!row.expired) {
      return inProgress;
    }
    const takenOver = await pool.query<{ id: string; generation: number }>(
      `UPDATE api.payments SET locked_until = ${lockedUntil}, generation = generation + 1
       WHERE id = $2 AND status = 'pending' AND locked_until <= clock_timestamp()
       RETURNING id, generation`,
      [ttlSeconds, row.id],
    );
    held = single(takenOver.rows);
    if (held === undefined) {
      return inProgress;
    }
    tookOver = true;
  }
  const { id, generation } = held;
  crash('after_reserve');
  let chargeId: string;
  try {
    // Only a takeover can follow an earlier charge: every attempt reserves before
    // it charges, so a fresh reservation means no attempt with this key charged.
    const earlier = protection === 'reconcile' && tookOver ? await findCharge(request) : null;
    chargeId = earlier ?? (await charge(request, protection === 'forwardKey'));
  } catch (error) {
    if (error instanceof ProviderError || error instanceof ProviderKeyReusedError) {
      await pool.query(
        `UPDATE api.payments SET locked_until = clock_timestamp()
         WHERE id = $1 AND generation = $2 AND status = 'pending'`,
        [id, generation],
      );
      return error instanceof ProviderKeyReusedError ? keyReused : providerFailed;
    }
    throw error;
  }
  crash('after_charge');
  const recorded = await pool.query(
    `UPDATE api.payments SET status = 'completed', charge_id = $3, locked_until = NULL
     WHERE id = $1 AND generation = $2 AND status = 'pending'`,
    [id, generation, chargeId],
  );
  if (recorded.rowCount === 0) {
    // Our lease expired and someone else holds (or completed) the reservation.
    // Answer with what is recorded, never with our own unrecorded charge.
    const row = single(
      (await pool.query<PaymentRow>(`SELECT ${ROW_COLUMNS} FROM api.payments WHERE id = $1`, [id]))
        .rows,
    );
    return (row === undefined ? undefined : replayOf(row)) ?? inProgress;
  }
  crash('after_record');
  return completed(id, chargeId, false);
}

/**
 * D: transactional insert. One transaction around everything: insert the key
 * row, charge, record, commit. Concurrent attempts wait for the whole provider
 * call, and a crash rolls the reservation back with the transaction.
 *
 * What makes them wait is the uncommitted insert itself: a second
 * `INSERT … ON CONFLICT` on the same key blocks on the unique index until the
 * first transaction ends. A `SELECT … FOR UPDATE` on the row, the usual way to
 * write this pattern, adds nothing here: removing it changed no test (README,
 * "Findings so far").
 */
async function transactionalInsert(
  context: DesignContext,
  request: KeyedRequest,
): Promise<Outcome> {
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
          await client.query<PaymentRow>(
            `SELECT ${ROW_COLUMNS} FROM api.payments WHERE idempotency_key = $1`,
            [request.key],
          )
        ).rows,
      );
      if (row === undefined) {
        throw new Error('expected the key row');
      }
      if (!samePayload(row, request)) {
        return { outcome: keyReused, commit: false };
      }
      const replay = replayOf(row);
      if (replay !== undefined) {
        return { outcome: replay, commit: true };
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
          await client.query<PaymentRow>(
            `SELECT ${ROW_COLUMNS} FROM api.payments
             WHERE idempotency_key = $1 AND status = 'completed' ORDER BY id LIMIT 1`,
            [request.key],
          )
        ).rows,
      );
      if (row !== undefined) {
        return {
          outcome: samePayload(row, request) ? (replayOf(row) ?? inProgress) : keyReused,
          commit: true,
        };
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

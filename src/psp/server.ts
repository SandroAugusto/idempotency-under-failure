/**
 * Payment provider fake: the experiment's source of truth. Every charge it
 * accepts is a row in `psp.charges`, so "charges per logical request" is a
 * `GROUP BY reference` over that table, independent of what the API believes.
 *
 * `POST /charges` with `{ amount, reference, idempotencyKey? }` answers
 * `201 { chargeId }`. `reference` identifies the logical request for counting
 * only (like a description or metadata field on a real provider); it is never
 * used to deduplicate.
 *
 * With `honourKeys`, a repeated `idempotencyKey` returns the original charge
 * instead of creating one, as real providers do; a key repeated with a different
 * amount or reference is refused with `422 { error: 'key_reused' }` and charges
 * nothing. By default keys are kept forever, a stronger retention than any real
 * provider offers; `keyRetentionMs` makes a key reusable once it is that old,
 * as when a provider prunes old keys (README, "F's guarantee has conditions").
 * Without `honourKeys`, keys are
 * recorded and ignored. `respondDelayMs` delays the answer **after** the charge is
 * committed: the case where the provider charged and the caller timed out.
 * `beforeCharge` is the opposite case, a request that has arrived and is not
 * charged yet: the caller cannot tell the two apart, but a lookup can.
 *
 * `GET /charges?reference=…` answers `200 { chargeIds }`, oldest first: the
 * charges accepted for that reference, as a provider's search by metadata would.
 * Design G uses it to find out whether an earlier attempt already charged. It is
 * read from the same database the charges are written to, so it never lags; a
 * real provider's search may.
 */

import { createServer } from 'node:http';
import type { Server } from 'node:http';

import type pg from 'pg';

import { BadRequestError, amountField, readJsonObject, sendJson, textField } from '../http.ts';

export interface PspOptions {
  readonly pool: pg.Pool;
  readonly honourKeys: boolean;
  /**
   * With `honourKeys`: how long a key is remembered, in milliseconds. After that,
   * the same key charges again. Default: forever.
   */
  readonly keyRetentionMs?: number;
  /**
   * Delay after committing a charge, before answering, in milliseconds: a number,
   * or a function of the request's position (1 for the first request received).
   */
  readonly respondDelayMs?: number | ((requestNumber: number) => number);
  /**
   * Test control, awaited after the charge is committed and before answering,
   * with the request's position (1 for the first) and its charge id. Resolving to
   * `'break'` sends the headers and part of the body, then resets the connection:
   * the caller cannot tell whether the charge happened.
   */
  readonly beforeRespond?: (
    requestNumber: number,
    chargeId: string,
  ) => Promise<'respond' | 'break'>;
  /**
   * Test and fault control, awaited after the request is read and **before** the
   * charge is made, with the request's position (1 for the first). While it is
   * pending the request has reached the provider and nothing is committed: a
   * lookup by reference does not find it, and it will still charge later.
   */
  readonly beforeCharge?: (requestNumber: number) => Promise<void>;
}

/** Drops and recreates the provider's schema. */
export async function resetPspSchema(pool: pg.Pool): Promise<void> {
  await pool.query(`
    DROP SCHEMA IF EXISTS psp CASCADE;
    CREATE SCHEMA psp;
    CREATE TABLE psp.charges (
      id bigserial PRIMARY KEY,
      reference text NOT NULL,
      idempotency_key text,
      amount bigint NOT NULL CHECK (amount > 0),
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE INDEX ON psp.charges (reference);
    -- Only used when keys are honoured.
    CREATE TABLE psp.idempotency (
      key text PRIMARY KEY,
      reference text NOT NULL,
      amount bigint NOT NULL,
      charge_id bigint REFERENCES psp.charges (id),
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
  `);
}

/** Charges accepted per reference, for every reference that has at least one. */
export async function chargesPerReference(pool: pg.Pool): Promise<Map<string, number>> {
  const { rows } = await pool.query<{ reference: string; n: string }>(
    'SELECT reference, count(*) AS n FROM psp.charges GROUP BY reference',
  );
  return new Map(rows.map((r) => [r.reference, Number(r.n)]));
}

export function createPspServer(options: PspOptions): Server {
  if (
    options.keyRetentionMs !== undefined &&
    !(Number.isFinite(options.keyRetentionMs) && options.keyRetentionMs >= 0)
  ) {
    throw new RangeError('keyRetentionMs must be a non-negative number');
  }
  let received = 0;
  const delayFor = (n: number): number =>
    typeof options.respondDelayMs === 'function'
      ? options.respondDelayMs(n)
      : (options.respondDelayMs ?? 0);
  const running = new Set<Promise<void>>();
  const server = createServer((request, response) => {
    received += 1;
    const position = received;
    const delayMs = delayFor(position);
    const handled = (async () => {
      try {
        const url = new URL(request.url ?? '/', 'http://psp');
        if (request.method === 'GET' && url.pathname === '/charges') {
          const reference = url.searchParams.get('reference');
          if (reference === null || reference === '') {
            throw new BadRequestError('reference is required');
          }
          sendJson(response, 200, { chargeIds: await chargesFor(options.pool, reference) });
          return;
        }
        if (request.method !== 'POST' || request.url !== '/charges') {
          sendJson(response, 404, { error: 'not_found' });
          return;
        }
        const body = await readJsonObject(request);
        const amount = amountField(body);
        const reference = textField(body, 'reference');
        const key = body.idempotencyKey === undefined ? null : textField(body, 'idempotencyKey');
        await options.beforeCharge?.(position);
        const chargeId = await charge(options, { amount, reference, key });
        if (delayMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, delayMs));
        }
        const action = (await options.beforeRespond?.(position, chargeId)) ?? 'respond';
        if (action === 'break') {
          const text = JSON.stringify({ chargeId });
          response.writeHead(201, {
            'content-type': 'application/json',
            'content-length': Buffer.byteLength(text),
          });
          response.flushHeaders();
          // Destroy only once the headers and the partial body are on the wire,
          // so the caller really has a 201 and a body that never completes.
          response.write(text.slice(0, 5), () => {
            setTimeout(() => response.socket?.destroy(), 20);
          });
          return;
        }
        sendJson(response, 201, { chargeId });
      } catch (error) {
        if (error instanceof BadRequestError) {
          sendJson(response, 400, { error: error.message });
          return;
        }
        if (error instanceof KeyReusedError) {
          sendJson(response, 422, { error: 'key_reused' });
          return;
        }
        sendJson(response, 500, { error: 'internal' });
      }
    })();
    running.add(handled);
    void handled.finally(() => running.delete(handled));
  });
  inFlight.set(server, running);
  return server;
}

/** Requests still being handled, per server created by {@link createPspServer}. */
const inFlight = new WeakMap<Server, Set<Promise<void>>>();

/**
 * Resolves once the provider is handling no request. A request outlives its
 * connection: one the caller gave up on can still be waiting to charge
 * (`beforeCharge`). The ledger must not be read before this, or a charge that
 * commits a moment later is missed.
 */
export async function providerIdle(server: Server): Promise<void> {
  const running = inFlight.get(server);
  if (running === undefined) {
    throw new TypeError('not a server created by createPspServer');
  }
  while (running.size > 0) {
    await Promise.allSettled(running);
  }
}

/** Charge ids accepted for `reference`, oldest first. */
async function chargesFor(pool: pg.Pool, reference: string): Promise<string[]> {
  const { rows } = await pool.query<{ id: string }>(
    'SELECT id FROM psp.charges WHERE reference = $1 ORDER BY id',
    [reference],
  );
  return rows.map((r) => r.id);
}

async function charge(
  { pool, honourKeys, keyRetentionMs }: PspOptions,
  { amount, reference, key }: { amount: number; reference: string; key: string | null },
): Promise<string> {
  if (!honourKeys || key === null) {
    const { rows } = await pool.query<{ id: string }>(
      'INSERT INTO psp.charges (reference, idempotency_key, amount) VALUES ($1, $2, $3) RETURNING id',
      [reference, key, amount],
    );
    return firstId(rows);
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // A concurrent insert of the same key waits here until the first transaction
    // ends, then conflicts: the second request sees the first one's charge. A key
    // older than the retention is claimed afresh, as if never seen.
    const claimed = await client.query(
      `INSERT INTO psp.idempotency (key, reference, amount) VALUES ($1, $2, $3)
       ON CONFLICT (key) DO UPDATE
         SET reference = EXCLUDED.reference, amount = EXCLUDED.amount,
             charge_id = NULL, created_at = clock_timestamp()
         WHERE $4::float8 IS NOT NULL
           AND psp.idempotency.created_at <= clock_timestamp() - make_interval(secs => $4::float8)
       RETURNING key`,
      [key, reference, amount, keyRetentionMs === undefined ? null : keyRetentionMs / 1000],
    );
    if (claimed.rowCount === 0) {
      const { rows } = await client.query<{ id: string; reference: string; amount: string }>(
        'SELECT charge_id AS id, reference, amount FROM psp.idempotency WHERE key = $1',
        [key],
      );
      await client.query('COMMIT');
      const original = rows[0];
      if (
        original === undefined ||
        original.reference !== reference ||
        Number(original.amount) !== amount
      ) {
        throw new KeyReusedError();
      }
      return firstId(rows);
    }
    const { rows } = await client.query<{ id: string }>(
      'INSERT INTO psp.charges (reference, idempotency_key, amount) VALUES ($1, $2, $3) RETURNING id',
      [reference, key, amount],
    );
    const id = firstId(rows);
    await client.query('UPDATE psp.idempotency SET charge_id = $2 WHERE key = $1', [key, id]);
    await client.query('COMMIT');
    return id;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

/** A forwarded key repeated with a different payload. */
class KeyReusedError extends Error {
  override readonly name = 'KeyReusedError';
}

function firstId(rows: readonly { id: string | null }[]): string {
  const id = rows[0]?.id;
  if (id === undefined || id === null) {
    throw new Error('expected a charge id');
  }
  return id;
}

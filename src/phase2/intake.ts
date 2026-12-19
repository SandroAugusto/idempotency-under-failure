/**
 * The phase 2 API: `POST /payments` with an `Idempotency-Key` header and
 * `{ amount, reference }`. It records the request and answers
 * `202 { paymentId }`; a consumer charges the provider later.
 *
 * The request key is inserted under a unique constraint, for both producers: a
 * client retry never creates a second logical request, so the HTTP side does not
 * move phase 2's results. A retry of a recorded request answers `202` with the
 * same payment id (`idempotent-replayed: true`), or `422` if the key arrives with
 * another amount or reference.
 *
 * - **DW** (dual write): commit the request, then publish. A replay does not
 *   publish again, because the request row is what the API deduplicates on: a
 *   process that died between the commit and the publish leaves a request that
 *   is never charged.
 * - **OB** (transactional outbox): the request and an outbox row are committed in
 *   one transaction; the relay (src/phase2/relay.ts) publishes the row.
 */

import { createServer } from 'node:http';
import type { Server } from 'node:http';

import type pg from 'pg';

import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';
import { BadRequestError, amountField, readJsonObject, sendJson, textField } from '../http.ts';
import { encodeMessage } from './schema.ts';
import type { PaymentMessage, Producer } from './schema.ts';

export interface IntakeOptions {
  readonly pool: pg.Pool;
  readonly producer: Producer;
  readonly crash: Crash;
  /** DW only: publishes one payment and resolves once the broker acknowledged it. */
  readonly publish: (message: PaymentMessage) => Promise<void>;
}

const MAX_KEY_LENGTH = 200;

export function createIntakeServer(options: IntakeOptions): Server {
  const running = new Set<Promise<void>>();
  const server = createServer((request, response) => {
    const handled = (async () => {
      try {
        if (request.method !== 'POST' || request.url !== '/payments') {
          sendJson(response, 404, { error: 'not_found' });
          return;
        }
        const header = request.headers['idempotency-key'];
        if (typeof header !== 'string' || header === '' || header.length > MAX_KEY_LENGTH) {
          throw new BadRequestError(
            `Idempotency-Key must be a single value of 1 to ${String(MAX_KEY_LENGTH)} characters`,
          );
        }
        const body = await readJsonObject(request);
        const message: PaymentMessage = {
          key: header,
          reference: textField(body, 'reference'),
          amount: amountField(body),
        };
        const outcome = await accept(options, message);
        if (outcome === 'key_reused') {
          sendJson(response, 422, { error: 'key_reused' });
          return;
        }
        sendJson(
          response,
          202,
          { paymentId: outcome.paymentId },
          outcome.replayed ? { 'idempotent-replayed': 'true' } : {},
        );
      } catch (error) {
        if (error instanceof CrashError) {
          request.socket.destroy();
          return;
        }
        if (error instanceof BadRequestError) {
          sendJson(response, 400, { error: error.message });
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

const inFlight = new WeakMap<Server, Set<Promise<void>>>();

/** Resolves once no request handler of `server` is running (see the API's `handlersDrained`). */
export async function intakeDrained(server: Server): Promise<void> {
  const running = inFlight.get(server);
  if (running === undefined) {
    throw new TypeError('not a server created by createIntakeServer');
  }
  while (running.size > 0) {
    await Promise.allSettled(running);
  }
}

type Accepted = { readonly paymentId: string; readonly replayed: boolean } | 'key_reused';

async function accept(options: IntakeOptions, message: PaymentMessage): Promise<Accepted> {
  const client = await options.pool.connect();
  let inserted: string | undefined;
  try {
    await client.query('BEGIN');
    // A concurrent insert of the same key waits on the unique index until the
    // first transaction ends, then conflicts and replays.
    const { rows } = await client.query<{ id: string }>(
      `INSERT INTO p2.requests (idempotency_key, reference, amount) VALUES ($1, $2, $3)
       ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`,
      [message.key, message.reference, message.amount],
    );
    inserted = rows[0]?.id;
    if (inserted !== undefined && options.producer === 'OB') {
      await client.query('INSERT INTO p2.outbox (request_id, payload) VALUES ($1, $2)', [
        inserted,
        encodeMessage(message),
      ]);
    }
    let existing: { id: string; reference: string; amount: string } | undefined;
    if (inserted === undefined) {
      existing = (
        await client.query<{ id: string; reference: string; amount: string }>(
          'SELECT id, reference, amount FROM p2.requests WHERE idempotency_key = $1',
          [message.key],
        )
      ).rows[0];
    }
    await client.query('COMMIT');
    client.release();
    if (inserted === undefined) {
      if (
        existing === undefined ||
        existing.reference !== message.reference ||
        Number(existing.amount) !== message.amount
      ) {
        return 'key_reused';
      }
      return { paymentId: existing.id, replayed: true };
    }
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    client.release();
    throw error;
  }
  if (options.producer === 'DW') {
    options.crash('after_commit');
    await options.publish(message);
  }
  return { paymentId: inserted, replayed: false };
}

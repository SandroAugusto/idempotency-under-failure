/**
 * The API under test: `POST /payments` with an `Idempotency-Key` header (ignored
 * by design A) and `{ amount, reference }`, handled by one design
 * (src/api/designs.ts) per process.
 *
 * Answers: `201 { paymentId, chargeId }` (with `idempotent-replayed: true` when
 * repeating a recorded result), `409 { error: 'in_progress' }`, `502 { error:
 * 'provider_failed' }` (the provider failed or timed out: whether it charged is
 * unknown), `400` for a malformed request. A crash point (src/faults.ts) sends
 * nothing: the connection is dropped, as when the process dies.
 */

import { createServer } from 'node:http';
import type { Server } from 'node:http';

import type pg from 'pg';

import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';
import { BadRequestError, amountField, readJsonObject, sendJson, textField } from '../http.ts';
import { ProviderError, ProviderKeyReusedError, handlePayment } from './designs.ts';
import type { Design, DesignContext, PaymentRequest } from './designs.ts';

export interface ApiOptions {
  readonly pool: pg.Pool;
  readonly design: Design;
  readonly crash: Crash;
  /** Base URL of the provider, e.g. `http://127.0.0.1:26001` through Toxiproxy. */
  readonly providerUrl: string;
  /** Give up on the provider after this long, in milliseconds. */
  readonly providerTimeoutMs: number;
  /** See {@link DesignContext.reservationTtlMs}. */
  readonly reservationTtlMs: number | null;
}

export function createApiServer(options: ApiOptions): Server {
  if (!(Number.isFinite(options.providerTimeoutMs) && options.providerTimeoutMs > 0)) {
    throw new RangeError('providerTimeoutMs must be positive');
  }
  if (
    options.reservationTtlMs !== null &&
    !(Number.isFinite(options.reservationTtlMs) && options.reservationTtlMs >= 0)
  ) {
    throw new RangeError('reservationTtlMs must be a non-negative number or null');
  }
  const context: DesignContext = {
    pool: options.pool,
    crash: options.crash,
    reservationTtlMs: options.reservationTtlMs,
    charge: (request, forwardKey) => chargeProvider(options, request, forwardKey),
    findCharge: (request) => findProviderCharge(options, request),
  };

  const server = createServer((request, response) => {
    const handled = (async () => {
      try {
        if (request.method !== 'POST' || request.url !== '/payments') {
          sendJson(response, 404, { error: 'not_found' });
          return;
        }
        const key = idempotencyKey(request.headers['idempotency-key']);
        if (key === null && options.design !== 'A') {
          throw new BadRequestError('Idempotency-Key header is required');
        }
        const body = await readJsonObject(request);
        const payment: PaymentRequest = {
          key,
          reference: textField(body, 'reference'),
          amount: amountField(body),
        };
        const outcome = await handlePayment(options.design, context, payment);
        const replayed = outcome.status === 201 && outcome.replayed;
        sendJson(
          response,
          outcome.status,
          outcome.body,
          replayed ? { 'idempotent-replayed': 'true' } : {},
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
  const running = new Set<Promise<void>>();
  inFlight.set(server, running);
  return server;
}

/** Handlers still running, per server created by {@link createApiServer}. */
const inFlight = new WeakMap<Server, Set<Promise<void>>>();

/**
 * Resolves once no payment handler of `server` is running. A handler outlives
 * its connection: when the client gives up (attempt timeout), the handler is
 * still waiting for the provider and will record the charge when the answer
 * arrives. `server.close()` only waits for connections, so a graceful shutdown
 * must wait for this before ending the database pool; otherwise that record
 * fails and the shutdown itself creates a charge nobody recorded.
 */
export async function handlersDrained(server: Server): Promise<void> {
  const running = inFlight.get(server);
  if (running === undefined) {
    throw new TypeError('not a server created by createApiServer');
  }
  while (running.size > 0) {
    await Promise.allSettled(running);
  }
}

/**
 * Calls the provider. Everything that can fail after the request was sent (no
 * answer, a non-201 status, a body cut off mid-stream, a body that is not a
 * charge) is one outcome, {@link ProviderError}: the charge may or may not have
 * happened, and only the provider knows.
 */
export async function chargeProvider(
  options: Pick<ApiOptions, 'providerUrl' | 'providerTimeoutMs'>,
  request: PaymentRequest,
  forwardKey: boolean,
): Promise<string> {
  try {
    const response = await fetch(`${options.providerUrl}/charges`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        amount: request.amount,
        reference: request.reference,
        ...(forwardKey && request.key !== null ? { idempotencyKey: request.key } : {}),
      }),
      signal: AbortSignal.timeout(options.providerTimeoutMs),
    });
    // Read the body before judging the status: it is part of the same exchange,
    // and the timeout above covers it too.
    const text = await response.text();
    if (response.status === 422) {
      throw new ProviderKeyReusedError('provider refused a key reused with another payload');
    }
    if (response.status !== 201) {
      throw new ProviderError(`provider answered ${String(response.status)}`);
    }
    const body: unknown = JSON.parse(text);
    const chargeId =
      typeof body === 'object' && body !== null && 'chargeId' in body ? body.chargeId : undefined;
    if (typeof chargeId !== 'string' || chargeId === '') {
      throw new ProviderError('provider answered without a charge id');
    }
    return chargeId;
  } catch (error) {
    if (error instanceof ProviderError || error instanceof ProviderKeyReusedError) {
      throw error;
    }
    throw new ProviderError(`provider call failed: ${String(error)}`);
  }
}

/**
 * Asks the provider for charges already made for `request.reference` (design G).
 * Any failure is a {@link ProviderError}: without an answer, the caller cannot
 * tell whether a charge exists, and must not charge.
 */
async function findProviderCharge(
  options: ApiOptions,
  request: PaymentRequest,
): Promise<string | null> {
  let body: unknown;
  try {
    const query = new URLSearchParams({ reference: request.reference });
    const response = await fetch(`${options.providerUrl}/charges?${query.toString()}`, {
      signal: AbortSignal.timeout(options.providerTimeoutMs),
    });
    const text = await response.text();
    if (response.status !== 200) {
      throw new ProviderError(`provider lookup answered ${String(response.status)}`);
    }
    body = JSON.parse(text);
  } catch (error) {
    if (error instanceof ProviderError) throw error;
    throw new ProviderError(`provider lookup failed: ${String(error)}`);
  }
  const ids =
    typeof body === 'object' && body !== null && 'chargeIds' in body ? body.chargeIds : undefined;
  if (!Array.isArray(ids) || !ids.every((id) => typeof id === 'string' && id !== '')) {
    throw new ProviderError('provider lookup answered without a list of charge ids');
  }
  const [oldest] = ids as string[];
  return oldest ?? null;
}

/** Longest accepted `Idempotency-Key`, the same limit the provider applies to forwarded keys. */
export const MAX_KEY_LENGTH = 200;

/**
 * The key contract, one for every design: absent or empty means no key; anything
 * else must be 1 to {@link MAX_KEY_LENGTH} characters, so that a key accepted here
 * is also accepted by the provider when design F forwards it.
 */
function idempotencyKey(header: string | string[] | undefined): string | null {
  if (header === undefined || header === '') {
    return null;
  }
  if (typeof header !== 'string' || header.length > MAX_KEY_LENGTH) {
    throw new BadRequestError(
      `Idempotency-Key must be a single value of at most ${String(MAX_KEY_LENGTH)} characters`,
    );
  }
  return header;
}

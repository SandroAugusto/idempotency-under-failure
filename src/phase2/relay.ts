/**
 * Outbox relay (OB): publishes pending outbox rows in id order, one at a time,
 * and marks each row sent once the broker acknowledged it.
 *
 * Publishing and marking are two steps against two systems, so a relay that dies
 * between them publishes the row again when it restarts: the outbox loses no
 * event and can duplicate one (README, prediction 6). One relay process runs at a
 * time, so no row locking is needed.
 */

import type pg from 'pg';

import type { Crash } from '../faults.ts';
import { decodeMessage } from './schema.ts';
import type { PaymentMessage } from './schema.ts';

export interface RelayOptions {
  readonly pool: pg.Pool;
  readonly crash: Crash;
  /** Publishes one payment and resolves once the broker acknowledged it. */
  readonly publish: (message: PaymentMessage) => Promise<void>;
  /** Pause between polls of an empty outbox, in milliseconds. */
  readonly pollIntervalMs: number;
}

export interface Relay {
  /** Finishes the row in progress, then resolves; no new row is started. */
  readonly stop: () => Promise<void>;
  /** Settles when the loop ends: resolves after stop(), rejects if it failed or crashed. */
  readonly done: Promise<void>;
}

const BATCH = 50;

export function startRelay(options: RelayOptions): Relay {
  let stopping = false;
  // A call, so the loop rereads the flag that stop() sets after each await.
  const isStopping = () => stopping;
  const loop = (async () => {
    while (!isStopping()) {
      const { rows } = await options.pool.query<{ id: string; payload: string }>(
        'SELECT id, payload FROM p2.outbox WHERE sent_at IS NULL ORDER BY id LIMIT $1',
        [BATCH],
      );
      for (const row of rows) {
        if (isStopping()) break;
        await options.publish(decodeMessage(row.payload));
        options.crash('after_publish');
        await options.pool.query('UPDATE p2.outbox SET sent_at = clock_timestamp() WHERE id = $1', [
          row.id,
        ]);
      }
      if (rows.length === 0 && !isStopping()) {
        await new Promise((resolve) => setTimeout(resolve, options.pollIntervalMs));
      }
    }
  })();
  return {
    stop: async () => {
      stopping = true;
      await loop;
    },
    done: loop,
  };
}

/** Outbox rows not yet marked sent. */
export async function pendingOutboxRows(pool: pg.Pool): Promise<number> {
  const { rows } = await pool.query<{ n: string }>(
    'SELECT count(*) AS n FROM p2.outbox WHERE sent_at IS NULL',
  );
  return Number(rows[0]?.n ?? 0);
}

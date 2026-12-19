/**
 * The five consumer designs of phase 2 (README, consumer series). Each takes one
 * payment message and charges the provider; the differences are where the offset
 * commit, the record and the deduplication sit relative to the charge.
 *
 * - **K1**: commit the offset, then charge (at most once).
 * - **K2**: charge, record, then commit the offset (at least once).
 * - **K3**: K2, with the offset committed in a Kafka transaction together with a
 *   record on the results topic. The charge stays outside the transaction.
 * - **K4**: in one Postgres transaction, insert the key under a unique constraint,
 *   charge, record the charge id, commit; then commit the offset. Like phase 1's
 *   D, an ambiguous provider failure rolls the transaction back, so the next
 *   delivery charges again.
 * - **K5**: K4, plus the key forwarded to the provider as its idempotency key.
 *
 * After an ambiguous provider failure, K2–K5 throw: the offset is not committed
 * and the message is delivered again. K1 has already committed its offset, so it
 * moves on: one charge or none.
 *
 * Crash points (src/faults.ts): `after_offset_commit` (K1), `after_charge` (all).
 * A crash inside K4's or K5's transaction destroys the connection, as a killed
 * process's would.
 */

import type pg from 'pg';

import { ProviderError } from '../api/designs.ts';
import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';
import type { ConsumerDesign, PaymentMessage } from './schema.ts';

export interface ConsumerContext {
  readonly pool: pg.Pool;
  readonly crash: Crash;
  /** Charges the provider; `forwardKey` sends the key along (K5). Throws `ProviderError`. */
  readonly charge: (message: PaymentMessage, forwardKey: boolean) => Promise<string>;
  /** Commits the offset after this message (K1, K2, K4, K5). */
  readonly commitOffset: () => Promise<void>;
  /** K3: commits the offset after this message and a results record in one Kafka transaction. */
  readonly commitInTransaction: (chargeId: string) => Promise<void>;
}

/** What one delivery did, for tests and logs; the ledger is the provider's table. */
export type Handled = 'charged' | 'skipped_duplicate' | 'gave_up';

export async function handleMessage(
  design: ConsumerDesign,
  context: ConsumerContext,
  message: PaymentMessage,
): Promise<Handled> {
  switch (design) {
    case 'K1':
      return commitThenCharge(context, message);
    case 'K2':
      return chargeThenCommit(context, message, 'plain');
    case 'K3':
      return chargeThenCommit(context, message, 'transaction');
    case 'K4':
      return deduplicateInTransaction(context, message, false);
    case 'K5':
      return deduplicateInTransaction(context, message, true);
  }
}

async function record(pool: pg.Pool, message: PaymentMessage, chargeId: string): Promise<void> {
  await pool.query(
    'INSERT INTO p2.charges (idempotency_key, reference, charge_id) VALUES ($1, $2, $3)',
    [message.key, message.reference, chargeId],
  );
}

async function commitThenCharge(
  { pool, crash, charge, commitOffset }: ConsumerContext,
  message: PaymentMessage,
): Promise<Handled> {
  await commitOffset();
  crash('after_offset_commit');
  let chargeId: string;
  try {
    chargeId = await charge(message, false);
  } catch (error) {
    if (error instanceof ProviderError) {
      // The offset is committed: this message will not come back.
      return 'gave_up';
    }
    throw error;
  }
  crash('after_charge');
  await record(pool, message, chargeId);
  return 'charged';
}

async function chargeThenCommit(
  { pool, crash, charge, commitOffset, commitInTransaction }: ConsumerContext,
  message: PaymentMessage,
  commit: 'plain' | 'transaction',
): Promise<Handled> {
  // A ProviderError propagates: no commit, the message is delivered again.
  const chargeId = await charge(message, false);
  crash('after_charge');
  await record(pool, message, chargeId);
  await (commit === 'plain' ? commitOffset() : commitInTransaction(chargeId));
  return 'charged';
}

async function deduplicateInTransaction(
  { pool, crash, charge, commitOffset }: ConsumerContext,
  message: PaymentMessage,
  forwardKey: boolean,
): Promise<Handled> {
  const client = await pool.connect();
  let handled: Handled;
  try {
    await client.query('BEGIN');
    // A concurrent delivery of the same key waits here, on the unique index, until
    // this transaction ends; then it conflicts and skips.
    const { rows } = await client.query<{ id: string }>(
      `INSERT INTO p2.charges (idempotency_key, reference) VALUES ($1, $2)
       ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`,
      [message.key, message.reference],
    );
    const id = rows[0]?.id;
    if (id === undefined) {
      handled = 'skipped_duplicate';
    } else {
      const chargeId = await charge(message, forwardKey);
      crash('after_charge');
      await client.query('UPDATE p2.charges SET charge_id = $2 WHERE id = $1', [id, chargeId]);
      handled = 'charged';
    }
    await client.query('COMMIT');
  } catch (error) {
    if (error instanceof CrashError) {
      client.release(error);
    } else {
      // Includes ProviderError and ProviderKeyReusedError: the row goes with the
      // transaction, and the next delivery charges again (see the module doc).
      await client.query('ROLLBACK').catch(() => undefined);
      client.release();
    }
    throw error;
  }
  client.release();
  await commitOffset();
  return handled;
}

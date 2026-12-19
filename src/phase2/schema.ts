/**
 * Phase 2 (README, "Phase 2 — Kafka"): the API records the request and answers
 * `202`; a consumer charges the provider. Shared names and the database schema.
 *
 * - `p2.requests`: one row per logical request, unique on the idempotency key,
 *   for every variant (the API side is fixed for the whole phase).
 * - `p2.outbox`: rows the relay publishes (OB only).
 * - `p2.charges`: what the consumers record after charging. K4 and K5 insert
 *   their row before charging, in the transaction that holds the charge, under a
 *   unique key: that is their deduplication. K1–K3 insert after charging, with
 *   no constraint: a record, not a check.
 */

import type pg from 'pg';

export const PRODUCERS = ['DW', 'OB'] as const;
export type Producer = (typeof PRODUCERS)[number];

export const CONSUMERS = ['K1', 'K2', 'K3', 'K4', 'K5'] as const;
export type ConsumerDesign = (typeof CONSUMERS)[number];

/** The payment as published: one Kafka record per logical request, keyed by `key`. */
export interface PaymentMessage {
  readonly key: string;
  readonly reference: string;
  /** Minor units (cents). */
  readonly amount: number;
}

export function encodeMessage(message: PaymentMessage): string {
  return JSON.stringify(message);
}

export function decodeMessage(value: Buffer | string | null | undefined): PaymentMessage {
  const parsed: unknown = JSON.parse(value?.toString() ?? 'null');
  if (
    typeof parsed !== 'object' ||
    parsed === null ||
    !('key' in parsed) ||
    !('reference' in parsed) ||
    !('amount' in parsed) ||
    typeof parsed.key !== 'string' ||
    typeof parsed.reference !== 'string' ||
    typeof parsed.amount !== 'number' ||
    !Number.isSafeInteger(parsed.amount) ||
    parsed.amount <= 0
  ) {
    throw new TypeError(`not a payment message: ${String(value)}`);
  }
  return { key: parsed.key, reference: parsed.reference, amount: parsed.amount };
}

/** Drops and recreates the phase 2 schema, with the constraint `consumer` relies on and no other. */
export async function resetPhase2Schema(pool: pg.Pool, consumer: ConsumerDesign): Promise<void> {
  const chargeIndex =
    consumer === 'K4' || consumer === 'K5'
      ? 'CREATE UNIQUE INDEX charges_key ON p2.charges (idempotency_key);'
      : 'CREATE INDEX charges_key ON p2.charges (idempotency_key);';
  await pool.query(`
    DROP SCHEMA IF EXISTS p2 CASCADE;
    CREATE SCHEMA p2;
    CREATE TABLE p2.requests (
      id bigserial PRIMARY KEY,
      idempotency_key text NOT NULL UNIQUE,
      reference text NOT NULL,
      amount bigint NOT NULL CHECK (amount > 0),
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE TABLE p2.outbox (
      id bigserial PRIMARY KEY,
      request_id bigint NOT NULL REFERENCES p2.requests (id),
      payload text NOT NULL,
      sent_at timestamptz
    );
    CREATE INDEX outbox_pending ON p2.outbox (id) WHERE sent_at IS NULL;
    CREATE TABLE p2.charges (
      id bigserial PRIMARY KEY,
      idempotency_key text NOT NULL,
      reference text NOT NULL,
      -- NULL while K4 or K5 hold the row in the transaction that charges.
      charge_id text,
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    ${chargeIndex}
  `);
}

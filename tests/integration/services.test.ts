/**
 * Smoke tests for the services in compose.yaml: each checks the one property the
 * experiment relies on, and would fail if that property were missing.
 *
 * - Postgres: a rolled-back transaction leaves nothing behind.
 * - Kafka: transactions are real — a read_committed consumer sees only committed
 *   messages, while a read_uncommitted one also sees the aborted message.
 * - Toxiproxy: a latency toxic on a proxy in front of Postgres slows real queries.
 */

import { randomUUID } from 'node:crypto';

import { KafkaJS } from '@confluentinc/kafka-javascript';
import pg from 'pg';
import { afterAll, describe, expect, it } from 'vitest';

const POSTGRES = 'postgres://app:app@127.0.0.1:5432/app';
const BROKERS = ['127.0.0.1:9092'];
const TOXIPROXY = 'http://127.0.0.1:8474';

describe('postgres', () => {
  it('discards a rolled-back transaction', async () => {
    const client = new pg.Client(POSTGRES);
    await client.connect();
    try {
      const table = `smoke_${randomUUID().replaceAll('-', '')}`;
      await client.query(`CREATE TABLE ${table} (id int)`);
      await client.query('BEGIN');
      await client.query(`INSERT INTO ${table} VALUES (1)`);
      await client.query('ROLLBACK');
      const { rows } = await client.query<{ n: string }>(`SELECT count(*) AS n FROM ${table}`);
      expect(rows[0]?.n).toBe('0');
      await client.query(`DROP TABLE ${table}`);
    } finally {
      await client.end();
    }
  });
});

describe('kafka', () => {
  const kafka = new KafkaJS.Kafka({
    kafkaJS: { brokers: BROKERS, logLevel: KafkaJS.logLevel.ERROR },
  });
  const topic = `smoke-${randomUUID()}`;

  afterAll(async () => {
    const admin = kafka.admin();
    await admin.connect();
    await admin.deleteTopics({ topics: [topic] });
    await admin.disconnect();
  });

  /** Reads every message of `topic` from the beginning until `count` have arrived. */
  async function readAll(readUncommitted: boolean, count: number): Promise<string[]> {
    const consumer = kafka.consumer({
      kafkaJS: { groupId: `smoke-${randomUUID()}`, fromBeginning: true, readUncommitted },
    });
    await consumer.connect();
    await consumer.subscribe({ topic });
    const values: string[] = [];
    const done = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`timed out with ${JSON.stringify(values)}`));
      }, 30_000);
      void consumer.run({
        eachMessage: ({ message }) => {
          values.push(message.value?.toString() ?? '');
          if (values.length === count) {
            clearTimeout(timer);
            resolve();
          }
          return Promise.resolve();
        },
      });
    });
    try {
      await done;
      return values;
    } finally {
      await consumer.disconnect();
    }
  }

  it('hides aborted transactions from read_committed consumers only', async () => {
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1 }] });
    await admin.disconnect();

    const producer = kafka.producer({
      kafkaJS: {
        transactionalId: `smoke-${randomUUID()}`,
        idempotent: true,
        maxInFlightRequests: 1,
      },
    });
    await producer.connect();
    for (const [value, outcome] of [
      ['first', 'commit'],
      ['aborted', 'abort'],
      ['last', 'commit'],
    ] as const) {
      const transaction = await producer.transaction();
      await transaction.send({ topic, messages: [{ value }] });
      await (outcome === 'commit' ? transaction.commit() : transaction.abort());
    }
    await producer.disconnect();

    // The committed "last" arriving after "first" proves the aborted one was skipped,
    // not merely still in flight.
    expect(await readAll(false, 2)).toEqual(['first', 'last']);
    expect(await readAll(true, 3)).toEqual(['first', 'aborted', 'last']);
  });
});

describe('toxiproxy', () => {
  const name = `smoke-${randomUUID()}`;

  async function api(method: string, path: string, body?: unknown): Promise<Response> {
    const response = await fetch(`${TOXIPROXY}${path}`, {
      method,
      headers: { 'content-type': 'application/json' },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    if (!response.ok) {
      throw new Error(`${method} ${path}: ${String(response.status)} ${await response.text()}`);
    }
    return response;
  }

  afterAll(async () => {
    await api('DELETE', `/proxies/${name}`);
  });

  it('adds latency to queries through a proxy', async () => {
    await api('POST', '/proxies', { name, listen: '0.0.0.0:26000', upstream: '127.0.0.1:5432' });
    const client = new pg.Client('postgres://app:app@127.0.0.1:26000/app');
    await client.connect();
    try {
      const time = async () => {
        const start = performance.now();
        await client.query('SELECT 1');
        return performance.now() - start;
      };
      const before = await time();
      await api('POST', `/proxies/${name}/toxics`, {
        type: 'latency',
        stream: 'downstream',
        attributes: { latency: 300, jitter: 0 },
      });
      const after = await time();
      expect(before).toBeLessThan(200);
      expect(after).toBeGreaterThanOrEqual(290);
    } finally {
      await client.end();
    }
  });
});

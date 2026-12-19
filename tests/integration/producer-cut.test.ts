/**
 * Prediction 14: the idempotent producer under a network cut, measured on the
 * payments topic itself. The producer series charges through K5, which collapses
 * duplicate records into one charge, so charges alone cannot show whether a cut
 * left one record or two; these tests count the records per logical key.
 *
 * The producer reaches Kafka through a Toxiproxy proxy on 127.0.0.1:19094, the
 * broker's PROXIED listener (compose.yaml). A `timeout` toxic with timeout 0 on
 * the downstream stream holds every response while it is in place, so a produce
 * request reaches the broker and is appended while its acknowledgement waits in
 * the proxy. Once the direct listener shows the append, the proxy is disabled,
 * which closes the connection and discards the held acknowledgement, and then
 * enabled again: the cut of README, "Faults", after a send. Checking the append
 * first keeps a cut that dropped the request from passing for deduplication.
 */

import { randomUUID } from 'node:crypto';

import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { createTopics, deleteTopics, kafkaFor, startPublisher } from '../../src/phase2/kafka.ts';
import type { Publisher, PublisherTimeouts, Topics } from '../../src/phase2/kafka.ts';
import type { PaymentMessage } from '../../src/phase2/schema.ts';
import { BROKERS, waitFor } from './phase2-harness.ts';

const TOXIPROXY = 'http://127.0.0.1:8474';
const PROXY = `kafka-${randomUUID()}`;
const PROXIED_BROKERS = ['127.0.0.1:19094'];
const TOXIC = 'hold-acks';

async function toxiproxy(method: string, path: string, body?: unknown): Promise<void> {
  const response = await fetch(`${TOXIPROXY}${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  if (!response.ok) {
    throw new Error(`${method} ${path}: ${String(response.status)} ${await response.text()}`);
  }
}

const holdAcks = (): Promise<void> =>
  toxiproxy('POST', `/proxies/${PROXY}/toxics`, {
    name: TOXIC,
    type: 'timeout',
    stream: 'downstream',
    attributes: { timeout: 0 },
  });

/** Closes every connection through the proxy, losing what it held, and reopens it. */
async function cut(): Promise<void> {
  await toxiproxy('POST', `/proxies/${PROXY}`, { enabled: false });
  await toxiproxy('DELETE', `/proxies/${PROXY}/toxics/${TOXIC}`);
  await toxiproxy('POST', `/proxies/${PROXY}`, { enabled: true });
}

function payment(key: string): PaymentMessage {
  return { key, reference: `ref-${key}`, amount: 1000 };
}

const direct = kafkaFor(BROKERS);
let topics: Topics;
const open: Publisher[] = [];

async function publisher(idempotent: boolean, timeouts: PublisherTimeouts): Promise<Publisher> {
  const p = await startPublisher(kafkaFor(PROXIED_BROKERS), topics.payments, idempotent, timeouts);
  open.push(p);
  // Connection, metadata and (when idempotent) the producer id, before any cut.
  await p.publish(payment('warm-up'));
  return p;
}

async function records(): Promise<number> {
  const admin = direct.admin();
  await admin.connect();
  try {
    const ends = await admin.fetchTopicOffsets(topics.payments);
    return ends.reduce((sum, end) => sum + Number(end.high), 0);
  } finally {
    await admin.disconnect();
  }
}

/**
 * Records per key on the payments topic, read from the start through the direct
 * listener until a sentinel written last arrives.
 */
async function recordsPerKey(kafka: KafkaJS.Kafka, topic: string): Promise<Map<string, number>> {
  const sentinel = `sentinel-${randomUUID()}`;
  const producer = kafka.producer({ kafkaJS: { idempotent: true, acks: -1 } });
  await producer.connect();
  try {
    await producer.send({ topic, messages: [{ key: sentinel, value: sentinel }] });
  } finally {
    await producer.disconnect();
  }
  const consumer = kafka.consumer({
    kafkaJS: { groupId: `count-${randomUUID()}`, fromBeginning: true },
  });
  await consumer.connect();
  await consumer.subscribe({ topic });
  const counts = new Map<string, number>();
  const done = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`timed out reading ${topic}`));
    }, 30_000);
    void consumer.run({
      eachMessage: ({ message }) => {
        const key = message.key?.toString() ?? '';
        if (key === sentinel) {
          clearTimeout(timer);
          resolve();
        } else {
          counts.set(key, (counts.get(key) ?? 0) + 1);
        }
        return Promise.resolve();
      },
    });
  });
  try {
    await done;
    return counts;
  } finally {
    await consumer.disconnect();
  }
}

/**
 * Sends `k-1` with acknowledgements held, waits until the broker has appended it,
 * cuts the connection and waits for the send. The producer retries the request
 * on a new connection, since a request lost with its connection may have been
 * written.
 */
async function sendThroughLostAck(p: Publisher): Promise<void> {
  const before = await records();
  await holdAcks();
  const sent = p.publish(payment('k-1'));
  sent.catch(() => undefined);
  try {
    await waitFor(async () => (await records()) > before, 20_000, 'the broker to append k-1');
  } finally {
    await cut();
  }
  await sent;
}

beforeAll(async () => {
  await toxiproxy('POST', '/proxies', {
    name: PROXY,
    listen: '127.0.0.1:19094',
    upstream: '127.0.0.1:9094',
  });
});

afterAll(async () => {
  await toxiproxy('DELETE', `/proxies/${PROXY}`);
});

afterEach(async () => {
  await Promise.all(open.splice(0).map((p) => p.close().catch(() => undefined)));
  await deleteTopics(direct, topics);
});

describe('producer under a lost acknowledgement (prediction 14)', () => {
  // A fresh topic per test, one partition, so the end offset counts its records.
  beforeEach(async () => {
    const id = randomUUID();
    topics = { payments: `cut-${id}`, results: `cut-results-${id}` };
    await createTopics(direct, topics, 1);
  });

  it('idempotent: the retry is deduplicated by the broker, one record', async () => {
    await sendThroughLostAck(await publisher(true, { requestMs: 2_000 }));
    expect(await recordsPerKey(direct, topics.payments)).toEqual(
      new Map([
        ['warm-up', 1],
        ['k-1', 1],
      ]),
    );
  });

  it('not idempotent: the same retry appends a second record', async () => {
    await sendThroughLostAck(await publisher(false, { requestMs: 2_000 }));
    expect(await recordsPerKey(direct, topics.payments)).toEqual(
      new Map([
        ['warm-up', 1],
        ['k-1', 2],
      ]),
    );
  });

  it('idempotent: a resend after the delivery timeout, from a restarted producer, appends a second record', async () => {
    const first = await publisher(true, { requestMs: 1_000, deliveryMs: 3_000 });
    const before = await records();
    await holdAcks();
    try {
      const sent = first.publish(payment('k-1'));
      await waitFor(async () => (await records()) > before, 20_000, 'the broker to append k-1');
      // The caller sees a failure although the record is on the topic.
      await expect(sent).rejects.toThrow();
    } finally {
      await cut();
    }
    // The application retries the logical event, as a supervisor restarting it would.
    const restarted = await publisher(true, { requestMs: 2_000 });
    await restarted.publish(payment('k-1'));
    expect(await recordsPerKey(direct, topics.payments)).toEqual(
      new Map([
        ['warm-up', 2],
        ['k-1', 2],
      ]),
    );
  });
});

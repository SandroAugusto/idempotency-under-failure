/**
 * In-process harness for phase 2: the provider fake, the intake API, the relay
 * (OB) and the consumer group, each with its own connection pool, on fresh topics
 * and a fresh group per test. Crashes are simulated (`CrashError`) and fire once:
 * a component that crashes is replaced by a new instance, as a supervisor would.
 */

import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';

import type { KafkaJS } from '@confluentinc/kafka-javascript';
import pg from 'pg';

import { CrashError } from '../../src/faults.ts';
import type { Crash, CrashPoint } from '../../src/faults.ts';
import { createIntakeServer } from '../../src/phase2/intake.ts';
import {
  consumerLag,
  createTopics,
  deleteTopics,
  kafkaFor,
  startGroupMember,
  startPublisher,
} from '../../src/phase2/kafka.ts';
import type { GroupMember, Publisher, Topics } from '../../src/phase2/kafka.ts';
import type { Handled } from '../../src/phase2/consumer.ts';
import { pendingOutboxRows, startRelay } from '../../src/phase2/relay.ts';
import type { Relay } from '../../src/phase2/relay.ts';
import { resetPhase2Schema } from '../../src/phase2/schema.ts';
import type { ConsumerDesign, PaymentMessage, Producer } from '../../src/phase2/schema.ts';
import {
  chargesPerReference,
  createPspServer,
  providerIdle,
  resetPspSchema,
} from '../../src/psp/server.ts';
import { DATABASE_URL } from './harness.ts';

export const BROKERS = ['127.0.0.1:9092'];

export interface Phase2Options {
  readonly producer: Producer;
  readonly consumer: ConsumerDesign;
  /** Crash the first time this point is reached, in whichever component reaches it. */
  readonly crashOnceAt?: CrashPoint;
  /** See `PspOptions.beforeCharge`. */
  readonly beforeProviderCharges?: (requestNumber: number) => Promise<void>;
  /** See `PspOptions.beforeRespond`. */
  readonly beforeProviderResponds?: (
    requestNumber: number,
    chargeId: string,
  ) => Promise<'respond' | 'break'>;
  readonly providerTimeoutMs?: number;
  /** Consumer instances started now; more can be added with `addConsumer`. Default 1. */
  readonly consumers?: number;
  readonly maxPollIntervalMs?: number;
  readonly sessionTimeoutMs?: number;
}

export type Accepted = { readonly status: number; readonly replayed: boolean } | 'dropped';

export interface Phase2Harness {
  readonly topics: Topics;
  readonly kafka: KafkaJS.Kafka;
  readonly pay: (key: string, reference: string, amount?: number) => Promise<Accepted>;
  /** Starts one more consumer instance; returns its index. */
  readonly addConsumer: () => Promise<number>;
  /** Partitions of the payments topic assigned to instance `index` right now. */
  readonly assignment: (index: number) => number[];
  /** Every delivery a design finished, in order. */
  readonly handled: readonly { readonly key: string; readonly handled: Handled }[];
  /** Records on the payments topic (its end offset, over all partitions). */
  readonly published: () => Promise<number>;
  /**
   * The drain of README, "Metrics": waits until the outbox is empty and the
   * group has committed everything, then stops the relay and every consumer and
   * waits for the provider to be idle.
   */
  readonly drain: () => Promise<void>;
  readonly charges: () => Promise<Map<string, number>>;
  /**
   * Charge ids on the results topic that a read_committed consumer sees (K3's
   * output; empty for the other designs). Call after `drain`.
   */
  readonly committedResults: () => Promise<string[]>;
  readonly close: () => Promise<void>;
}

/** Polls `condition` until it holds; fails after `timeoutMs`. */
export async function waitFor(
  condition: () => boolean | Promise<boolean>,
  timeoutMs = 30_000,
  what = 'condition',
): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!(await condition())) {
    if (performance.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

export async function startPhase2(options: Phase2Options): Promise<Phase2Harness> {
  const id = randomUUID();
  const topics: Topics = { payments: `payments-${id}`, results: `results-${id}` };
  const groupId = `group-${id}`;
  const kafka = kafkaFor(BROKERS);
  await createTopics(kafka, topics, 1);

  const pspPool = new pg.Pool({ connectionString: DATABASE_URL, max: 20 });
  const apiPool = new pg.Pool({ connectionString: DATABASE_URL, max: 20 });
  const consumerPool = new pg.Pool({ connectionString: DATABASE_URL, max: 20 });
  await resetPspSchema(pspPool);
  await resetPhase2Schema(apiPool, options.consumer);

  const psp = createPspServer({
    pool: pspPool,
    honourKeys: true,
    ...(options.beforeProviderCharges === undefined
      ? {}
      : { beforeCharge: options.beforeProviderCharges }),
    ...(options.beforeProviderResponds === undefined
      ? {}
      : { beforeRespond: options.beforeProviderResponds }),
  });
  const providerUrl = await listen(psp);

  let crashed = false;
  const crash: Crash = (point) => {
    if (!crashed && point === options.crashOnceAt) {
      crashed = true;
      throw new CrashError(point);
    }
  };

  const publisher: Publisher = await startPublisher(kafka, topics.payments, true);
  const intake = createIntakeServer({
    pool: apiPool,
    producer: options.producer,
    crash,
    publish: publisher.publish,
  });
  const intakeUrl = await listen(intake);

  // The relay is replaced when it dies at a crash point, as a supervisor would.
  let relay: Relay | undefined;
  const runRelay = (): void => {
    const current = startRelay({
      pool: apiPool,
      crash,
      publish: publisher.publish,
      pollIntervalMs: 20,
    });
    relay = current;
    void current.done.catch((error: unknown) => {
      if (error instanceof CrashError && relay === current) {
        runRelay();
      }
    });
  };
  if (options.producer === 'OB') {
    runRelay();
  }

  const handled: { key: string; handled: Handled }[] = [];
  const members: (GroupMember | undefined)[] = [];
  let stopping = false;
  const runMember = async (index: number): Promise<void> => {
    const member = await startGroupMember({
      kafka,
      topics,
      groupId,
      design: options.consumer,
      pool: consumerPool,
      crash,
      providerUrl,
      providerTimeoutMs: options.providerTimeoutMs ?? 5_000,
      maxPollIntervalMs: options.maxPollIntervalMs ?? 30_000,
      sessionTimeoutMs: options.sessionTimeoutMs ?? 10_000,
      transactionalId: `${groupId}-${String(index)}`,
      onHandled: (message: PaymentMessage, outcome: Handled) => {
        handled.push({ key: message.key, handled: outcome });
      },
    });
    members[index] = member;
    void member.died.then(() => {
      if (!stopping && members[index] === member) {
        void runMember(index);
      }
    });
  };
  const addConsumer = async (): Promise<number> => {
    const index = members.length;
    members.push(undefined);
    await runMember(index);
    return index;
  };
  for (let i = 0; i < (options.consumers ?? 1); i++) {
    await addConsumer();
  }

  const stopAll = async (): Promise<void> => {
    stopping = true;
    await relay?.stop().catch(() => undefined);
    relay = undefined;
    await Promise.allSettled(members.filter((m) => m !== undefined).map((m) => m.stop()));
  };

  return {
    topics,
    kafka,
    pay: async (key, reference, amount = 1_000) => {
      try {
        const response = await fetch(`${intakeUrl}/payments`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'idempotency-key': key },
          body: JSON.stringify({ amount, reference }),
        });
        await response.text();
        return {
          status: response.status,
          replayed: response.headers.get('idempotent-replayed') === 'true',
        };
      } catch {
        return 'dropped';
      }
    },
    addConsumer,
    assignment: (index) => members[index]?.assignment() ?? [],
    handled,
    published: async () => {
      const admin = kafka.admin();
      await admin.connect();
      try {
        const ends = await admin.fetchTopicOffsets(topics.payments);
        return ends.reduce((sum, end) => sum + Number(end.high), 0);
      } finally {
        await admin.disconnect();
      }
    },
    drain: async () => {
      await waitFor(
        async () =>
          (await pendingOutboxRows(apiPool)) === 0 &&
          (await consumerLag(kafka, topics.payments, groupId)) === 0,
        45_000,
        'outbox empty and consumer lag zero',
      );
      await stopAll();
      await providerIdle(psp);
    },
    charges: () => chargesPerReference(pspPool),
    committedResults: () => readCommittedResults(kafka, topics.results),
    close: async () => {
      await stopAll();
      await publisher.close();
      await Promise.all([close(intake), close(psp)]);
      await Promise.all([pspPool.end(), apiPool.end(), consumerPool.end()]);
      await deleteTopics(kafka, topics).catch(() => undefined);
    },
  };
}

/**
 * Writes a committed sentinel to `topic` and reads it from the beginning with a
 * read_committed consumer until the sentinel arrives. Reaching it proves every
 * committed record before it was read and every aborted one skipped, not merely
 * still in flight.
 */
async function readCommittedResults(kafka: KafkaJS.Kafka, topic: string): Promise<string[]> {
  const sentinel = `sentinel-${randomUUID()}`;
  const producer = kafka.producer({ kafkaJS: { idempotent: true, acks: -1 } });
  await producer.connect();
  try {
    await producer.send({ topic, messages: [{ key: sentinel, value: sentinel }] });
  } finally {
    await producer.disconnect();
  }
  const consumer = kafka.consumer({
    kafkaJS: { groupId: `results-${randomUUID()}`, fromBeginning: true, readUncommitted: false },
  });
  await consumer.connect();
  await consumer.subscribe({ topic });
  const chargeIds: string[] = [];
  const done = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`timed out reading ${topic} with ${JSON.stringify(chargeIds)}`));
    }, 30_000);
    void consumer.run({
      eachMessage: ({ message }) => {
        if (message.key?.toString() === sentinel) {
          clearTimeout(timer);
          resolve();
        } else {
          const { chargeId } = JSON.parse(message.value?.toString() ?? '{}') as {
            chargeId?: string;
          };
          chargeIds.push(chargeId ?? '');
        }
        return Promise.resolve();
      },
    });
  });
  try {
    await done;
    return chargeIds;
  } finally {
    await consumer.disconnect();
  }
}

async function listen(server: Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${String(port)}`;
}

function close(server: Server): Promise<void> {
  server.closeAllConnections();
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error === undefined) {
        resolve();
      } else {
        reject(error);
      }
    });
  });
}

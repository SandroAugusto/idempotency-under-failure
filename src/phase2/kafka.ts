/**
 * Kafka wiring for phase 2: topics, the publisher used by DW and the relay, the
 * consumer group that runs a design from src/phase2/consumer.ts, and the lag
 * check of the drain.
 *
 * A consumer instance that reaches a simulated crash (`CrashError`, in tests) is
 * dead from then on: it refuses every message and disconnects without committing
 * anything, as a killed process would. In the experiment the crash is a real
 * `SIGKILL` (src/phase2/main.ts).
 */

import { KafkaJS } from '@confluentinc/kafka-javascript';
import type pg from 'pg';

import { chargeProvider } from '../api/server.ts';
import { CrashError } from '../faults.ts';
import type { Crash } from '../faults.ts';
import { handleMessage } from './consumer.ts';
import type { Handled } from './consumer.ts';
import { decodeMessage, encodeMessage } from './schema.ts';
import type { ConsumerDesign, PaymentMessage } from './schema.ts';

export interface Topics {
  /** Payments, keyed by the request key. */
  readonly payments: string;
  /** K3's output, written in the same Kafka transaction as its offsets. */
  readonly results: string;
}

export function kafkaFor(brokers: readonly string[]): KafkaJS.Kafka {
  return new KafkaJS.Kafka({
    kafkaJS: { brokers: [...brokers], logLevel: KafkaJS.logLevel.ERROR },
  });
}

export async function createTopics(
  kafka: KafkaJS.Kafka,
  topics: Topics,
  partitions: number,
): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      topics: [
        { topic: topics.payments, numPartitions: partitions },
        { topic: topics.results, numPartitions: 1 },
      ],
    });
  } finally {
    await admin.disconnect();
  }
}

export async function deleteTopics(kafka: KafkaJS.Kafka, topics: Topics): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.deleteTopics({ topics: [topics.payments, topics.results] });
  } finally {
    await admin.disconnect();
  }
}

export interface Publisher {
  readonly publish: (message: PaymentMessage) => Promise<void>;
  readonly close: () => Promise<void>;
}

export interface PublisherTimeouts {
  /** librdkafka `request.timeout.ms`: how long one produce request waits for its ack. */
  readonly requestMs?: number;
  /** librdkafka `message.timeout.ms` (delivery timeout): how long a send may take, retries included. */
  readonly deliveryMs?: number;
}

/**
 * A producer of payment messages. `idempotent` is the producer's own
 * deduplication of its retries within one session (README, prediction 14); it
 * does nothing for a message the application sends twice. `timeouts` default to
 * librdkafka's; the network-cut tests shorten them.
 */
export async function startPublisher(
  kafka: KafkaJS.Kafka,
  topic: string,
  idempotent: boolean,
  timeouts: PublisherTimeouts = {},
): Promise<Publisher> {
  const producer = kafka.producer({
    kafkaJS: {
      idempotent,
      acks: -1,
      ...(timeouts.requestMs === undefined ? {} : { timeout: timeouts.requestMs }),
    },
    ...(timeouts.deliveryMs === undefined ? {} : { 'message.timeout.ms': timeouts.deliveryMs }),
  });
  await producer.connect();
  return {
    publish: async (message) => {
      await producer.send({
        topic,
        messages: [{ key: message.key, value: encodeMessage(message) }],
      });
    },
    close: () => producer.disconnect(),
  };
}

export interface GroupMemberOptions {
  readonly kafka: KafkaJS.Kafka;
  readonly topics: Topics;
  readonly groupId: string;
  readonly design: ConsumerDesign;
  readonly pool: pg.Pool;
  readonly crash: Crash;
  readonly providerUrl: string;
  readonly providerTimeoutMs: number;
  /**
   * The consumer's `max.poll.interval.ms`. The client doubles it internally (see
   * the Kafka client's consumer), so a handler that runs longer than twice this
   * loses its partitions: the zombie fault.
   */
  readonly maxPollIntervalMs: number;
  readonly sessionTimeoutMs: number;
  /** K3: stable per instance across restarts, so a restart fences the previous incarnation. */
  readonly transactionalId: string;
  /** Called after each delivery a design finished, for tests. */
  readonly onHandled?: (message: PaymentMessage, handled: Handled) => void;
}

export interface GroupMember {
  /** Partitions currently assigned to this instance. */
  readonly assignment: () => number[];
  /** Stops after the message in progress (graceful). */
  readonly stop: () => Promise<void>;
  /** Resolves once this instance died at a simulated crash and disconnected. */
  readonly died: Promise<void>;
}

export async function startGroupMember(options: GroupMemberOptions): Promise<GroupMember> {
  const consumer = options.kafka.consumer({
    kafkaJS: {
      groupId: options.groupId,
      fromBeginning: true,
      autoCommit: false,
      sessionTimeout: options.sessionTimeoutMs,
      rebalanceTimeout: options.maxPollIntervalMs,
    },
  });
  const producer =
    options.design === 'K3'
      ? options.kafka.producer({
          kafkaJS: {
            transactionalId: options.transactionalId,
            idempotent: true,
            maxInFlightRequests: 1,
          },
        })
      : undefined;
  await consumer.connect();
  await producer?.connect();
  await consumer.subscribe({ topics: [options.topics.payments] });

  let dead = false;
  let markDied: () => void = () => undefined;
  const died = new Promise<void>((resolve) => {
    markDied = resolve;
  });
  const die = async () => {
    await Promise.allSettled([consumer.disconnect(), producer?.disconnect()]);
    markDied();
  };

  void consumer.run({
    partitionsConsumedConcurrently: 1,
    eachMessage: async ({ topic, partition, message }) => {
      if (dead) {
        // Never processed: the message is sought back and stays uncommitted.
        throw new Error('consumer instance is dead');
      }
      const payment = decodeMessage(message.value);
      const next = (BigInt(message.offset) + 1n).toString();
      try {
        const handled = await handleMessage(
          options.design,
          {
            pool: options.pool,
            crash: options.crash,
            charge: (m, forwardKey) =>
              chargeProvider(
                { providerUrl: options.providerUrl, providerTimeoutMs: options.providerTimeoutMs },
                { key: m.key, reference: m.reference, amount: m.amount },
                forwardKey,
              ),
            commitOffset: () => consumer.commitOffsets([{ topic, partition, offset: next }]),
            commitInTransaction: async (chargeId) => {
              if (producer === undefined) {
                throw new Error('commitInTransaction outside K3');
              }
              const transaction = await producer.transaction();
              try {
                await transaction.send({
                  topic: options.topics.results,
                  messages: [{ key: payment.key, value: JSON.stringify({ chargeId }) }],
                });
                await transaction.sendOffsets({
                  consumer,
                  topics: [{ topic, partitions: [{ partition, offset: next }] }],
                });
                await transaction.commit();
              } catch (error) {
                await transaction.abort().catch(() => undefined);
                throw error;
              }
            },
          },
          payment,
        );
        options.onHandled?.(payment, handled);
      } catch (error) {
        if (error instanceof CrashError) {
          dead = true;
          setImmediate(() => void die());
          // Returning (not throwing) keeps the client from processing this message
          // again in this instance; nothing was committed, and the instance leaves
          // the group without committing.
          return;
        }
        throw error;
      }
    },
  });

  return {
    assignment: () =>
      consumer
        .assignment()
        .filter((a) => a.topic === options.topics.payments)
        .map((a) => a.partition),
    stop: async () => {
      if (!dead) {
        await consumer.disconnect();
        await producer?.disconnect();
      }
    },
    died,
  };
}

/** Messages of `topic` that `groupId` has not committed past, over all partitions. */
export async function consumerLag(
  kafka: KafkaJS.Kafka,
  topic: string,
  groupId: string,
): Promise<number> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const ends = await admin.fetchTopicOffsets(topic, {
      isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
    });
    const committed = await admin.fetchOffsets({ groupId, topics: [topic] });
    const committedBy = new Map(
      (committed[0]?.partitions ?? []).map((p) => [p.partition, BigInt(p.offset)]),
    );
    let lag = 0n;
    for (const end of ends) {
      const at = committedBy.get(end.partition) ?? -1n;
      const low = BigInt(end.low);
      const from = at < 0n ? low : at;
      lag += BigInt(end.high) - from;
    }
    return Number(lag);
  } finally {
    await admin.disconnect();
  }
}

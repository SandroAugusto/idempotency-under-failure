/**
 * Crash points: named places in the code where a run can make the process die
 * as if killed (`SIGKILL`), so that "the process died between X and Y" is a
 * reproducible input rather than luck.
 *
 * A run selects one point and a probability. In the experiment the action is a
 * real `SIGKILL` of the process; tests inject an action that throws
 * {@link CrashError}, which the servers treat as death: no response is sent and
 * any open database transaction is discarded with its connection.
 */

export const CRASH_POINTS = [
  /** After the idempotency key is reserved (or locked), before the provider call. */
  'after_reserve',
  /**
   * After the provider accepted the charge, before the result is recorded. In
   * phase 2's consumers: before the charge is recorded and the offset committed.
   */
  'after_charge',
  /** After the result is recorded, before the response is sent. */
  'after_record',
  /** Phase 2, DW: after the request is committed, before it is published. */
  'after_commit',
  /** Phase 2, relay: after a row is published, before it is marked sent. */
  'after_publish',
  /** Phase 2, K1: after the offset is committed, before the provider call. */
  'after_offset_commit',
] as const;

export type CrashPoint = (typeof CRASH_POINTS)[number];

/** Thrown by a test crash action in place of a real kill. */
export class CrashError extends Error {
  override readonly name = 'CrashError';
  readonly point: CrashPoint;
  constructor(point: CrashPoint) {
    super(`simulated crash at ${point}`);
    this.point = point;
  }
}

export interface CrashPlan {
  readonly point: CrashPoint;
  /** Chance of crashing each time the point is reached, in [0, 1]. */
  readonly probability: number;
}

/** Called at every crash point; dies, or returns. */
export type Crash = (point: CrashPoint) => void;

export const noCrash: Crash = () => undefined;

/**
 * A crash function for `plan`. `die` defaults to a real `SIGKILL` of this
 * process, which no handler, `finally` or exit hook can intercept.
 */
export function crashFor(
  plan: CrashPlan,
  random: () => number = Math.random,
  die: (point: CrashPoint) => never = () => {
    process.kill(process.pid, 'SIGKILL');
    throw new Error('unreachable: SIGKILL did not stop the process');
  },
): Crash {
  if (!(plan.probability >= 0 && plan.probability <= 1)) {
    throw new RangeError(`crash probability must be in [0, 1], got ${String(plan.probability)}`);
  }
  return (point) => {
    if (point === plan.point && random() < plan.probability) {
      die(point);
    }
  };
}

/** Reads `CRASH_AT` and `CRASH_PROBABILITY` (default 1); no crash when `CRASH_AT` is unset. */
export function crashFromEnv(env: Readonly<Record<string, string | undefined>>): Crash {
  const at = env.CRASH_AT;
  if (at === undefined || at === '') {
    return noCrash;
  }
  const point = CRASH_POINTS.find((p) => p === at);
  if (point === undefined) {
    throw new RangeError(`CRASH_AT must be one of ${CRASH_POINTS.join(', ')}, got ${at}`);
  }
  const probability = Number(env.CRASH_PROBABILITY ?? '1');
  return crashFor({ point, probability });
}

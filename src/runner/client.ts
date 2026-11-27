/**
 * The client of the experiment: sends one logical request until it gets an
 * answer it can act on, under an explicit retry policy (README, "Metrics").
 *
 * A logical request starts with `copies` concurrent attempts (a double click, a
 * retry from another tab), then retries one at a time with capped exponential
 * backoff and jitter. It stops at the first terminal answer: 201 (paid), 422 or
 * 400 (refused). Everything else is retried: 409, 502, 500, a dropped
 * connection, or no answer within the attempt timeout.
 */

export interface RetryPolicy {
  /** Attempts in total, the first concurrent wave counting as one. */
  readonly maxAttempts: number;
  /** Give up on one attempt after this long, in milliseconds. */
  readonly attemptTimeoutMs: number;
  /** Backoff before retry n is `min(max, base · 2^(n−1))`, jittered to 50–100 % of it. */
  readonly backoffBaseMs: number;
  readonly backoffMaxMs: number;
}

export type AttemptOutcome =
  | 'paid'
  | 'replayed'
  | 'in_progress'
  | 'key_reused'
  | 'bad_request'
  | 'provider_failed'
  | 'server_error'
  | 'dropped'
  | 'timeout';

export interface AttemptResult {
  readonly outcome: AttemptOutcome;
  /** Milliseconds since the logical request started. */
  readonly startedAtMs: number;
  readonly durationMs: number;
  readonly paymentId?: string;
  readonly chargeId?: string;
}

export interface RequestResult {
  readonly key: string | null;
  readonly reference: string;
  readonly attempts: readonly AttemptResult[];
  /** Milliseconds from the start to the first 201, if any. */
  readonly firstPaidAtMs?: number;
}

export interface RequestOptions {
  readonly apiUrl: string;
  readonly key: string | null;
  readonly reference: string;
  /** Minor units. The same for every attempt: the experiment never reuses a key. */
  readonly amount: number;
  readonly copies: number;
  readonly policy: RetryPolicy;
  readonly random: () => number;
}

const TERMINAL: ReadonlySet<AttemptOutcome> = new Set([
  'paid',
  'replayed',
  'key_reused',
  'bad_request',
]);

export async function runRequest(options: RequestOptions): Promise<RequestResult> {
  const { policy } = options;
  if (!(policy.maxAttempts >= 1 && options.copies >= 1)) {
    throw new RangeError('maxAttempts and copies must be at least 1');
  }
  const start = performance.now();
  const attempts: AttemptResult[] = [];
  const attempt = async (): Promise<AttemptResult> => {
    const result = await sendAttempt(options, start);
    attempts.push(result);
    return result;
  };

  let done = (await Promise.all(Array.from({ length: options.copies }, attempt))).some((a) =>
    TERMINAL.has(a.outcome),
  );
  for (let n = 1; !done && n < policy.maxAttempts; n++) {
    const backoff = Math.min(policy.backoffMaxMs, policy.backoffBaseMs * 2 ** (n - 1));
    await new Promise((resolve) => setTimeout(resolve, backoff * (0.5 + 0.5 * options.random())));
    done = TERMINAL.has((await attempt()).outcome);
  }

  const paid = attempts
    .filter((a) => a.outcome === 'paid' || a.outcome === 'replayed')
    .map((a) => a.startedAtMs + a.durationMs);
  return {
    key: options.key,
    reference: options.reference,
    attempts,
    ...(paid.length === 0 ? {} : { firstPaidAtMs: Math.min(...paid) }),
  };
}

async function sendAttempt(options: RequestOptions, start: number): Promise<AttemptResult> {
  const startedAt = performance.now();
  const timing = () => ({
    startedAtMs: startedAt - start,
    durationMs: performance.now() - startedAt,
  });
  try {
    const response = await fetch(`${options.apiUrl}/payments`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...(options.key === null ? {} : { 'idempotency-key': options.key }),
      },
      body: JSON.stringify({ amount: options.amount, reference: options.reference }),
      signal: AbortSignal.timeout(options.policy.attemptTimeoutMs),
    });
    const body = (await response.json()) as Record<string, unknown>;
    if (response.status === 201) {
      const paymentId = body.paymentId;
      const chargeId = body.chargeId;
      if (typeof paymentId !== 'string' || typeof chargeId !== 'string') {
        return { outcome: 'server_error', ...timing() };
      }
      const replayed = response.headers.get('idempotent-replayed') === 'true';
      return { outcome: replayed ? 'replayed' : 'paid', paymentId, chargeId, ...timing() };
    }
    const outcome: AttemptOutcome =
      response.status === 409
        ? 'in_progress'
        : response.status === 422
          ? 'key_reused'
          : response.status === 400
            ? 'bad_request'
            : response.status === 502
              ? 'provider_failed'
              : 'server_error';
    return { outcome, ...timing() };
  } catch (error) {
    const timedOut = error instanceof DOMException && error.name === 'TimeoutError';
    return { outcome: timedOut ? 'timeout' : 'dropped', ...timing() };
  }
}

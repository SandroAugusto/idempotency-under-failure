/**
 * The API as a process, for the fault runner: configuration from the environment,
 * real `SIGKILL` at crash points. Prints `listening <port>` once ready.
 *
 * DATABASE_URL, DESIGN (A–F), PORT, PROVIDER_URL, PROVIDER_TIMEOUT_MS,
 * RESERVATION_TTL_MS (milliseconds, or `none` for never), CRASH_AT,
 * CRASH_PROBABILITY, CRASH_SEED (crash draws are seeded, see src/random.ts).
 */

import pg from 'pg';

import { CRASH_POINTS, crashFor, noCrash } from '../faults.ts';
import { seededRandom } from '../random.ts';
import { DESIGNS } from './designs.ts';
import { createApiServer, handlersDrained } from './server.ts';

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`${name} is required`);
  }
  return value;
}

const design = DESIGNS.find((d) => d === required('DESIGN'));
if (design === undefined) {
  throw new Error(`DESIGN must be one of ${DESIGNS.join(', ')}`);
}
const ttl = required('RESERVATION_TTL_MS');
const crashAt = process.env.CRASH_AT ?? '';
const point = CRASH_POINTS.find((p) => p === crashAt);
if (crashAt !== '' && point === undefined) {
  throw new Error(`CRASH_AT must be one of ${CRASH_POINTS.join(', ')}`);
}

const pool = new pg.Pool({ connectionString: required('DATABASE_URL'), max: 20 });
const server = createApiServer({
  pool,
  design,
  crash:
    point === undefined
      ? noCrash
      : crashFor(
          { point, probability: Number(process.env.CRASH_PROBABILITY ?? '1') },
          seededRandom(Number(process.env.CRASH_SEED ?? '1')),
        ),
  providerUrl: required('PROVIDER_URL'),
  providerTimeoutMs: Number(required('PROVIDER_TIMEOUT_MS')),
  reservationTtlMs: ttl === 'none' ? null : Number(ttl),
});

server.listen(Number(required('PORT')), '127.0.0.1', () => {
  const address = server.address();
  const port = typeof address === 'object' && address !== null ? address.port : 0;
  process.stdout.write(`listening ${String(port)}\n`);
});

// Graceful stop: refuse new connections, let every handler finish (including
// those whose client already gave up, see handlersDrained), then end the pool.
// With nothing left open the process exits by itself.
process.once('SIGTERM', () => {
  server.close();
  void handlersDrained(server).then(() => pool.end());
});

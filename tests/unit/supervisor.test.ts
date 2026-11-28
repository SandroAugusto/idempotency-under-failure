import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import { ApiSupervisor } from '../../src/runner/supervisor.ts';

const fixture = (name: string): string =>
  fileURLToPath(new URL(`./fixtures/${name}`, import.meta.url));

describe('ApiSupervisor', () => {
  it('records an API that fails while stopping, without counting a crash', async () => {
    const supervisor = new ApiSupervisor({
      env: {},
      port: 0,
      seed: 1,
      entry: fixture('fails-on-sigterm.ts'),
    });
    await supervisor.start();
    await supervisor.stop();
    expect(supervisor.unexpectedExit).toMatch(/code 42.*while stopping/);
    expect(supervisor.crashes).toBe(0);
  }, 10_000);

  it('records nothing for an API that stops cleanly', async () => {
    const supervisor = new ApiSupervisor({
      env: {},
      port: 0,
      seed: 1,
      entry: fixture('stops-cleanly.ts'),
    });
    await supervisor.start();
    await supervisor.stop();
    expect(supervisor.unexpectedExit).toBeUndefined();
    expect(supervisor.crashes).toBe(0);
  }, 10_000);

  it('rejects start() when the API exits before listening, and records the exit', async () => {
    // No DESIGN, DATABASE_URL, …: src/api/main.ts throws while reading its
    // configuration and exits with code 1, long before it would listen.
    const supervisor = new ApiSupervisor({ env: {}, port: 0, seed: 1 });

    await expect(supervisor.start()).rejects.toThrow(/exited before listening \(code 1/);
    await expect(supervisor.ready()).rejects.toThrow(/DESIGN is required/);
    expect(supervisor.unexpectedExit).toMatch(/code 1/);
    expect(supervisor.crashes).toBe(0);

    await supervisor.stop();
  }, 10_000);
});

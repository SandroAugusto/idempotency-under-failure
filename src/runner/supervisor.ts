/**
 * Runs the API (src/api/main.ts) as a child process and restarts it whenever it
 * dies from a crash point's `SIGKILL`, on the same port, as an orchestrator would.
 * Each incarnation gets the next crash seed, so the sequence of crash draws of a
 * run is fixed by the run's seed.
 *
 * Any other exit is a defect of the harness or the API, not a fault being
 * measured: the supervisor records it and stops restarting, and the run fails.
 */

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const API_ENTRY = fileURLToPath(new URL('../api/main.ts', import.meta.url));
const STARTUP_TIMEOUT_MS = 15_000;

export interface SupervisorOptions {
  /** Environment for the API, without PORT and CRASH_SEED, which the supervisor sets. */
  readonly env: Readonly<Record<string, string>>;
  readonly port: number;
  /** Seed of the first incarnation; incarnation n gets `seed + n`. */
  readonly seed: number;
}

export class ApiSupervisor {
  /** Incarnations killed by a crash point (`SIGKILL`) and restarted. */
  crashes = 0;
  /** The first exit that was not a `SIGKILL`, if any; the run must fail when set. */
  unexpectedExit: string | undefined;

  readonly #options: SupervisorOptions;
  #child: ChildProcess | undefined;
  #stopping = false;
  #stderr = '';
  #ready: Promise<void> = Promise.resolve();

  constructor(options: SupervisorOptions) {
    this.#options = options;
  }

  /** Starts the first incarnation and waits until it listens. */
  async start(): Promise<void> {
    this.#spawn();
    await this.#ready;
  }

  /** Resolves once the current incarnation listens (immediately if it already does). */
  ready(): Promise<void> {
    return this.#ready;
  }

  /** Stops the current incarnation and stops restarting. */
  async stop(): Promise<void> {
    this.#stopping = true;
    const child = this.#child;
    if (child === undefined || child.exitCode !== null || child.signalCode !== null) {
      return;
    }
    await new Promise<void>((resolve) => {
      child.once('exit', () => {
        resolve();
      });
      child.kill('SIGTERM');
      setTimeout(() => child.kill('SIGKILL'), 2_000).unref();
    });
  }

  #spawn(): void {
    const child = spawn(process.execPath, [API_ENTRY], {
      env: {
        PATH: process.env.PATH ?? '',
        ...this.#options.env,
        PORT: String(this.#options.port),
        CRASH_SEED: String(this.#options.seed + this.crashes),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    this.#child = child;
    child.stderr.on('data', (chunk: Buffer) => {
      this.#stderr = (this.#stderr + chunk.toString()).slice(-4_000);
    });
    this.#ready = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(
          new Error(`API did not start within ${String(STARTUP_TIMEOUT_MS)} ms: ${this.#stderr}`),
        );
      }, STARTUP_TIMEOUT_MS);
      child.stdout.on('data', (chunk: Buffer) => {
        if (chunk.toString().includes('listening')) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once('exit', () => {
        clearTimeout(timer);
      });
    });
    // A failed startup is reported through ready(); never leave it unhandled.
    this.#ready.catch(() => undefined);

    child.once('exit', (code, signal) => {
      if (this.#stopping) {
        return;
      }
      if (signal === 'SIGKILL') {
        this.crashes += 1;
        this.#spawn();
        return;
      }
      this.unexpectedExit ??= `API exited with code ${String(code)}, signal ${String(signal)}: ${this.#stderr}`;
    });
  }
}

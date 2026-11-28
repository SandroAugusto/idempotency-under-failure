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
const DEFAULT_STOP_GRACE_MS = 2_000;

export interface SupervisorOptions {
  /** Environment for the API, without PORT and CRASH_SEED, which the supervisor sets. */
  readonly env: Readonly<Record<string, string>>;
  readonly port: number;
  /** Seed of the first incarnation; incarnation n gets `seed + n`. */
  readonly seed: number;
  /**
   * How long {@link ApiSupervisor.stop} waits for the API to finish its in-flight
   * handlers before killing it, in milliseconds. It must exceed the longest a
   * handler can run (the provider timeout plus the database work around it).
   * Default 2000.
   */
  readonly stopGraceMs?: number;
  /** The script to run as the API; defaults to src/api/main.ts. Tests pass a stand-in. */
  readonly entry?: string;
}

export class ApiSupervisor {
  /** Incarnations killed by a crash point (`SIGKILL`) and restarted. */
  crashes = 0;
  /** The first exit that was not a `SIGKILL`, if any; the run must fail when set. */
  unexpectedExit: string | undefined;

  readonly #options: SupervisorOptions;
  #child: ChildProcess | undefined;
  #stopping = false;
  /** Set when stop() itself killed the API after the grace period. */
  #killedByStop = false;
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

  /**
   * Stops the current incarnation and stops restarting. The API is asked to stop
   * (`SIGTERM`) and drains its in-flight handlers first. If it has not exited
   * within the grace period it is killed, and the run is invalid: that kill is
   * the harness's, not a fault being measured, and it can leave a charge
   * unrecorded.
   */
  async stop(): Promise<void> {
    this.#stopping = true;
    const child = this.#child;
    if (child === undefined || child.exitCode !== null || child.signalCode !== null) {
      return;
    }
    const graceMs = this.#options.stopGraceMs ?? DEFAULT_STOP_GRACE_MS;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        this.unexpectedExit ??= `API did not stop within ${String(graceMs)} ms and was killed: ${this.#stderr}`;
        this.#killedByStop = true;
        child.kill('SIGKILL');
      }, graceMs);
      child.once('exit', () => {
        clearTimeout(timer);
        resolve();
      });
      child.kill('SIGTERM');
    });
  }

  #spawn(): void {
    const child = spawn(process.execPath, [this.#options.entry ?? API_ENTRY], {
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
    let listening = false;
    this.#ready = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(
          new Error(`API did not start within ${String(STARTUP_TIMEOUT_MS)} ms: ${this.#stderr}`),
        );
      }, STARTUP_TIMEOUT_MS);
      child.stdout.on('data', (chunk: Buffer) => {
        if (chunk.toString().includes('listening')) {
          listening = true;
          clearTimeout(timer);
          resolve();
        }
      });
      child.once('exit', (code, signal) => {
        clearTimeout(timer);
        // Settles the promise when the child died before listening (a port in
        // use, bad configuration); a no-op once it has resolved.
        reject(
          new Error(
            `API exited before listening (code ${String(code)}, signal ${String(signal)}): ${this.#stderr}`,
          ),
        );
      });
    });
    // A failed startup is reported through ready(); never leave it unhandled.
    this.#ready.catch(() => undefined);

    child.once('exit', (code, signal) => {
      // A crash point needs a request, so it cannot fire before the API listens:
      // a death before that is a startup failure whatever the signal, and
      // restarting would only repeat it.
      const crashed = signal === 'SIGKILL' && listening && !this.#killedByStop;
      if (this.#stopping) {
        // Nothing is restarted while stopping, but the exit is still classified.
        // While draining, a handler can reach a crash point: an injected crash
        // like any other, and counted. The kill stop() issues itself has already
        // been recorded. A clean stop is exit code 0 after the drain (or SIGTERM
        // itself, before the API installed its handler). Anything else is the
        // API failing while it drained, which can leave a charge unrecorded for
        // a reason that is not the fault being measured.
        if (crashed) {
          this.crashes += 1;
        } else if (!this.#killedByStop && code !== 0 && signal !== 'SIGTERM') {
          this.unexpectedExit ??= `API exited with code ${String(code)}, signal ${String(signal)} while stopping: ${this.#stderr}`;
        }
        return;
      }
      if (crashed) {
        this.crashes += 1;
        this.#spawn();
        return;
      }
      this.unexpectedExit ??= `API exited with code ${String(code)}, signal ${String(signal)}: ${this.#stderr}`;
    });
  }
}

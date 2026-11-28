/**
 * Stand-in for the API in supervisor tests: announces readiness like
 * src/api/main.ts, then exits with code 42 when asked to stop.
 */
process.on('SIGTERM', () => {
  process.exit(42);
});
setInterval(() => undefined, 1_000);
process.stdout.write('listening 0\n');

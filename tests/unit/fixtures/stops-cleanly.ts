/**
 * Stand-in for the API in supervisor tests: announces readiness like
 * src/api/main.ts, then exits with code 0 when asked to stop.
 */
const timer = setInterval(() => undefined, 1_000);
process.on('SIGTERM', () => {
  clearInterval(timer);
});
process.stdout.write('listening 0\n');

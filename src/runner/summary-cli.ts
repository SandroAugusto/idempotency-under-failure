/**
 * `pnpm summary [--dir DIR]`
 *
 * Reads every `phase1-seed<N>.json` in DIR (default: results), checks that they
 * ran the same matrix with different seeds, and writes `phase1-summary.md` and
 * `phase1-summary.json` next to them.
 */

import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { parseArgs } from 'node:util';

import { summarize, toMarkdown } from './summary.ts';
import type { RunFile } from './summary.ts';

const { values } = parseArgs({ options: { dir: { type: 'string', default: 'results' } } });

const names = (await readdir(values.dir)).filter((n) => /^phase1-seed\d+\.json$/.test(n)).sort();
if (names.length === 0) throw new Error(`no phase1-seed<N>.json in ${values.dir}`);
const files = await Promise.all(
  names.map(async (n) => JSON.parse(await readFile(join(values.dir, n), 'utf8')) as RunFile),
);
files.sort((a, b) => a.options.seed - b.options.seed);

const cells = summarize(files);
await writeFile(join(values.dir, 'phase1-summary.md'), toMarkdown(cells));
await writeFile(join(values.dir, 'phase1-summary.json'), `${JSON.stringify(cells, null, 2)}\n`);
process.stdout.write(
  `summarized ${String(files.length)} run(s) into ${join(values.dir, 'phase1-summary.md')}\n`,
);

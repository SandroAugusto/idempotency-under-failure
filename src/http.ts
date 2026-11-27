/** Minimal JSON-over-HTTP helpers on node:http, shared by the API and the provider fake. */

import type { IncomingMessage, ServerResponse } from 'node:http';

/** A request the server refuses with 400. */
export class BadRequestError extends Error {
  override readonly name = 'BadRequestError';
}

const MAX_BODY_BYTES = 64 * 1024;

/** Reads and parses a JSON object body. Throws {@link BadRequestError}. */
export async function readJsonObject(request: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    const buffer = chunk as Buffer;
    size += buffer.length;
    if (size > MAX_BODY_BYTES) {
      throw new BadRequestError('body too large');
    }
    chunks.push(buffer);
  }
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new BadRequestError('body is not JSON');
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new BadRequestError('body is not a JSON object');
  }
  return value as Record<string, unknown>;
}

export function sendJson(
  response: ServerResponse,
  status: number,
  body: unknown,
  headers: Readonly<Record<string, string>> = {},
): void {
  const text = JSON.stringify(body);
  response.writeHead(status, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(text),
    ...headers,
  });
  response.end(text);
}

/** A positive integer amount in minor units (cents). */
export function amountField(body: Record<string, unknown>): number {
  const amount = body.amount;
  if (typeof amount !== 'number' || !Number.isSafeInteger(amount) || amount <= 0) {
    throw new BadRequestError('amount must be a positive integer (minor units)');
  }
  return amount;
}

/** A non-empty string of at most 200 characters. */
export function textField(body: Record<string, unknown>, name: string): string {
  const value = body[name];
  if (typeof value !== 'string' || value === '' || value.length > 200) {
    throw new BadRequestError(`${name} must be a non-empty string of at most 200 characters`);
  }
  return value;
}

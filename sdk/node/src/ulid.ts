/**
 * ULID generator used for `batch_id` values (docs/protocol.md §5): 26
 * Crockford base32 characters encoding a 48-bit millisecond timestamp followed
 * by 80 random bits, so batch ids sort by creation time and are globally unique.
 */

import { randomBytes } from 'node:crypto';

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const MASK80 = (1n << 80n) - 1n;

let lastMs = -1;
let lastRandom = 0n;

function random80(): bigint {
  return BigInt('0x' + randomBytes(10).toString('hex'));
}

/** Return a new ULID string (monotonic within a millisecond). */
export function newBatchId(nowMs: number = Date.now()): string {
  let rand: bigint;
  if (nowMs === lastMs) {
    rand = (lastRandom + 1n) & MASK80;
    if (rand === 0n) rand = 1n;
  } else {
    rand = random80();
  }
  lastMs = nowMs;
  lastRandom = rand;
  let value = (BigInt(Math.max(0, nowMs) % 2 ** 48) << 80n) | rand;
  let out = '';
  for (let i = 0; i < 26; i++) {
    out = CROCKFORD[Number(value & 0x1fn)] + out;
    value >>= 5n;
  }
  return out;
}

export function isValidBatchId(value: unknown): boolean {
  if (typeof value !== 'string' || value.length !== 26) return false;
  for (const ch of value) if (!CROCKFORD.includes(ch)) return false;
  return true;
}

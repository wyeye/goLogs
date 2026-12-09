/** Process lifecycle: flush pending records when the event loop drains. */

import type { GologClient } from './client.js';

const live = new Set<GologClient>();
let hooked = false;

function onBeforeExit(): void {
  // `flush` (not `close`): `beforeExit` can fire more than once and the
  // application may still schedule work afterwards. The pending HTTP request
  // keeps the loop alive until the records are handed over.
  for (const client of live) {
    if (client.config.flushOnExit) void client.flush(2000).catch(() => undefined);
  }
}

export function register(client: GologClient): void {
  live.add(client);
  if (!hooked) {
    hooked = true;
    process.on('beforeExit', onBeforeExit);
  }
}

export function unregister(client: GologClient): void {
  live.delete(client);
}

export function clients(): GologClient[] {
  return Array.from(live);
}

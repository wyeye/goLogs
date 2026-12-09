import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { type TestServer, startServer } from './helpers.js';

let server: TestServer;
beforeEach(async () => {
  server = await startServer();
});
afterEach(async () => {
  await server.close();
});

function runChild(mode: string): Promise<{ code: number | null; stderr: string }> {
  const script = fileURLToPath(new URL('./fixtures/exit-flush.ts', import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', 'tsx', script, mode], {
      env: { ...process.env, GOLOG_ENDPOINT: server.url, GOLOG_API_KEY: 'gl_test_key', GOLOG_SERVICE: 'child', GOLOG_FLUSH_INTERVAL: '60s' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    let stderr = '';
    child.stderr.on('data', (c) => (stderr += c));
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, stderr }));
  });
}

const messages = (): string[] => server.received.flatMap((r) => (r.body?.logs ?? []).map((l: { msg: string }) => l.msg));

describe('process exit', () => {
  it('flushes queued records when the event loop drains (no shutdown call)', async () => {
    const { code, stderr } = await runChild('natural');
    expect(stderr).toBe('');
    expect(code).toBe(0);
    expect(messages().sort()).toEqual(['exit flush: error', 'exit flush: info']);
  });

  it('flushes on an explicit shutdown()', async () => {
    expect((await runChild('shutdown')).code).toBe(0);
    expect(messages()).toHaveLength(2);
  });

  it('does NOT flush on process.exit() (documented limitation)', async () => {
    expect((await runChild('process-exit')).code).toBe(0);
    expect(messages()).toHaveLength(0);
  });
});

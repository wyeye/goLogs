#!/usr/bin/env node
// CLI entry point for the mock API: `node mock/serve.mjs [--port 8081]`.
// Port can also be given via MOCK_PORT; `--port 0` picks a free port.
import { createMockServer } from './server.mjs';

const argv = process.argv.slice(2);
function argValue(flag) {
  const idx = argv.indexOf(flag);
  if (idx >= 0 && argv[idx + 1]) return argv[idx + 1];
  const inline = argv.find((a) => a.startsWith(`${flag}=`));
  return inline ? inline.slice(flag.length + 1) : undefined;
}

const port = Number(argValue('--port') ?? process.env.MOCK_PORT ?? 8081);
const host = argValue('--host') ?? process.env.MOCK_HOST ?? '127.0.0.1';
const seed = Number(argValue('--seed') ?? process.env.MOCK_SEED ?? 20250101);

const mock = createMockServer({ seed });
const { url } = await mock.listen(port, host);
console.log(`[mock] goLogs API listening on ${url}/api/v1 (token: any "Authorization: Bearer <token>")`);

const shutdown = () => {
  mock.close().then(() => process.exit(0));
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

// Runnable end-to-end example: Fastify + pino + fetch, all reporting to goLogs.
//
//   export GOLOG_ENDPOINT=http://127.0.0.1:8080 GOLOG_API_KEY=gl_dev_xxx GOLOG_SERVICE=node-demo
//   npm run build && node examples/fastify-pino.mjs
//
// Needs `fastify` and `pino` (devDependencies of this package).
import Fastify from 'fastify';
import pino from 'pino';

import * as golog from '@wyeye/golog-sdk';
import { gologFastify } from '@wyeye/golog-sdk/fastify';
import { instrumentFetch } from '@wyeye/golog-sdk/fetch';
import { createPinoStream, pinoMixin } from '@wyeye/golog-sdk/pino';

const client = golog.init(); // endpoint / api key / service come from GOLOG_* (or pass them here)
instrumentFetch(); // outbound fetch() calls become CLIENT spans with traceparent

const app = Fastify({
  logger: {
    level: 'info',
    mixin: pinoMixin, // trace_id / span_id in the stdout lines as well
    stream: pino.multistream([{ stream: process.stdout }, { stream: createPinoStream() }]),
  },
});
await app.register(gologFastify, { ignorePaths: ['/health'] });

app.get('/health', async () => 'ok');
app.get('/orders/:id', async (request) => {
  request.log.info({ orderId: request.params.id }, 'loading order');
  // A nested span; everything logged inside carries its span id.
  return golog.withSpan('db.query', async () => {
    request.log.warn({ table: 'orders' }, 'slow query');
    return { id: request.params.id };
  });
});
app.get('/fail', async () => {
  throw new Error('order service exploded');
});

const address = await app.listen({ port: 0, host: '127.0.0.1' });
for (const path of ['/orders/42?token=hidden', '/fail', '/health']) {
  const res = await fetch(address + path); // traced by instrumentFetch
  console.log(path, res.status, 'trace', res.headers.get('x-trace-id'));
}
await app.close();
await golog.shutdown(); // drain the queue before exiting
console.log(client.stats());

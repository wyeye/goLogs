// Run in a child process: log and exit WITHOUT calling shutdown().
import * as golog from '../../src/index.js';

const mode = process.argv[2];
const client = golog.init();
client.info('exit flush: info');
client.error('exit flush: error', { err: new Error('x') });
if (mode === 'process-exit') process.exit(0); // documented: does not flush
if (mode === 'shutdown') await golog.shutdown(2000);

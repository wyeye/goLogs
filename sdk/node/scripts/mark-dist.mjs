// Mark the two build outputs so Node picks the right module system.
import { writeFileSync } from 'node:fs';
writeFileSync('dist/esm/package.json', '{"type":"module"}\n');
writeFileSync('dist/cjs/package.json', '{"type":"commonjs"}\n');

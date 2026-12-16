import path from 'node:path';
import type { DocsTwoslashOptions } from 'darjeeling/mdx';

/**
 * Twoslash configuration for Kyber's docs: mounts `kybersql` directly from `../kybersql/src` so
 * `ts twoslash` code blocks resolve real `LiveQuery`, `RowEvent`, `ValueEvent`, `LiveBatch`, and
 * `sql.as()` types and JSDoc hovers straight from the driver source.
 */
export function kyberTwoslash(): DocsTwoslashOptions {
  const kybersqlRoot = path.resolve(process.cwd(), '../kybersql');
  return {
    packages: [{ name: 'kybersql', root: kybersqlRoot, entries: ['src/index.ts'] }],
    compilerOptions: {
      types: ['node'],
      skipLibCheck: true,
      // Point `kybersql` at its mounted TypeScript source (package.json points at dist/) and
      // resolve its `postgres` 4.1 peer types from kybersql/node_modules.
      paths: {
        kybersql: [path.join(process.cwd(), 'node_modules/kybersql/src/index.ts')],
        postgres: [path.join(kybersqlRoot, 'node_modules/postgres/types/index.d.ts')],
      },
    },
    docsLimit: 320,
  };
}

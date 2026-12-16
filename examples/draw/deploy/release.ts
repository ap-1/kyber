/**
 * What identifies a Draw release, a directory holding `dist/` (the page) and `dist-server/server.js` (the bundled
 * server): the hash of each, as `cutover.sh` computes them on the host, and anything the bundle imports that Node
 * doesn't provide, which the host doesn't have. A failed `vite build --ssr` can leave a partial server.js that still
 * imports `postgres`.
 *
 *   node release.ts <release>    prints {"server", "static", "foreign"} as JSON
 */
import { createHash } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { isBuiltin } from 'node:module';
import path from 'node:path';

const sha256 = (data: Uint8Array | string) => createHash('sha256').update(data).digest('hex');

/** The hash of `dist-server/server.js`, which is all the service runs. */
export function serverHash(release: string): string {
  return sha256(readFileSync(path.join(release, 'dist-server', 'server.js')));
}

/**
 * The hash of `dist/`: `sha256sum` of every file under it in byte order of `./path`, then the hash of that listing, as
 * `find . -type f | sort | xargs sha256sum | sha256sum` gives it. AppleDouble `._` files are left out.
 */
export function staticHash(release: string): string {
  const root = path.join(release, 'dist');
  const files: string[] = [];
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (!entry.name.startsWith('._')) files.push(`./${path.relative(root, full).split(path.sep).join('/')}`);
    }
  };
  walk(root);
  files.sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  return sha256(files.map((f) => `${sha256(readFileSync(path.join(root, f)))}  ${f}\n`).join(''));
}

/** What server.js imports, statically or dynamically, that isn't one of Node's builtins. */
export function foreignImports(release: string): string[] {
  const code = readFileSync(path.join(release, 'dist-server', 'server.js'), 'utf8');
  const specifiers = [
    ...[...code.matchAll(/^\s*(?:import|export)\b[^;'"`]*?["']([^"']+)["']/gm)].map((m) => m[1]!),
    ...[...code.matchAll(/\bimport\(\s*["']([^"']+)["']\s*\)/g)].map((m) => m[1]!),
  ];
  return [...new Set(specifiers.filter((s) => !isBuiltin(s)))];
}

if (import.meta.main) {
  const release = process.argv[2];
  if (!release) {
    console.error('usage: node release.ts <release directory>');
    process.exit(2);
  }
  console.log(JSON.stringify({ server: serverHash(release), static: staticHash(release), foreign: foreignImports(release) }));
}

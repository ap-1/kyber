import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { cp, mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

// Linked packages can be bundled for SSR where an installed package is externalized.
// Copy the fixture under node_modules, with no driver and just one framework in reach.
for (const [name, peers] of Object.entries({
  react: ['react', 'react-dom'],
  solid: ['solid-js', 'vite-plugin-solid'],
  qwik: ['@builder.io/qwik'],
})) {
  test(name + ' alone: browser bundle and server render', async t => {
    const cwd = await mkdtemp(join(tmpdir(), 'kyber-ui-'));
    t.after(() => rm(cwd, { recursive: true, force: true }));
    await writeFile(join(cwd, 'package.json'), JSON.stringify({
      name: 'board-' + name, type: 'module', private: true, dependencies: { kybersql: 'file:preview' },
    }));
    await cp('preview', join(cwd, 'node_modules/kybersql'), { recursive: true });
    for (const dep of ['vite', ...peers]) {
      const link = join(cwd, 'node_modules', dep);
      await mkdir(dirname(link), { recursive: true });
      await symlink(resolve('node_modules', dep), link, 'junction');
    }
    await cp('src', join(cwd, 'src'), { recursive: true });
    await cp('build.js', join(cwd, 'build.js'));
    execFileSync(process.execPath, ['build.js', name], { cwd });
    const entry = name === 'qwik' ? 'entry.ssr' : name;
    const { render } = await import(pathToFileURL(join(cwd, 'server-build', entry + '.js')));
    const html = await render({ version: 0, rows: [{ id: 1, city: 'Paris' }] });
    assert.match(html, /<li[^>]*>Paris<\/li>/);
  });
}

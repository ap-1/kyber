import { build } from 'vite';
import solid from 'vite-plugin-solid';
import { qwikVite } from '@builder.io/qwik/optimizer';

// Qwik needs the client manifest before the server build.
let manifest;
for (const ssr of [false, true]) {
  await build({
    plugins: [qwikVite({
      client: { input: 'src/qwik.jsx', manifestOutput: m => { manifest = m; } },
      ssr: { input: 'src/entry.ssr.jsx', outDir: 'server-build', manifestInput: manifest },
    })],
    build: { ssr },
  });
  for (const name of ['react', 'solid']) {
    await build({
      plugins: name === 'solid' ? [solid({ ssr: true })] : [],
      build: {
        ssr, emptyOutDir: false, outDir: ssr ? 'server-build' : 'dist',
        rollupOptions: { input: 'src/' + name + '.jsx', output: { entryFileNames: name + '.js' } },
      },
    });
  }
}

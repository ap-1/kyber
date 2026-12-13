import { build } from 'vite';

// Inspect lazy chunks too. A browser shim for Node is a failure.
function browserCheck(name) {
  return {
    name: 'check-' + name,
    generateBundle(_, bundle) {
      for (const id of this.getModuleIds()) {
        if (/browser-external|^node:|\/preview\/driver\.js|\/kybersql\/dist\/|\/node_modules\/postgres\//.test(id))
          this.error('Server dependency in ' + name + ': ' + id);
        for (const [peer, path] of Object.entries({ react: 'react', solid: 'solid-js', qwik: '@builder.io/qwik' })) {
          if (peer !== name && id.includes('/node_modules/' + path + '/'))
            this.error('Unexpected framework in ' + name + ': ' + id);
        }
      }
      const chunks = Object.values(bundle).filter(item => item.type === 'chunk');
      if (!chunks.some(chunk => chunk.code.includes('EventSource')) ||
          chunks.some(chunk => chunk.code.includes('text/event-stream')))
        this.error('Expected the browser half of kybersql/http alone in ' + name);
    },
  };
}

// The isolated package test runs one build with only that framework installed.
const only = process.argv[2];
if (!only || only === 'qwik') {
  const { qwikVite } = await import('@builder.io/qwik/optimizer');
  // Qwik needs the client manifest before the server build.
  let manifest;
  for (const ssr of [false, true]) {
    await build({
      plugins: [qwikVite({
        client: { input: 'src/qwik.jsx', manifestOutput: m => { manifest = m; } },
        ssr: { input: 'src/entry.ssr.jsx', outDir: 'server-build', manifestInput: manifest },
      }), !ssr && browserCheck('qwik')],
      build: { ssr },
    });
    if (!ssr && !Object.values(manifest.symbols).some(symbol => symbol.ctxName === 'useVisibleTask$'))
      throw Error('Missing optimized Qwik subscription task');
  }
}

for (const name of ['react', 'solid']) {
  if (only && only !== name) continue;
  const solid = name === 'solid' && (await import('vite-plugin-solid')).default;
  for (const ssr of [false, true]) {
    await build({
      plugins: [solid && solid({ ssr: true }), !ssr && browserCheck(name)],
      build: {
        ssr, emptyOutDir: false, outDir: ssr ? 'server-build' : 'dist',
        rollupOptions: { input: 'src/' + name + '.jsx', output: { entryFileNames: name + '.js' } },
      },
    });
  }
}

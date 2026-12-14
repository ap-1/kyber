import { defineConfig } from 'vite';

// `nub run dev` serves the page and sends /api to `nub run server`. `nub run build` writes the page to dist/ and
// the server, with kybersql inside it, to dist-server/server.js.
export default defineConfig({
  server: { proxy: { '/api': { target: 'http://127.0.0.1:3415', ws: true } } },
  ssr: { noExternal: true },
  build: { target: 'es2022' },
});

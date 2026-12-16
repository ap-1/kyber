import { defineConfig } from 'vite';

// `nub run dev` serves the page and sends /api to `nub run server`. `nub run build` writes the page to dist/ and
// the server, with kybersql inside it, to dist-server/server.js.
//
// kybersql comes from its source in this checkout (tsconfig.json's `paths`), as `nub run server` runs it (source.ts),
// never from kybersql/dist: nothing rebuilds that, so it holds whatever commit it was last built at. On 2026-12-16 a
// server.js bundled from one built on 2026-12-13, before a live query on an unlogged table could move off a standby,
// was deployed and could not start.
export default defineConfig({
  server: { proxy: { '/api': { target: 'http://127.0.0.1:3415', ws: true } } },
  resolve: { tsconfigPaths: true },
  ssr: { noExternal: true },
  build: { target: 'es2022' },
});

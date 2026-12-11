import { existsSync } from 'node:fs';
import path from 'node:path';
import { docsKit } from 'docs-kit/vite';
import { defineConfig, type Plugin } from 'vite';
import * as mdxConfig from './source.config.ts';

const demoProxy = {
  '/api/demo': {
    target: process.env.DEMO_PROXY_TARGET ?? 'http://127.0.0.1:3415',
    changeOrigin: true,
  },
};

/** Match Vercel's cleanUrls in `vite preview` so `/docs` serves `build/client/docs/index.html`. */
function previewCleanUrls(): Plugin {
  return {
    name: 'preview-clean-urls',
    configurePreviewServer(server) {
      server.middlewares.use((req, _res, next) => {
        const url = req.url?.split('?')[0];
        if (url && url !== '/' && !url.endsWith('/') && !path.extname(url)) {
          const candidate = path.join(import.meta.dirname, 'build/client', url, 'index.html');
          if (existsSync(candidate)) req.url = `${url}/${req.url!.slice(url.length)}`;
        }
        next();
      });
    },
  };
}

export default defineConfig({
  plugins: [...docsKit(mdxConfig), previewCleanUrls()],
  resolve: {
    alias: {
      '@': import.meta.dirname,
      collections: path.join(import.meta.dirname, '.source'),
    },
  },
  server: { port: 3411, proxy: demoProxy },
  preview: { proxy: demoProxy },
  ssr: { external: ['@vercel/og'] },
});

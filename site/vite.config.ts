import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { docsKit } from 'docs-kit/vite';
import { defineConfig, type Plugin } from 'vite';
import { sectionHtml, type SectionIndex } from './lib/sections.ts';
import * as mdxConfig from './source.config.ts';

const demoProxy = {
  '/api/demo': {
    target: process.env.DEMO_PROXY_TARGET ?? 'http://127.0.0.1:3415',
    changeOrigin: true,
  },
};

/** Match Vercel's cleanUrls + `?section=<id>` card rewriting in `vite preview`. */
function previewCleanUrls(): Plugin {
  return {
    name: 'preview-clean-urls',
    configurePreviewServer(server) {
      server.middlewares.use((req, res, next) => {
        if (!req.url) return next();
        const parsed = new URL(req.url, 'http://localhost');
        const pathname = parsed.pathname.replace(/\/$/, '') || '/';
        const section = parsed.searchParams.get('section');
        const accept = req.headers.accept ?? '';
        if (section && !accept.includes('text/markdown')) {
          const indexPath = path.join(import.meta.dirname, 'build/sections.json');
          if (existsSync(indexPath)) {
            const index = JSON.parse(readFileSync(indexPath, 'utf8')) as SectionIndex;
            const tags = Object.hasOwn(index, pathname) ? index[pathname]?.[section] : undefined;
            const htmlPath = path.join(import.meta.dirname, 'build/client', pathname, 'index.html');
            if (tags && existsSync(htmlPath)) {
              const html = sectionHtml(readFileSync(htmlPath, 'utf8'), tags);
              res.statusCode = 200;
              res.setHeader('Content-Type', 'text/html; charset=utf-8');
              res.setHeader('Vary', 'Accept');
              res.end(req.method === 'HEAD' ? undefined : html);
              return;
            }
          }
        }
        if (pathname !== '/' && !path.extname(pathname)) {
          const candidate = path.join(import.meta.dirname, 'build/client', pathname, 'index.html');
          if (existsSync(candidate)) req.url = `${pathname}/${parsed.search}`;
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

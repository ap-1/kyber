import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { docsRoutes, route } from 'darjeeling/routes';
import { darjeeling } from 'darjeeling/vite';
import { defineConfig, type Plugin } from 'vite';
import { DOC_PAGES, ogSlugFor } from './lib/docs-pages.ts';
import { sectionHtml, type SectionIndex } from './lib/sections.ts';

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

const subHrefs = (prefix: string) => DOC_PAGES.filter((p) => p.href.startsWith(prefix)).map((p) => p.href);
const topLevelDocHrefs = DOC_PAGES.filter((p) => p.href !== '/docs' && p.href.split('/').length === 3).map((p) => p.href);

const routes = [
  route('', 'routes/home.tsx'),
  route('docs', 'routes/docs.tsx', { id: 'docs' }),
  route('docs/recipes/:sub', 'routes/docs.tsx', { id: 'routes/docs-recipes-sub', prerender: subHrefs('/docs/recipes/') }),
  route('docs/clients/:sub', 'routes/docs.tsx', { id: 'routes/docs-clients-sub', prerender: subHrefs('/docs/clients/') }),
  route('docs/deploy/:sub', 'routes/docs.tsx', { id: 'routes/docs-deploy-sub', prerender: subHrefs('/docs/deploy/') }),
  route('docs/compare/:sub', 'routes/docs.tsx', { id: 'routes/docs-compare-sub', prerender: subHrefs('/docs/compare/') }),
  route('docs/:slug', 'routes/docs.tsx', { id: 'routes/docs-slug', prerender: topLevelDocHrefs }),
  route('whitepaper', 'routes/whitepaper.tsx'),
  route('search.json', 'routes/search.ts'),
  ...docsRoutes({
    page: false,
    llms: 'routes/llms.ts',
    markdown: 'routes/markdown.ts',
    sitemap: 'routes/sitemap.ts',
    manifest: false,
    og: false,
  }),
  route('opengraph-image.png', 'routes/opengraph-image.tsx'),
  route('og/whitepaper.png', 'routes/og-whitepaper.tsx'),
  ...DOC_PAGES.map((p) => {
    const og = ogSlugFor(p.slug);
    return route(`og/${og}.png`, 'routes/og-page.tsx', { id: `og/${og}` });
  }),
];

export default defineConfig({
  plugins: [
    ...darjeeling({
      mdx: async (environment) => (await import('./lib/mdx-options.ts')).mdxOptions(environment),
      root: 'app/root.tsx',
      routes,
    }),
    previewCleanUrls(),
  ],
  resolve: {
    alias: {
      '@': import.meta.dirname,
    },
  },
  server: { port: 3411, proxy: demoProxy, watch: { ignored: ['**/build/**'] } },
  preview: { proxy: demoProxy },
  ssr: { external: ['@vercel/og'] },
});

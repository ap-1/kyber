import { index, route, type RouteConfig } from '@react-router/dev/routes';
import { docsRoutes } from 'docs-kit/routes';

export default [
  index('routes/home.tsx'),
  route('docs', 'routes/docs.tsx'),
  route('docs/recipes/:sub', 'routes/docs.tsx', { id: 'routes/docs-recipes-sub' }),
  route('docs/clients/:sub', 'routes/docs.tsx', { id: 'routes/docs-clients-sub' }),
  route('docs/deploy/:sub', 'routes/docs.tsx', { id: 'routes/docs-deploy-sub' }),
  route('docs/compare/:sub', 'routes/docs.tsx', { id: 'routes/docs-compare-sub' }),
  route('docs/:slug', 'routes/docs.tsx', { id: 'routes/docs-slug' }),
  route('whitepaper', 'routes/whitepaper.tsx'),
  route('search.json', 'routes/search.ts'),
  ...docsRoutes({
    page: false,
    llms: 'routes/llms.ts',
    markdown: 'routes/markdown.ts',
    sitemap: 'routes/sitemap.ts',
    manifest: false,
  }),
  route('opengraph-image.png', 'routes/opengraph-image.tsx'),
  route('og/whitepaper.png', 'routes/og-whitepaper.tsx'),
  route('og/:slug.png', 'routes/og-page.tsx'),
] satisfies RouteConfig;

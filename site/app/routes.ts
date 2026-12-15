import { index, route, type RouteConfig } from '@react-router/dev/routes';
import { docsRoutes } from 'docs-kit/routes';

export default [
  index('routes/home.tsx'),
  route('docs', 'routes/docs.tsx'),
  route('benchmarks', 'routes/benchmarks.tsx'),
  route('whitepaper', 'routes/whitepaper.tsx'),
  ...docsRoutes({ page: false, markdown: 'routes/markdown.ts', sitemap: 'routes/sitemap.ts', manifest: false }),
  route('opengraph-image.png', 'routes/opengraph-image.tsx'),
  route('og/docs.png', 'routes/og-docs.tsx'),
  route('og/benchmarks.png', 'routes/og-benchmarks.tsx'),
  route('og/whitepaper.png', 'routes/og-whitepaper.tsx'),
] satisfies RouteConfig;

import type { Config } from '@react-router/dev/config';
import { docsPrerender } from 'docs-kit/routes';

export default {
  ssr: false,
  prerender: [
    '/',
    '/docs',
    '/patterns',
    '/whitepaper',
    ...docsPrerender({ page: false, sitemap: 'routes/sitemap.ts', manifest: false }),
    '/opengraph-image.png',
    '/og/docs.png',
    '/og/patterns.png',
    '/og/whitepaper.png',
  ],
} satisfies Config;

import type { Config } from '@react-router/dev/config';
import { docsPrerender } from 'docs-kit/routes';
import { DOC_PAGES, ogSlugFor } from './lib/docs-pages.ts';

export default {
  ssr: false,
  prerender: [
    '/',
    ...DOC_PAGES.map((p) => p.href),
    '/whitepaper',
    '/search.json',
    ...docsPrerender({
      page: false,
      llms: 'routes/llms.ts',
      markdown: 'routes/markdown.ts',
      sitemap: 'routes/sitemap.ts',
      manifest: false,
    }),
    '/opengraph-image.png',
    '/og/whitepaper.png',
    ...DOC_PAGES.map((p) => `/og/${ogSlugFor(p.slug)}.png`),
  ],
} satisfies Config;

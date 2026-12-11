import type { Config } from '@react-router/dev/config';
import { docsPrerender } from 'docs-kit/routes';

export default {
  ssr: false,
  prerender: ['/', '/docs', '/whitepaper', ...docsPrerender({ page: false, sitemap: 'routes/sitemap.ts', manifest: false }), '/opengraph-image.png'],
} satisfies Config;

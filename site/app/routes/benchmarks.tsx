import { pageLoader } from 'docs-kit/page.server';
import { pageOgImage } from '@/lib/og-url.server';

export { default, meta } from './docs';

export async function loader() {
  const [data, image] = await Promise.all([
    pageLoader({ params: { slug: 'benchmarks' } }),
    pageOgImage('/og/benchmarks.png', 'app/routes/og-benchmarks.tsx'),
  ]);
  return { ...data, image };
}

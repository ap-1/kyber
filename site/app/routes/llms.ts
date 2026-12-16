import { markdownOf, sitePageSlugs } from 'darjeeling/page.server';
import { transformDocSource } from './markdown';

export async function loader() {
  const parts = await Promise.all(
    sitePageSlugs().map((slug) => markdownOf(slug, (src) => transformDocSource(src, slug))),
  );
  return new Response(parts.join('\n'), {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
}

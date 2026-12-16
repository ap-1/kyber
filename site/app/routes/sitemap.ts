import site from '@/docs.config';
import { blogUrl, publishedPosts } from '@/lib/blog.server';
import { DOC_PAGES } from '@/lib/docs-pages';

export async function loader() {
  const urls = [
    `${site.url}/`,
    ...DOC_PAGES.map((p) => `${site.url}${p.href}`),
    `${site.url}/whitepaper`,
    `${site.url}${blogUrl}`,
    ...publishedPosts.map((p) => `${site.url}${blogUrl}/${p.slug}`),
  ].map((loc) => `  <url><loc>${loc}</loc></url>\n`);
  const xml = `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join('')}</urlset>\n`;
  return new Response(xml, { headers: { 'Content-Type': 'application/xml; charset=utf-8' } });
}

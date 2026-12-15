import site from '@/docs.config';

export async function loader() {
  const urls = [`${site.url}/`, `${site.url}/docs`, `${site.url}/benchmarks`, `${site.url}/whitepaper`].map((loc) => `  <url><loc>${loc}</loc></url>\n`);
  const xml = `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join('')}</urlset>\n`;
  return new Response(xml, { headers: { 'Content-Type': 'application/xml; charset=utf-8' } });
}

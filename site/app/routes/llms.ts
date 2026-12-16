import { markdownOf, sitePageSlugs } from 'darjeeling/page.server';
import { blogMarkdownOf, publishedPosts } from '@/lib/blog.server';
import { transformDocSource } from './markdown';

export async function loader() {
  const docParts = await Promise.all(
    sitePageSlugs().map((slug) => markdownOf(slug, (src) => transformDocSource(src, slug))),
  );
  const blogParts = await Promise.all(publishedPosts.map((post) => blogMarkdownOf(post)));
  return new Response([...docParts, ...blogParts].join('\n'), {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
}

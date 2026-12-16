import { readFile } from 'node:fs/promises';
import { blog } from 'collections/server';
import { pageMarkdown } from 'darjeeling/remark-sections';
import site from '@/docs.config';
import { transformDocSource } from '@/app/routes/markdown';
import { blogUrl, type Post } from './blog-types';

export { blogUrl, type Post };

/** Draft posts render in dev or when `KYBER_SHOW_DRAFTS=1` is set; production builds omit them. */
export const includeDrafts = import.meta.env.DEV || process.env.KYBER_SHOW_DRAFTS === '1';

export const blogPosts: Post[] = blog
  .map((entry) => ({
    slug: entry.info.path.replace(/\.mdx?$/, ''),
    path: entry.info.path,
    title: entry.title,
    description: entry.description,
    date: entry.date,
    shown: new Date(`${entry.date}T00:00:00Z`).toLocaleDateString('en-US', {
      year: 'numeric',
      month: 'long',
      day: 'numeric',
      timeZone: 'UTC',
    }),
    draft: entry.draft ? true : undefined,
    release: entry.release ? { tag: entry.release, url: `${site.repo}/releases/tag/${entry.release}` } : undefined,
  }))
  .filter((post) => includeDrafts || !post.draft)
  .sort((a, b) => b.date.localeCompare(a.date) || b.slug.localeCompare(a.slug));

/** Published posts only (never includes `draft: true`, even in dev or preview builds). */
export const publishedPosts: Post[] = blogPosts.filter((post) => !post.draft);

/** Render the blog index as CommonMark for `/blog.md`. */
export function blogIndexMarkdown(list: readonly Post[]): string {
  const lines = ['# Kyber Blog', '', 'Engineering essays and release notes from the Kyber team.', ''];
  if (list.length === 0) {
    lines.push('No posts published yet.');
  } else {
    for (const post of list) {
      const badge = post.draft ? ' [Draft]' : '';
      lines.push(`- **[${post.title}](${site.url}${blogUrl}/${post.slug})**${badge} (${post.shown}): ${post.description}`);
    }
  }
  return `${lines.join('\n')}\n`;
}

/** Render a single blog post as CommonMark for `/blog/<slug>.md` and `/llms.txt`. */
export async function blogMarkdownOf(post: Post): Promise<string> {
  const raw = await readFile(`content/blog/${post.path}`, 'utf8');
  return pageMarkdown([transformDocSource(raw, post.slug)], {
    site: site.url,
    page: `${blogUrl}/${post.slug}`,
  });
}

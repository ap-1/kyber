import { blogIndexMarkdown, blogMarkdownOf, blogPosts } from '@/lib/blog.server';

export async function loader({ request }: { request: Request }) {
  const pathname = new URL(request.url).pathname;
  if (pathname === '/blog.md') {
    return new Response(blogIndexMarkdown(blogPosts), {
      headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
    });
  }
  const slug = pathname.replace(/^\/blog\/|\.md$/g, '');
  const post = blogPosts.find((p) => p.slug === slug);
  if (!post) throw new Response('Not found', { status: 404 });
  return new Response(await blogMarkdownOf(post), {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
}

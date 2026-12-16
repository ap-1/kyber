import { blogPosts } from '@/lib/blog.server';
import { ogCard } from '@/lib/og';

export async function loader({ request }: { request: Request }) {
  const slug = new URL(request.url).pathname.replace(/^\/og\/blog\/|\.png$/g, '');
  const post = blogPosts.find((p) => p.slug === slug);
  if (!post) throw new Response('Not found', { status: 404 });
  return ogCard({
    title: post.title,
    breadcrumbs: ['Blog'],
  });
}

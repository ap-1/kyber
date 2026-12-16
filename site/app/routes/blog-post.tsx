import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { use, useMemo } from 'react';
import { fetchGitHubStars } from 'darjeeling/page.server';
import type { Route } from 'darjeeling/route';
import { siteMeta } from 'darjeeling/site';
import { BlogPostView } from '@/components/blog-post';
import { getMDXComponents } from '@/components/mdx';
import site from '@/docs.config';
import { blogPosts } from '@/lib/blog.server';
import { blogUrl } from '@/lib/blog-types';
import { loadPost } from '@/lib/blog-content';

export async function loader({ params }: Route.LoaderArgs) {
  const post = blogPosts.find((p) => p.slug === params.slug);
  if (!post) throw new Response('Not found', { status: 404 });

  const [ogRenderer, stars] = await Promise.all([
    readFile('lib/og.tsx'),
    fetchGitHubStars(site.repo),
  ]);
  const hash = createHash('sha256')
    .update(ogRenderer)
    .update(post.title)
    .update('Blog')
    .digest('hex')
    .slice(0, 16);

  return {
    post,
    image: `${site.url}/og/blog/${post.slug}.png?${hash}`,
    stars,
  };
}

export function meta({ loaderData }: Route.MetaArgs<typeof loader>): Route.MetaDescriptors {
  if (!loaderData) return [];
  const { post, image } = loaderData;
  return siteMeta(
    { ...site, ogAlt: `Kyber: ${post.title}` },
    {
      title: `${post.title} — ${site.name}`,
      description: post.description,
      url: `${site.url}${blogUrl}/${post.slug}`,
      markdown: `${site.url}${blogUrl}/${post.slug}.md`,
      image,
      type: 'article',
      index: !post.draft,
    },
  );
}

export default function BlogPost({ loaderData }: Route.ComponentProps<typeof loader>) {
  return useMemo(() => <PostContent loaderData={loaderData} />, [loaderData]);
}

function PostContent({ loaderData }: Pick<Route.ComponentProps<typeof loader>, 'loaderData'>) {
  const { post, stars } = loaderData;
  const file = use(loadPost(post.path));
  const toc = file.toc.filter((item) => item.depth <= 3);
  return (
    <BlogPostView post={post} toc={toc.length < 2 ? [] : toc} stars={stars}>
      <file.default components={getMDXComponents()} />
    </BlogPostView>
  );
}

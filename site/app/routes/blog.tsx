import { fetchGitHubStars } from 'darjeeling/page.server';
import type { Route } from 'darjeeling/route';
import { siteMeta } from 'darjeeling/site';
import { BlogIndex } from '@/components/blog-index';
import site from '@/docs.config';
import { blogPosts } from '@/lib/blog.server';
import { blogUrl } from '@/lib/blog-types';
import { pageOgImage } from '@/lib/og-url.server';

const description = 'Engineering essays and release notes on live queries, WAL decoding, and Postgres internals.';

export async function loader() {
  const [image, stars] = await Promise.all([
    pageOgImage('/opengraph-image.png', 'app/routes/opengraph-image.tsx'),
    fetchGitHubStars(site.repo),
  ]);
  return { posts: blogPosts, image, stars };
}

export function meta({ loaderData }: Route.MetaArgs<typeof loader>): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(
    { ...site, ogAlt: 'Kyber Blog: Engineering essays on live queries for Postgres.' },
    {
      title: `Blog — ${site.name}`,
      description,
      url: `${site.url}${blogUrl}`,
      markdown: `${site.url}${blogUrl}.md`,
      image: loaderData.image,
      type: 'website',
    },
  );
}

export default function Blog({ loaderData }: Route.ComponentProps<typeof loader>) {
  return <BlogIndex posts={loaderData.posts} stars={loaderData.stars} />;
}

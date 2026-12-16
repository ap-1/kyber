import { siteMeta, structuredData } from 'darjeeling/site';
import type { Route } from 'darjeeling/route';
import orbitron from '../../assets/fonts/orbitron.woff2?url';
import { HomeLanding } from '@/components/home-landing';
import site from '@/docs.config';
import { pageOgImage } from '@/lib/og-url.server';

export const links: Route.LinksFunction = () => [
  { rel: 'preload', href: orbitron, as: 'font', type: 'font/woff2', crossOrigin: 'anonymous' as const },
];

export async function loader() {
  return {
    description: site.description ?? '',
    image: await pageOgImage('/opengraph-image.png', 'app/routes/opengraph-image.tsx'),
    markdown: `${site.url}/llms.txt`,
  };
}

export function meta({ loaderData }: Route.MetaArgs<typeof loader>): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(
    { ...site, ogAlt: 'Kyber: Live queries for Postgres.' },
    {
      title: site.title,
      description: loaderData.description,
      url: site.url,
      markdown: loaderData.markdown,
      image: loaderData.image,
      type: 'website',
    },
  );
}

export default function Home({ loaderData }: Route.ComponentProps<typeof loader>) {
  const json = structuredData(site, loaderData.description);
  return (
    <>
      {json ? <script type="application/ld+json" dangerouslySetInnerHTML={{ __html: json }} /> : null}
      <HomeLanding />
    </>
  );
}

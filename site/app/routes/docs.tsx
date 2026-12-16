import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { CopyAgentPrompt } from 'darjeeling/components';
import { DocsPage } from 'darjeeling/page';
import { fetchGitHubStars, pageLoader } from 'darjeeling/page.server';
import type { Route } from 'darjeeling/route';
import { siteMeta } from 'darjeeling/site';
import { Brand } from '@/components/brand';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { docsPages, ogSlugFor, pageByHref } from '@/lib/docs-pages';
import { movedAnchorsScript } from '@/lib/moved-anchors';

export async function loader({ request }: Route.LoaderArgs) {
  const pathname = new URL(request.url).pathname.replace(/\.data$/, '').replace(/\/$/, '') || '/docs';
  const def = pageByHref(pathname);
  if (!def) throw new Response('Not found', { status: 404 });

  const [data, ogRenderer, stars] = await Promise.all([
    pageLoader({ params: { slug: def.slug } }),
    readFile('lib/og.tsx'),
    fetchGitHubStars(site.repo),
  ]);
  const ogSlug = ogSlugFor(def.slug);
  const hash = createHash('sha256')
    .update(ogRenderer)
    .update(data.title)
    .update(def.breadcrumbs.join('/'))
    .digest('hex')
    .slice(0, 16);

  return {
    ...data,
    href: def.href,
    navTitle: def.title,
    breadcrumbs: def.breadcrumbs,
    image: `${site.url}/og/${ogSlug}.png?${hash}`,
    stars,
  };
}

export function meta({ loaderData }: Route.MetaArgs<typeof loader>): Route.MetaDescriptors {
  if (!loaderData) return [];
  const isIntro = loaderData.slug === '';
  const title = isIntro ? `Docs — ${site.name}` : `${loaderData.title} — ${site.name}`;
  const ogAlt = isIntro ? 'Kyber: Documentation' : `Kyber: ${loaderData.title}`;
  return siteMeta(
    { ...site, ogAlt },
    {
      title,
      description: loaderData.description,
      url: `${site.url}${loaderData.href}`,
      markdown: loaderData.markdown,
      image: loaderData.image,
      type: 'article',
    },
  );
}

export default function Docs({ loaderData }: Route.ComponentProps<typeof loader>) {
  useSectionParam();
  const isIntro = loaderData.slug === '';
  const crumbs = loaderData.breadcrumbs;
  return (
    <DocsPage
      data={loaderData}
      brand={<Brand />}
      pages={docsPages(loaderData.href)}
      pageTitle={loaderData.navTitle}
      nav={[
        { label: 'Docs', href: '/docs', active: true },
        { label: 'Whitepaper', href: '/whitepaper' },
      ]}
      titleAside={isIntro ? <CopyAgentPrompt /> : undefined}
      eyebrow={
        <span aria-label="Section">
          {crumbs.map((c, i) => (
            <span key={`${c}-${i}`} className="kyber-doc-kicker-seg">
              {i > 0 ? <span className="kyber-doc-kicker-sep" aria-hidden="true">/</span> : null}
              <span>{c}</span>
            </span>
          ))}
        </span>
      }
      before={isIntro ? <script dangerouslySetInnerHTML={{ __html: movedAnchorsScript }} /> : undefined}
      components={getMDXComponents()}
    />
  );
}

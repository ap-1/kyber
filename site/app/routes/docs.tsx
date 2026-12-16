import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { CopyAgentPrompt } from 'docs-kit/components';
import { DocsPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import type { Route } from './+types/docs';
import { Brand } from '@/components/brand';
import { DocsFooter } from '@/components/docs-footer';
import { DocsTopbar } from '@/components/docs-topbar';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { docsPages, ogSlugFor, pageByHref } from '@/lib/docs-pages';
import { getGithubStars } from '@/lib/github-stars.server';
import { movedAnchorsScript } from '@/lib/moved-anchors';

export async function loader({ request }: Route.LoaderArgs) {
  const pathname = new URL(request.url).pathname.replace(/\.data$/, '').replace(/\/$/, '') || '/docs';
  const def = pageByHref(pathname);
  if (!def) throw new Response('Not found', { status: 404 });

  const [data, ogRenderer, stars] = await Promise.all([
    pageLoader({ params: { slug: def.slug } }),
    readFile('lib/og.tsx'),
    getGithubStars(),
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

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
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

export default function Docs({ loaderData }: Route.ComponentProps) {
  useSectionParam();
  const isIntro = loaderData.slug === '';
  const crumbs = loaderData.breadcrumbs;
  return (
    <div className="kyber-docs-bp">
      <DocsTopbar href={loaderData.href} />
      <DocsPage
        data={loaderData}
        brand={<Brand />}
        pages={docsPages(loaderData.href)}
        pageTitle={loaderData.navTitle}
        star={false}
        titleAside={isIntro ? <CopyAgentPrompt /> : undefined}
        footer={<DocsFooter path={loaderData.path} initialStars={loaderData.stars} />}
        before={
          <>
            {isIntro ? <script dangerouslySetInnerHTML={{ __html: movedAnchorsScript }} /> : null}
            <div className="kyber-doc-kicker" aria-label="Section">
              {crumbs.map((c, i) => (
                <span key={`${c}-${i}`} className="kyber-doc-kicker-seg">
                  {i > 0 ? <span className="kyber-doc-kicker-sep" aria-hidden="true">/</span> : null}
                  <span>{c}</span>
                </span>
              ))}
            </div>
          </>
        }
        components={getMDXComponents()}
      />
    </div>
  );
}

import { CopyAgentPrompt } from 'docs-kit/components';
import { DocsPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import type { Route } from './+types/docs';
import { Brand } from '@/components/brand';
import { getMDXComponents } from '@/components/mdx';
import site from '@/docs.config';
import { docsPages } from '@/lib/docs-pages';

// Keep the right table of contents inside one 900px viewport: every top-level section shows, plus
// the key subheadings under Setup and Live queries; the rest stay on the page with their anchors.
const FOLD = ['#identities-and-rls', '#read-replicas', '#fan-out', '#ephemeral-state', '#driver', '#protocol', '#how-it-works', '#production', '#alternatives', '#faq'];

export async function loader() {
  return pageLoader({ params: { slug: '' } });
}

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(site, {
    title: `Docs — ${site.name}`,
    description: loaderData.description,
    url: `${site.url}/docs`,
    markdown: loaderData.markdown,
    image: loaderData.image,
    type: 'article',
  });
}

export default function Docs({ loaderData }: Route.ComponentProps) {
  return (
    <DocsPage
      data={loaderData}
      brand={<Brand />}
      title="Documentation"
      titleAside={<CopyAgentPrompt />}
      pages={docsPages('/docs')}
      pageTitle="Documentation"
      components={getMDXComponents()}
      fold={FOLD}
    />
  );
}

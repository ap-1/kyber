import { CopyAgentPrompt } from 'docs-kit/components';
import { DocsPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import type { Route } from './+types/docs';
import { Brand } from '@/components/brand';
import { DocsNav } from '@/components/docs-nav';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { pageOgImage } from '@/lib/og-url.server';

// Keep the right table of contents inside one 900px viewport: every top-level section shows, plus
// the key subheadings under Setup and Live queries; the rest stay on the page with their anchors.
const FOLD = ['#identities-and-rls', '#read-replicas', '#fan-out', '#ephemeral-state', '#driver', '#protocol', '#how-it-works', '#production', '#alternatives', '#faq'];

export async function loader() {
  const [data, image] = await Promise.all([
    pageLoader({ params: { slug: '' } }),
    pageOgImage('/og/docs.png', 'app/routes/og-docs.tsx'),
  ]);
  return { ...data, image };
}

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(
    { ...site, ogAlt: 'Kyber: Documentation' },
    {
      title: `Docs — ${site.name}`,
      description: loaderData.description,
      url: `${site.url}/docs`,
      markdown: loaderData.markdown,
      image: loaderData.image,
      type: 'article',
    },
  );
}

export default function Docs({ loaderData }: Route.ComponentProps) {
  useSectionParam();
  return (
    <div className="kd-docs-single">
      <DocsNav current="/docs" />
      <DocsPage
        data={loaderData}
        brand={<Brand />}
        title="Documentation"
        titleAside={<CopyAgentPrompt />}
        components={getMDXComponents()}
        fold={FOLD}
      />
    </div>
  );
}

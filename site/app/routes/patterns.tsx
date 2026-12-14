import { CopyAgentPrompt } from 'docs-kit/components';
import { DocsPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import type { Route } from './+types/patterns';
import { Brand } from '@/components/brand';
import { DocsNav } from '@/components/docs-nav';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { KYBER_AGENT_PROMPT } from '@/lib/agent-prompt';
import { pageOgImage } from '@/lib/og-url.server';

const FOLD = ['#ephemeral-state', '#replicas-and-production'];

export async function loader() {
  const [data, image] = await Promise.all([
    pageLoader({ params: { slug: 'patterns' } }),
    pageOgImage('/og/patterns.png', 'app/routes/og-patterns.tsx'),
  ]);
  return { ...data, image };
}

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(
    { ...site, ogAlt: 'Kyber: Application patterns' },
    {
      title: `Patterns — ${site.name}`,
      description: loaderData.description,
      url: `${site.url}/patterns`,
      markdown: loaderData.markdown,
      image: loaderData.image,
      type: 'article',
    },
  );
}

export default function Patterns({ loaderData }: Route.ComponentProps) {
  useSectionParam();
  return (
    <div className="kd-docs-single">
      <DocsNav current="/patterns" />
      <DocsPage
        data={loaderData}
        brand={<Brand />}
        title="Application patterns"
        titleAside={<CopyAgentPrompt text={KYBER_AGENT_PROMPT} />}
        components={getMDXComponents()}
        fold={FOLD}
      />
    </div>
  );
}

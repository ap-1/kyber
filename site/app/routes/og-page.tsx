import { source } from 'docs-kit/page.server';
import { pageBySlug, slugFromOgParam } from '@/lib/docs-pages';
import { ogCard } from '@/lib/og';

export async function loader({ params }: { params: { slug?: string } }) {
  const slug = params.slug ? slugFromOgParam(params.slug) : undefined;
  if (slug === undefined) throw new Response('Not found', { status: 404 });
  const def = pageBySlug(slug);
  const page = source.getPage(slug ? [slug] : []);
  if (!def || !page) throw new Response('Not found', { status: 404 });

  if (slug === '') {
    return ogCard({ title: 'Documentation' });
  }
  return ogCard({
    title: page.data.title ?? def.title,
    breadcrumbs: def.breadcrumbs,
  });
}

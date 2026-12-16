import { source } from 'darjeeling/page.server';
import { pageBySlug, slugFromOgParam } from '@/lib/docs-pages';
import { ogCard } from '@/lib/og';

export async function loader({ params, request }: { params: { slug?: string }; request: Request }) {
  const param = params.slug ?? /\/og\/([^/]+)\.png$/.exec(new URL(request.url).pathname)?.[1];
  const slug = param ? slugFromOgParam(param) : undefined;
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

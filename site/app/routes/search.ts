import { readFile } from 'node:fs/promises';
import { source } from 'darjeeling/page.server';
import { searchIndex } from 'darjeeling/search';
import { DOC_PAGES, slugToUrl } from '@/lib/docs-pages';

export async function loader() {
  const slugs = [...DOC_PAGES.map((p) => p.slug), 'whitepaper'];
  const pages = (
    await Promise.all(
      slugs.map(async (slug) => {
        const page = source.getPage(slug ? [slug] : []);
        if (!page) return null;
        return {
          url: slugToUrl(slug),
          title: page.data.title ?? '',
          description: page.data.description,
          source: await readFile(`content/docs/${page.path}`, 'utf8'),
          toc: page.data.toc,
        };
      }),
    )
  ).filter((p): p is NonNullable<typeof p> => p !== null);

  return Response.json(searchIndex(pages));
}

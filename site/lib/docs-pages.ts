import type { ComponentProps } from 'react';
import type { DocsPage } from 'docs-kit/page';

type PageList = NonNullable<ComponentProps<typeof DocsPage>['pages']>;

/** Shared left-column page list for /docs, placing "On this page" TOC on the right. */
export function docsPages(current: '/docs' | '/whitepaper'): PageList {
  return {
    current,
    groups: [
      {
        label: 'Docs',
        items: [
          { title: 'Documentation', href: '/docs' },
          { title: 'Whitepaper', href: '/whitepaper' },
        ],
      },
    ],
    links: [{ title: 'Reylo', href: 'https://reylo.dev' }],
  };
}

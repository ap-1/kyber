import type { ComponentProps } from 'react';
import type { DocsPage } from 'darjeeling/page';

export type PageList = NonNullable<ComponentProps<typeof DocsPage>['pages']>;

export type DocPageDef = {
  /** File slug under `content/docs/` (`''` for `index.mdx`). */
  slug: string;
  /** Public URL path under `/docs`. */
  href: string;
  /** Short label in the left sidebar and mobile strip. */
  title: string;
  /** Breadcrumbs shown on the page's Open Graph social card. */
  breadcrumbs: readonly string[];
  /** Sidebar group label (`undefined` for the top unlabeled core group). */
  group?: string;
  /** Parent page slug for auto-expanding subpages (expanded only when viewing parent or a sibling). */
  parent?: string;
};

export const DOC_PAGES: readonly DocPageDef[] = [
  // Flat Zod-style top-level sidebar (no "Reference" group) with 4 collapsible sections:
  // Recipes, Clients, Deployment, Comparison.
  { slug: '', href: '/docs', title: 'Quickstart', breadcrumbs: ['Docs', 'Quickstart'] },
  { slug: 'live-queries', href: '/docs/live-queries', title: 'Live queries', breadcrumbs: ['Docs', 'Live queries'] },
  { slug: 'identities', href: '/docs/identities', title: 'Identities & RLS', breadcrumbs: ['Docs', 'Identities & RLS'] },
  { slug: 'replicas', href: '/docs/replicas', title: 'Read replicas', breadcrumbs: ['Docs', 'Read replicas'] },
  { slug: 'scaling', href: '/docs/scaling', title: 'Scaling & fan-out', breadcrumbs: ['Docs', 'Scaling & fan-out'] },
  { slug: 'ephemeral-state', href: '/docs/ephemeral-state', title: 'Ephemeral state', breadcrumbs: ['Docs', 'Ephemeral state'] },

  // Recipes (auto-expanding section)
  { slug: 'recipes', href: '/docs/recipes', title: 'Recipes', breadcrumbs: ['Docs', 'Recipes'] },
  { slug: 'recipes-feeds-chat', href: '/docs/recipes/feeds-chat', title: 'Feeds & chat', breadcrumbs: ['Docs', 'Recipes'], parent: 'recipes' },
  { slug: 'recipes-dashboards', href: '/docs/recipes/dashboards', title: 'Dashboards & aggregates', breadcrumbs: ['Docs', 'Recipes'], parent: 'recipes' },
  { slug: 'recipes-presence', href: '/docs/recipes/presence', title: 'Presence & live cursors', breadcrumbs: ['Docs', 'Recipes'], parent: 'recipes' },

  // Clients (auto-expanding section: per-language driver guides)
  { slug: 'clients', href: '/docs/clients', title: 'Clients', breadcrumbs: ['Docs', 'Clients'] },
  { slug: 'clients-typescript', href: '/docs/clients/typescript', title: 'TypeScript (kybersql)', breadcrumbs: ['Docs', 'Clients'], parent: 'clients' },
  { slug: 'clients-python', href: '/docs/clients/python', title: 'Python (psycopg)', breadcrumbs: ['Docs', 'Clients'], parent: 'clients' },
  { slug: 'clients-go', href: '/docs/clients/go', title: 'Go (pgx)', breadcrumbs: ['Docs', 'Clients'], parent: 'clients' },
  { slug: 'clients-rust', href: '/docs/clients/rust', title: 'Rust (sqlx, tokio-postgres)', breadcrumbs: ['Docs', 'Clients'], parent: 'clients' },
  { slug: 'clients-more', href: '/docs/clients/more', title: 'More languages', breadcrumbs: ['Docs', 'Clients'], parent: 'clients' },

  { slug: 'protocol', href: '/docs/protocol', title: 'Protocol', breadcrumbs: ['Docs', 'Protocol'] },

  // Deployment (auto-expanding section)
  { slug: 'deploy', href: '/docs/deploy', title: 'Deployment', breadcrumbs: ['Docs', 'Deployment'] },
  { slug: 'deploy-docker', href: '/docs/deploy/docker', title: 'Docker', breadcrumbs: ['Docs', 'Deployment'], parent: 'deploy' },
  { slug: 'deploy-linux', href: '/docs/deploy/linux', title: 'Linux & VPS', breadcrumbs: ['Docs', 'Deployment'], parent: 'deploy' },
  { slug: 'deploy-kubernetes', href: '/docs/deploy/kubernetes', title: 'Kubernetes', breadcrumbs: ['Docs', 'Deployment'], parent: 'deploy' },
  { slug: 'deploy-platforms', href: '/docs/deploy/platforms', title: 'Cloud platforms', breadcrumbs: ['Docs', 'Deployment'], parent: 'deploy' },
  { slug: 'deploy-production', href: '/docs/deploy/production', title: 'Production', breadcrumbs: ['Docs', 'Deployment'], parent: 'deploy' },

  // Comparison (auto-expanding section)
  { slug: 'compare', href: '/docs/compare', title: 'Comparison', breadcrumbs: ['Docs', 'Comparison'] },
  { slug: 'compare-supabase', href: '/docs/compare/supabase', title: 'Supabase Realtime', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-electric', href: '/docs/compare/electric', title: 'Electric', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-zero', href: '/docs/compare/zero', title: 'Zero', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-convex', href: '/docs/compare/convex', title: 'Convex', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-neon', href: '/docs/compare/neon', title: 'Neon Realtime', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-drizzle-pulse', href: '/docs/compare/drizzle-pulse', title: 'Drizzle Pulse', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-ivm', href: '/docs/compare/ivm', title: 'Materialize & Feldera', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },
  { slug: 'compare-listen-notify', href: '/docs/compare/listen-notify', title: 'LISTEN/NOTIFY & Polling', breadcrumbs: ['Docs', 'Comparison'], parent: 'compare' },

  { slug: 'how-it-works', href: '/docs/how-it-works', title: 'How it works', breadcrumbs: ['Docs', 'How it works'] },
  { slug: 'faq', href: '/docs/faq', title: 'FAQ', breadcrumbs: ['Docs', 'FAQ'] },
];

const BY_SLUG = new Map(DOC_PAGES.map((p) => [p.slug, p]));
const BY_HREF = new Map(DOC_PAGES.map((p) => [p.href, p]));

export function pageBySlug(slug: string): DocPageDef | undefined {
  return BY_SLUG.get(slug);
}

export function pageByHref(href: string): DocPageDef | undefined {
  return BY_HREF.get(href.replace(/\/$/, '') || '/');
}

export function slugToUrl(slug: string): string {
  if (slug === 'whitepaper') return '/whitepaper';
  return BY_SLUG.get(slug)?.href ?? (slug ? `/docs/${slug}` : '/docs');
}

export function ogSlugFor(slug: string): string {
  return slug === '' ? 'docs' : slug;
}

export function slugFromOgParam(param: string): string | undefined {
  if (param === 'docs') return '';
  return BY_SLUG.has(param) ? param : undefined;
}

export const DOC_LINKS = [
  { title: 'Whitepaper', href: '/whitepaper' },
  { title: 'Benchmarks', href: 'https://github.com/reylosql/kyber/tree/main/benchmarks' },
  { title: 'npm', href: 'https://www.npmjs.com/package/kybersql' },
  { title: 'Reylo', href: 'https://reylo.dev' },
] as const;

/**
 * Build the left-column page list for DocsShell, matching Reylo's sidebar: top-level pages in an
 * unlabeled group, Reference below, and nested subpages (`Deployment`, `Comparison`) expanded only
 * when viewing their overview page or one of their children.
 */
export function docsPages(current: string): PageList {
  const childrenByParent = new Map<string, DocPageDef[]>();
  for (const page of DOC_PAGES) {
    if (!page.parent) continue;
    let list = childrenByParent.get(page.parent);
    if (!list) {
      list = [];
      childrenByParent.set(page.parent, list);
    }
    list.push(page);
  }

  const groups: PageList['groups'] = [];
  for (const page of DOC_PAGES) {
    if (page.parent) continue;
    let group = groups.find((g) => g.label === page.group);
    if (!group) {
      group = { label: page.group, items: [] };
      groups.push(group);
    }
    const children = childrenByParent.get(page.slug);
    const open =
      children !== undefined &&
      (page.href === current || children.some((child) => child.href === current));
    group.items.push({
      title: page.title,
      href: page.href,
      ...(children !== undefined ? { expandable: true } : {}),
      ...(open ? { items: children.map((c) => ({ title: c.title, href: c.href })) } : {}),
    });
  }
  return {
    current,
    groups,
    linksLabel: 'Links',
    links: [...DOC_LINKS],
  };
}

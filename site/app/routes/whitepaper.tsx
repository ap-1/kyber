import { loadPage } from 'darjeeling/page';
import { pageLoader } from 'darjeeling/page.server';
import type { Route } from 'darjeeling/route';
import { siteMeta } from 'darjeeling/site';
import { AlertTriangle, Info } from 'lucide-react';
import { use, useEffect, useState, type ReactNode } from 'react';
import newsreaderLatin from '../../assets/fonts/newsreader-latin.woff2?url';
import { Brand } from '@/components/brand';
import { sectionLinkUrl } from '@/components/heading';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { pageOgImage } from '@/lib/og-url.server';
import '@/components/whitepaper.css';

export const links: Route.LinksFunction = () => [
  { rel: 'preload', href: newsreaderLatin, as: 'font', type: 'font/woff2', crossOrigin: 'anonymous' as const },
];

export async function loader() {
  const [data, image] = await Promise.all([
    pageLoader({ params: { slug: 'whitepaper' } }),
    pageOgImage('/og/whitepaper.png', 'app/routes/og-whitepaper.tsx'),
  ]);
  return { ...data, image };
}

export function meta({ loaderData }: Route.MetaArgs<typeof loader>): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(
    { ...site, ogAlt: 'Kyber Whitepaper: A reactivity engine for live queries in Postgres' },
    {
      title: `Whitepaper — ${site.name}`,
      description: loaderData.description,
      url: `${site.url}/whitepaper`,
      markdown: loaderData.markdown,
      image: loaderData.image,
      type: 'article',
    },
  );
}

function GitHubIcon() {
  return (
    <svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
      <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
    </svg>
  );
}

function ThemeToggle() {
  const [dark, setDark] = useState(true);

  useEffect(() => {
    setDark(document.documentElement.classList.contains('dark'));
  }, []);

  function toggle() {
    const next = !document.documentElement.classList.contains('dark');
    document.documentElement.classList.toggle('dark', next);
    document.documentElement.style.colorScheme = next ? 'dark' : 'light';
    try {
      localStorage.setItem('theme', next ? 'dark' : 'light');
    } catch {
      // ignore storage errors
    }
    setDark(next);
  }

  return (
    <button
      type="button"
      className="wp-theme-btn"
      onClick={toggle}
      aria-label={dark ? 'Switch to light theme' : 'Switch to dark theme'}
    >
      {dark ? (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <circle cx="12" cy="12" r="4" />
          <path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41" />
        </svg>
      ) : (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z" />
        </svg>
      )}
    </button>
  );
}

function WpHeading({
  as: As,
  id,
  children,
  ...rest
}: React.ComponentProps<'h2'> & { as: 'h2' | 'h3' }) {
  const [copied, setCopied] = useState(false);

  if (!id) return <As {...rest}>{children}</As>;

  const onClick = (event: React.MouseEvent<HTMLAnchorElement>) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    const sel = window.getSelection()?.toString();
    if (sel && sel.length > 0) return;
    event.preventDefault();
    const href = sectionLinkUrl(id);
    document.getElementById(id)?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    void navigator.clipboard
      ?.writeText(href)
      .then(() => {
        setCopied(true);
        setTimeout(() => setCopied(false), 1500);
      })
      .catch(() => {});
  };

  return (
    <As id={id} {...rest}>
      <a className="wp-heading-link" href={`/whitepaper?section=${id}#${id}`} onClick={onClick}>
        {children}
        <span className="wp-heading-hash" aria-hidden="true">
          {copied ? '✓' : '#'}
        </span>
      </a>
    </As>
  );
}

export default function Whitepaper({ loaderData }: Route.ComponentProps<typeof loader>) {
  useSectionParam();
  const files = use(loadPage(loaderData.path));
  const toc = files.flatMap((file) => file.toc).filter((item) => item.depth <= 2);
  const [activeId, setActiveId] = useState<string>(toc[0]?.url.slice(1) ?? '');

  useEffect(() => {
    const ids = toc.map((t) => t.url.slice(1)).filter(Boolean);
    if (ids.length === 0) return;

    const update = () => {
      if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 4) {
        setActiveId(ids[ids.length - 1]!);
        return;
      }
      let current = ids[0]!;
      for (const id of ids) {
        const el = document.getElementById(id);
        if (el && el.getBoundingClientRect().top <= 120) {
          current = id;
        }
      }
      setActiveId(current);
    };

    update();
    window.addEventListener('scroll', update, { passive: true });
    return () => window.removeEventListener('scroll', update);
  }, [toc.length]);

  const baseComponents = getMDXComponents();
  const components = {
    ...baseComponents,
    Callout: ({
      title,
      type = 'info',
      children,
    }: {
      title?: string;
      type?: 'info' | 'idea' | 'success' | 'warn' | 'warning' | 'error';
      children: ReactNode;
    }) => {
      const warns = type === 'warn' || type === 'warning' || type === 'error';
      const label = title ?? (warns ? 'Warning' : 'Note');
      const parts = label.split('`').map((part, i) => (i % 2 ? <code key={i}>{part}</code> : part));
      return (
        <aside className="dk-callout" data-type={warns ? 'warning' : 'info'}>
          <div className="dk-callout-head">
            {warns ? (
              <AlertTriangle strokeWidth={1.75} aria-hidden="true" />
            ) : (
              <Info strokeWidth={1.75} aria-hidden="true" />
            )}
            <span>{parts}</span>
          </div>
          <div className="dk-callout-body">{children}</div>
        </aside>
      );
    },
    h2: (props: React.ComponentProps<'h2'>) => <WpHeading as="h2" {...props} />,
    h3: (props: React.ComponentProps<'h3'>) => <WpHeading as="h3" {...props} />,
  };

  return (
    <div className="wp-page">
      <header className="wp-nav">
        <div className="wp-nav-inner">
          <Brand />
          <nav className="wp-nav-links" aria-label="Main">
            <a href="/docs">Docs</a>
            <a href="/whitepaper" aria-current="page">
              Whitepaper
            </a>
            <ThemeToggle />
            <a className="wp-gh-link" href={site.repo} aria-label="Kyber on GitHub">
              <GitHubIcon />
              <span>GitHub</span>
            </a>
          </nav>
        </div>
      </header>

      <div className="wp-shell">
        <article className="wp-article">
          <header className="wp-header">
            <h1 className="wp-title">{loaderData.title}</h1>
            <p className="wp-deck">{loaderData.description}</p>
            <dl className="wp-spec">
              {site.author ? (
                <div>
                  <dt>Author</dt>
                  <dd>
                    <a href={site.author.url}>{site.author.name}</a>
                  </dd>
                </div>
              ) : null}
              <div>
                <dt>Published</dt>
                <dd>
                  <time dateTime="2026-12">December 2026</time>
                </dd>
              </div>
              <div>
                <dt>Supports</dt>
                <dd>Postgres 14–19</dd>
              </div>
              <div>
                <dt>License</dt>
                <dd>MIT</dd>
              </div>
              <div>
                <dt>Markdown</dt>
                <dd>
                  <a href={loaderData.markdown}>View source</a>
                </dd>
              </div>
            </dl>
          </header>

          <div className="wp-prose">
            {files.map((file, i) => (
              <file.default key={i} components={components} />
            ))}
          </div>

          <footer className="wp-foot">
            <span>Kyber — live queries for Postgres.</span>
            <a href="/docs">Read the docs →</a>
          </footer>
        </article>

        <aside className="wp-toc" aria-label="Table of contents">
          <p className="wp-toc-label">Contents</p>
          <ul className="wp-toc-list">
            {toc.map((item) => {
              const id = item.url.slice(1);
              return (
                <li key={item.url}>
                  <a
                    href={item.url}
                    data-depth={item.depth}
                    data-active={activeId === id ? 'true' : undefined}
                  >
                    {item.title}
                  </a>
                </li>
              );
            })}
          </ul>

          <div className="wp-toc-foot">
            <a className="wp-toc-repo" href={site.repo}>
              <GitHubIcon />
              <span>reylosql/kyber</span>
            </a>
          </div>
        </aside>
      </div>
    </div>
  );
}

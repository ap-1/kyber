import { loadPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import { use, useEffect, useState } from 'react';
import type { Route } from './+types/whitepaper';
import { Brand } from '@/components/brand';
import { getMDXComponents } from '@/components/mdx';
import site from '@/docs.config';
import '@/components/whitepaper.css';

export async function loader() {
  return pageLoader({ params: { slug: 'whitepaper' } });
}

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
  if (!loaderData) return [];
  return siteMeta(site, {
    title: `Whitepaper — ${site.name}`,
    description: loaderData.description,
    url: `${site.url}/whitepaper`,
    markdown: loaderData.markdown,
    image: loaderData.image,
    type: 'article',
  });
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

export default function Whitepaper({ loaderData }: Route.ComponentProps) {
  const files = use(loadPage(loaderData.path));
  const toc = files.flatMap((file) => file.toc).filter((item) => item.depth <= 2);
  const [activeId, setActiveId] = useState<string>(toc[0]?.url.slice(1) ?? '');

  useEffect(() => {
    const ids = toc.map((t) => t.url.slice(1)).filter(Boolean);
    if (ids.length === 0) return;

    const update = () => {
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
    h2: ({ id, children, ...rest }: React.ComponentProps<'h2'>) => (
      <h2 id={id} {...rest}>
        {id ? (
          <a className="wp-heading-link" href={`#${id}`}>
            {children}
            <span className="wp-heading-hash" aria-hidden="true">#</span>
          </a>
        ) : (
          children
        )}
      </h2>
    ),
    h3: ({ id, children, ...rest }: React.ComponentProps<'h3'>) => (
      <h3 id={id} {...rest}>
        {id ? (
          <a className="wp-heading-link" href={`#${id}`}>
            {children}
            <span className="wp-heading-hash" aria-hidden="true">#</span>
          </a>
        ) : (
          children
        )}
      </h3>
    ),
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
            <p className="wp-eyebrow">Technical Whitepaper · Kyber 0.1</p>
            <h1 className="wp-title">How Kyber makes any Postgres query live</h1>
            <p className="wp-deck">
              Inside the vanilla Postgres C extension that tracks runtime index ranges, decodes WAL in-process, and delivers typed row diffs.
            </p>
            <div className="wp-meta">
              <span>Postgres 14–19</span>
              <span>·</span>
              <span>C Extension &amp; Logical Decoding</span>
              <span>·</span>
              <span>MIT License</span>
              <a href={loaderData.markdown}>View Markdown</a>
            </div>
          </header>

          <div className="wp-prose">
            {files.map((file, i) => (
              <file.default key={i} components={components} />
            ))}
          </div>

          <footer className="wp-foot">
            <span>Kyber — Live queries for vanilla Postgres.</span>
            <div className="wp-foot-links">
              <a href="/docs">Read the documentation →</a>
              <a href={site.repo}>reylosql/kyber</a>
            </div>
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
            <svg className="wp-star-note" viewBox="0 0 170 78" fill="none" aria-hidden="true">
              <text x="58" y="56" transform="rotate(-4 58 56)">
                Leave a star!
              </text>
              <path d="M 50 51 C 28 54, 18 32, 18 6" />
              <path d="M 11 16 L 18 6 L 25 17" />
            </svg>
          </div>
        </aside>
      </div>
    </div>
  );
}

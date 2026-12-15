import { CopyAgentPrompt } from 'docs-kit/components';
import { DocsPage } from 'docs-kit/page';
import { pageLoader } from 'docs-kit/page.server';
import { siteMeta } from 'docs-kit/site';
import { useEffect, useState } from 'react';
import type { Route } from './+types/docs';
import { Brand } from '@/components/brand';
import { getMDXComponents } from '@/components/mdx';
import { useSectionParam } from '@/components/use-section-param';
import site from '@/docs.config';
import { pageOgImage } from '@/lib/og-url.server';

// Keep the right table of contents inside one 900px viewport: every top-level section shows, plus
// the key subheadings under Setup and Live queries; the rest stay on the page with their anchors.
const FOLD = ['#identities-and-rls', '#read-replicas', '#fan-out', '#ephemeral-state', '#recipes', '#driver', '#protocol', '#how-it-works', '#production', '#alternatives', '#faq'];

export async function loader() {
  const [data, image] = await Promise.all([
    pageLoader({ params: { slug: '' } }),
    pageOgImage('/og/docs.png', 'app/routes/og-docs.tsx'),
  ]);
  return { ...data, image };
}

export function meta({ loaderData }: Route.MetaArgs): Route.MetaDescriptors {
  if (!loaderData) return [];
  const benchmarks = loaderData.slug === 'benchmarks';
  return siteMeta(
    { ...site, ogAlt: benchmarks ? 'Kyber: Benchmarks' : 'Kyber: Documentation' },
    {
      title: `${benchmarks ? 'Benchmarks' : 'Docs'} — ${site.name}`,
      description: loaderData.description,
      url: `${site.url}/${loaderData.slug || 'docs'}`,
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
    const sync = () => setDark(document.documentElement.classList.contains('dark'));
    sync();
    const obs = new MutationObserver(sync);
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ['class'] });
    return () => obs.disconnect();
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
      className="kd-docs-theme-btn"
      onClick={toggle}
      aria-label={dark ? 'Switch to light theme' : 'Switch to dark theme'}
    >
      {dark ? (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <circle cx="12" cy="12" r="4" />
          <path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l1.41 1.41" />
        </svg>
      ) : (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z" />
        </svg>
      )}
    </button>
  );
}

export default function Docs({ loaderData }: Route.ComponentProps) {
  useSectionParam();
  const benchmarks = loaderData.slug === 'benchmarks';
  return (
    <div className="kd-docs-single" data-page={loaderData.slug || 'docs'}>
      <header className="kd-docs-nav">
        <div className="kd-docs-nav-inner">
          <Brand />
          <nav className="kd-docs-nav-links" aria-label="Main">
            <a href="/docs" aria-current={benchmarks ? undefined : 'page'}>
              Docs
            </a>
            <a href="/whitepaper">Whitepaper</a>
            <ThemeToggle />
            <a className="kd-docs-gh-link" href={site.repo} aria-label="Kyber on GitHub">
              <GitHubIcon />
              <span>GitHub</span>
            </a>
          </nav>
        </div>
      </header>
      <DocsPage
        data={loaderData}
        brand={<Brand />}
        title={benchmarks ? loaderData.title : 'Documentation'}
        titleAside={benchmarks ? undefined : <CopyAgentPrompt />}
        components={getMDXComponents()}
        fold={benchmarks ? undefined : FOLD}
      />
    </div>
  );
}

'use client';

import { useEffect, useState } from 'react';
import Link from 'fumadocs-core/link';
import { Wordmark } from '@/components/wordmark';
import site from '@/docs.config';

function GitHubIcon() {
  return (
    <svg viewBox="0 0 24 24" width="14" height="14" fill="currentColor" aria-hidden="true">
      <path d="M12 0C5.37 0 0 5.37 0 12c0 5.31 3.435 9.795 8.205 11.385.6.105.825-.255.825-.57 0-.285-.015-1.23-.015-2.235-3.015.555-3.795-.735-4.035-1.41-.135-.345-.72-1.41-1.23-1.695-.42-.225-1.02-.78-.015-.795.945-.015 1.62.87 1.845 1.23 1.08 1.815 2.805 1.305 3.495.99.105-.78.42-1.305.765-1.605-2.67-.3-5.46-1.335-5.46-5.925 0-1.305.465-2.385 1.23-3.225-.12-.3-.54-1.53.12-3.18 0 0 1.005-.315 3.3 1.23.96-.27 1.98-.405 3-.405s2.04.135 3 .405c2.295-1.56 3.3-1.23 3.3-1.23.66 1.65.24 2.88.12 3.18.765.84 1.23 1.905 1.23 3.225 0 4.605-2.805 5.625-5.475 5.925.435.375.81 1.095.81 2.22 0 1.605-.015 2.895-.015 3.3 0 .315.225.69.825.57A12.02 12.02 0 0 0 24 12c0-6.63-5.37-12-12-12z" />
    </svg>
  );
}

function StarIcon() {
  return (
    <svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="m12 2.75 2.82 5.72 6.31.92-4.57 4.45 1.08 6.29L12 17.16l-5.64 2.97 1.08-6.29-4.57-4.45 6.31-.92Z" />
    </svg>
  );
}

function ThemeToggle() {
  const [dark, setDark] = useState(true);

  useEffect(() => {
    const sync = () => setDark(document.documentElement.classList.contains('dark'));
    sync();
    const observer = new MutationObserver(sync);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['class'] });
    return () => observer.disconnect();
  }, []);

  function toggle() {
    const next = !document.documentElement.classList.contains('dark');
    document.documentElement.classList.toggle('dark', next);
    document.documentElement.classList.toggle('light', !next);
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
      className="kyber-docs-theme"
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

/**
 * Blueprint Rails desktop top navigation bar for /docs, matching kybersql.com's homepage and
 * whitepaper chrome: glowing purple Kyber wordmark on the left, right-aligned cross-site links,
 * theme toggle, and GitHub Star pill on the right. Search stays in the left sidebar.
 * Hidden below 64rem so narrow viewports keep docs-kit's mobile TopRow + PageListMenu drawer.
 */
export function DocsTopbar({ href }: { href: string }) {
  const isCompare = href === '/docs/compare' || href.startsWith('/docs/compare/');
  const isDocs = !isCompare;

  return (
    <header className="kyber-docs-topbar">
      <div className="kyber-docs-topbar-inner">
        <a href="/" className="kyber-brand" aria-label="Kyber home">
          <Wordmark className="kyber-brand-wordmark" />
        </a>
        <div className="kyber-docs-topbar-right">
          <nav className="kyber-docs-topnav" aria-label="Primary">
            <Link href="/docs" aria-current={isDocs ? 'page' : undefined}>
              Docs
            </Link>
            <a href="/whitepaper">Whitepaper</a>
            <a href="/#demo">Live demo</a>
            <Link href="/docs/compare" aria-current={isCompare ? 'page' : undefined}>
              Compare
            </Link>
          </nav>
          <div className="kyber-docs-topbar-actions">
            <ThemeToggle />
            <a href={site.repo} rel="noreferrer noopener" target="_blank" className="kyber-docs-star">
              <GitHubIcon />
              <StarIcon />
              <span>Star</span>
            </a>
          </div>
        </div>
      </div>
    </header>
  );
}

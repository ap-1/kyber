'use client';

import { useEffect, useState } from 'react';
import site from '@/docs.config';

const STORAGE_KEY = 'kyber:gh-stars:v1';
const STORAGE_TTL_MS = 15 * 60 * 1000;

const VARIADIC_SQUARES: readonly { x: number; y: number; fill: string }[] = [
  { x: 93.95, y: 93.95, fill: '#65adff' },
  { x: 141.09, y: 93.95, fill: '#c88ef1' },
  { x: 329.66, y: 93.95, fill: '#00c89c' },
  { x: 376.8, y: 93.95, fill: '#00bdf1' },
  { x: 93.95, y: 141.09, fill: '#65adff' },
  { x: 141.09, y: 141.09, fill: '#c88ef1' },
  { x: 329.66, y: 141.09, fill: '#00c89c' },
  { x: 376.8, y: 141.09, fill: '#00bdf1' },
  { x: 93.95, y: 188.23, fill: '#65adff' },
  { x: 141.09, y: 188.23, fill: '#c88ef1' },
  { x: 329.66, y: 188.23, fill: '#00c89c' },
  { x: 376.8, y: 188.23, fill: '#00bdf1' },
  { x: 93.95, y: 235.38, fill: '#65adff' },
  { x: 141.09, y: 235.38, fill: '#c88ef1' },
  { x: 282.52, y: 235.38, fill: '#a8b532' },
  { x: 329.66, y: 235.38, fill: '#00c89c' },
  { x: 93.95, y: 282.52, fill: '#65adff' },
  { x: 141.09, y: 282.52, fill: '#c88ef1' },
  { x: 235.38, y: 282.52, fill: '#ee9138' },
  { x: 282.52, y: 282.52, fill: '#a8b532' },
  { x: 93.95, y: 329.66, fill: '#65adff' },
  { x: 141.09, y: 329.66, fill: '#c88ef1' },
  { x: 188.23, y: 329.66, fill: '#f77f9e' },
  { x: 235.38, y: 329.66, fill: '#ee9138' },
  { x: 93.95, y: 376.8, fill: '#65adff' },
  { x: 141.09, y: 376.8, fill: '#c88ef1' },
  { x: 188.23, y: 376.8, fill: '#f77f9e' },
];

function formatStars(count: number): string {
  if (count >= 1000) {
    return `${(count / 1000).toFixed(1).replace(/\.0$/, '')}k`;
  }
  return String(count);
}

function VariadicMark() {
  return (
    <svg viewBox="80 80 352 352" width="14" height="14" aria-hidden="true">
      {VARIADIC_SQUARES.map((s) => (
        <rect key={`${s.x}-${s.y}`} x={s.x} y={s.y} width={41.25} height={41.25} rx={8.66} fill={s.fill} />
      ))}
    </svg>
  );
}

function GitHubIcon() {
  return (
    <svg viewBox="0 0 24 24" width="14" height="14" fill="currentColor" aria-hidden="true">
      <path d="M12 0C5.37 0 0 5.37 0 12c0 5.31 3.435 9.795 8.205 11.385.6.105.825-.255.825-.57 0-.285-.015-1.23-.015-2.235-3.015.555-3.795-.735-4.035-1.41-.135-.345-.72-1.41-1.23-1.695-.42-.225-1.02-.78-.015-.795.945-.015 1.62.87 1.845 1.23 1.08 1.815 2.805 1.305 3.495.99.105-.78.42-1.305.765-1.605-2.67-.3-5.46-1.335-5.46-5.925 0-1.305.465-2.385 1.23-3.225-.12-.3-.54-1.53.12-3.18 0 0 1.005-.315 3.3 1.23.96-.27 1.98-.405 3-.405s2.04.135 3 .405c2.295-1.56 3.3-1.23 3.3-1.23.66 1.65.24 2.88.12 3.18.765.84 1.23 1.905 1.23 3.225 0 4.605-2.805 5.625-5.475 5.925.435.375.81 1.095.81 2.22 0 1.605-.015 2.895-.015 3.3 0 .315.225.69.825.57A12.02 12.02 0 0 0 24 12c0-6.63-5.37-12-12-12z" />
    </svg>
  );
}

function StarIcon() {
  return (
    <svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="m12 2.75 2.82 5.72 6.31.92-4.57 4.45 1.08 6.29L12 17.16l-5.64 2.97 1.08-6.29-4.57-4.45 6.31-.92Z" />
    </svg>
  );
}

/**
 * Single-row minimal docs footer (Option B): legal & Variadic attribution on the left,
 * per-page GitHub edit link and split Star + live count pill on the right.
 */
export function DocsFooter({ path, initialStars }: { path: string; initialStars: string | null }) {
  const [stars, setStars] = useState<string | null>(initialStars);

  useEffect(() => {
    let cancelled = false;
    try {
      const raw = sessionStorage.getItem(STORAGE_KEY);
      if (raw) {
        const parsed = JSON.parse(raw) as { value?: string; at?: number };
        if (parsed.value && typeof parsed.at === 'number' && Date.now() - parsed.at < STORAGE_TTL_MS) {
          setStars(parsed.value);
          return;
        }
      }
    } catch {
      // ignore storage errors
    }

    fetch('https://api.github.com/repos/reylosql/kyber', { headers: { Accept: 'application/vnd.github+json' } })
      .then((res) => (res.ok ? res.json() : null))
      .then((data: { stargazers_count?: unknown } | null) => {
        if (cancelled || !data || typeof data.stargazers_count !== 'number') return;
        const formatted = formatStars(data.stargazers_count);
        setStars(formatted);
        try {
          sessionStorage.setItem(STORAGE_KEY, JSON.stringify({ value: formatted, at: Date.now() }));
        } catch {
          // ignore storage errors
        }
      })
      .catch(() => {
        // Keep server-rendered count if rate-limited or offline
      });

    return () => {
      cancelled = true;
    };
  }, []);

  const editUrl = `${site.repo}/blob/main/site/content/docs/${path}`;

  return (
    <div className="kyber-footer-row">
      <div className="kyber-footer-legal">
        <span>© 2026 Pullfrog, Inc.</span>
        <span aria-hidden="true">·</span>
        <span>MIT</span>
        <span aria-hidden="true">·</span>
        <a className="kyber-footer-variadic" href="https://variadic.sh" rel="noreferrer noopener" target="_blank">
          <VariadicMark />
          <span>Variadic</span>
        </a>
      </div>
      <div className="kyber-footer-right">
        <a className="kyber-footer-edit" href={editUrl} rel="noreferrer noopener" target="_blank">
          Edit page
          <span aria-hidden="true" className="dk-pages-out">
            ↗
          </span>
        </a>
        <a className="kyber-gh-split" href={site.repo} rel="noreferrer noopener" target="_blank">
          <span className="kyber-gh-split-left">
            <GitHubIcon />
            <StarIcon />
            <span>Star</span>
          </span>
          {stars ? <span className="kyber-gh-split-count">{stars}</span> : null}
        </a>
      </div>
    </div>
  );
}

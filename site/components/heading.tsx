'use client';

import { useState, type ComponentPropsWithoutRef } from 'react';

type Props = ComponentPropsWithoutRef<'h2'> & { as: 'h2' | 'h3' | 'h4'; 'data-section'?: string };

const ICON = {
  viewBox: '0 0 24 24',
  width: 16,
  height: 16,
  fill: 'none',
  stroke: 'currentColor',
  strokeWidth: 2,
  strokeLinecap: 'round',
  strokeLinejoin: 'round',
  'aria-hidden': true,
} as const;

const linkIcon = (
  <svg {...ICON}>
    <path d="M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71" />
    <path d="M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71" />
  </svg>
);

const checkIcon = (
  <svg {...ICON}>
    <path d="M20 6 9 17l-5-5" />
  </svg>
);

const copyIcon = (
  <svg {...ICON}>
    <rect width="14" height="14" x="8" y="8" rx="2" />
    <path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2" />
  </svg>
);

export function sectionLinkUrl(id: string): string {
  const url = new URL(window.location.href);
  url.searchParams.set('section', id);
  url.hash = id;
  history.replaceState(null, '', url);
  return url.href;
}

/**
 * Section heading matching Darjeeling's `?section=<id>#<id>` convention. Clicking either the link
 * icon or the heading text sets `?section=<id>#<id>` in the address bar and copies the shareable
 * URL (whose server-rendered social card previews this specific section).
 */
export function Heading({ as: As, id, children, className, 'data-section': section, ...props }: Props) {
  const [linkCopied, setLinkCopied] = useState(false);
  const [mdCopied, setMdCopied] = useState(false);

  if (!id) {
    return (
      <As className={className} {...props}>
        {children}
      </As>
    );
  }

  const copyLink = () => {
    const href = sectionLinkUrl(id);
    void navigator.clipboard
      ?.writeText(href)
      .then(() => {
        setLinkCopied(true);
        setTimeout(() => setLinkCopied(false), 1500);
      })
      .catch(() => {});
  };

  const onHeadingClick = () => {
    const sel = window.getSelection()?.toString();
    if (sel && sel.length > 0) return;
    copyLink();
  };

  const copyMarkdown = () => {
    if (!section) return;
    void navigator.clipboard
      ?.writeText(section)
      .then(() => {
        setMdCopied(true);
        setTimeout(() => setMdCopied(false), 1500);
      })
      .catch(() => {});
  };

  return (
    <As id={id} className={['dk-heading', className].filter(Boolean).join(' ')} {...props}>
      <button
        type="button"
        className="dk-anchor not-prose"
        aria-label="Copy a link to this section"
        title="Copy a link to this section"
        onClick={copyLink}
      >
        {linkCopied ? checkIcon : linkIcon}
      </button>
      <span className="dk-heading-text" style={{ cursor: 'pointer' }} onClick={onHeadingClick}>
        {children}
      </span>
      {section && (
        <button
          type="button"
          className="dk-copy-section not-prose"
          aria-label="Copy this section as Markdown"
          title="Copy this section as Markdown"
          onClick={copyMarkdown}
        >
          {mdCopied ? checkIcon : copyIcon}
        </button>
      )}
    </As>
  );
}

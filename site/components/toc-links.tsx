import { useEffect, useState } from 'react';
import { createPortal } from 'react-dom';
import { DOC_LINKS } from '@/lib/docs-pages';

/**
 * Renders the external/docs-adjacent Links block inside the right-hand TOC column (`#nd-toc`),
 * right above `.dk-toc-star`, on desktop viewports (`>= 73.5rem`) where `#nd-toc` is visible.
 * Watches `#nd-toc` across client-side Suspense transitions so the block always attaches after
 * async MDX chunks mount. On narrower screens where `#nd-toc` is hidden, CSS keeps the same links
 * visible in the left sidebar / mobile page sheet.
 */
export function TocLinks({ href }: { href: string }) {
  const [host, setHost] = useState<HTMLElement | null>(null);

  useEffect(() => {
    let container: HTMLElement | null = null;

    const attach = () => {
      const toc = document.getElementById('nd-toc');
      if (!toc) return;
      if (container && container.parentElement === toc) return;
      container?.remove();
      container = document.createElement('div');
      container.className = 'kyber-toc-links';
      const star = toc.querySelector(':scope > .dk-toc-star');
      if (star) toc.insertBefore(container, star);
      else toc.appendChild(container);
      setHost(container);
    };

    attach();
    const observer = new MutationObserver(attach);
    observer.observe(document.body, { childList: true, subtree: true });

    return () => {
      observer.disconnect();
      container?.remove();
      setHost(null);
    };
  }, [href]);

  if (!host) return null;

  return createPortal(
    <>
      <div className="dk-pages-label">Links</div>
      {DOC_LINKS.map((link) => {
        const external = link.href.startsWith('http');
        return (
          <a
            key={link.href}
            href={link.href}
            className="kyber-toc-link"
            {...(external ? { rel: 'noreferrer noopener', target: '_blank' } : {})}
          >
            {link.title}
            <span aria-hidden className="dk-pages-out">
              ↗
            </span>
          </a>
        );
      })}
    </>,
    host,
  );
}

'use client';

import { useEffect } from 'react';
import { sectionLinkUrl } from './heading';

const CHECK_PATH = '<path d="M20 6 9 17l-5-5" />';

/**
 * Scrolls to `?section=<id>` on load (even when `#<id>` is absent, e.g. from social links), opens
 * matching FAQ accordions, and upgrades accordion Copy Link buttons to set `?section=<id>#<id>`.
 */
export function useSectionParam() {
  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    const section = params.get('section');
    if (section) {
      const target = document.getElementById(section);
      if (target) {
        if (target.hasAttribute('data-accordion-value')) {
          const trigger = target.querySelector<HTMLButtonElement>('button[aria-expanded="false"]');
          if (trigger) trigger.click();
        }
        if (!window.location.hash) {
          requestAnimationFrame(() => target.scrollIntoView({ behavior: 'auto', block: 'start' }));
        }
      }
    }

    // Intercept docs-kit Accordion Copy Link buttons so they write `?section=<id>#<id>` and handle
    // denied clipboard writes without unhandled rejections.
    const onAccordionCopy = (event: MouseEvent) => {
      const btn = (event.target as HTMLElement | null)?.closest<HTMLButtonElement>(
        '.dk-accordions button[aria-label="Copy Link"]',
      );
      if (!btn) return;
      const header = btn.closest<HTMLElement>('[id][data-accordion-value]');
      const id = header?.id;
      if (!id) return;
      event.preventDefault();
      event.stopPropagation();
      const href = sectionLinkUrl(id);
      const svg = btn.querySelector('svg');
      const prevHtml = svg?.innerHTML;
      void navigator.clipboard
        ?.writeText(href)
        .then(() => {
          if (!svg || !prevHtml) return;
          svg.innerHTML = CHECK_PATH;
          setTimeout(() => {
            if (svg.innerHTML === CHECK_PATH) svg.innerHTML = prevHtml;
          }, 1500);
        })
        .catch(() => {});
    };

    document.addEventListener('click', onAccordionCopy, true);
    return () => document.removeEventListener('click', onAccordionCopy, true);
  }, []);
}

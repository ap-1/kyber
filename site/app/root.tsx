import './global.css';
import { DocsErrorBoundary } from 'docs-kit/components';
import { DocsDocument } from 'docs-kit/document';
import type { ReactNode } from 'react';
import { Outlet } from 'react-router';
import type { Route } from './+types/root';
import caveatLatin from '../assets/fonts/caveat-latin.woff2?url';
import geistLatin from '../assets/fonts/geist-latin.woff2?url';
import geistMonoLatin from '../assets/fonts/geist-mono-latin.woff2?url';
import orbitron from '../assets/fonts/orbitron.woff2?url';
import fontsCss from './fonts.css?url';

export const links: Route.LinksFunction = () => [
  { rel: 'stylesheet', href: fontsCss },
  ...[geistLatin, geistMonoLatin, caveatLatin, orbitron].map((href) => ({
    rel: 'preload',
    href,
    as: 'font',
    type: 'font/woff2',
    crossOrigin: 'anonymous' as const,
  })),
  { rel: 'apple-touch-icon', href: '/apple-icon.png', sizes: '180x180', type: 'image/png' },
  { rel: 'author', href: 'https://github.com/colinhacks' },
];

// Follows browser tab theme in Chrome, Firefox, and Safari (WebKit ignores SVG media queries).
const themeIcons = `try {
  const dark = matchMedia('(prefers-color-scheme: dark)');
  const icon = (sizes, type) => {
    const link = document.createElement('link');
    link.rel = 'icon';
    link.sizes = sizes;
    if (type) link.type = type;
    document.head.appendChild(link);
    return link;
  };
  const ico = icon('48x48');
  const svg = icon('any', 'image/svg+xml');
  const apply = () => {
    ico.href = dark.matches ? '/favicon-dark.ico' : '/favicon.ico';
    svg.href = dark.matches ? '/icon-dark.svg' : '/icon-light.svg';
  };
  apply();
  dark.addEventListener('change', apply);
} catch {}`;

const staticIcons =
  '<link rel="icon" href="/favicon.ico" sizes="48x48"><link rel="icon" href="/icon.svg" type="image/svg+xml" sizes="any">';

export function Layout({ children }: { children: ReactNode }) {
  return (
    <DocsDocument
      head={
        <>
          <script dangerouslySetInnerHTML={{ __html: themeIcons }} />
          <noscript dangerouslySetInnerHTML={{ __html: staticIcons }} />
        </>
      }
    >
      {children}
    </DocsDocument>
  );
}

export default function App() {
  return <Outlet />;
}

export function ErrorBoundary({ error }: Route.ErrorBoundaryProps) {
  return <DocsErrorBoundary error={error} />;
}

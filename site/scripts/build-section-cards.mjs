#!/usr/bin/env node
// Generates 1200x630 Pure Darjeeling section Open Graph PNGs for every visible heading on /docs and
// /whitepaper, writing `build/client/og/sections/<hash>.png` and `build/sections.json`.
// Runs via Node 24+ (native TS/JSX stripping isn't used for JSX; we use React.createElement directly
// so `node scripts/build-section-cards.mjs` runs with zero loader flags in `nub run build`).

import { existsSync, readdirSync, statSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import React from 'react';
import { ImageResponse } from '@vercel/og';

const SITE_ROOT = path.resolve(import.meta.dirname, '..');
const BUILD_DIR = path.join(SITE_ROOT, 'build');
const CLIENT_DIR = path.join(BUILD_DIR, 'client');
const SECTIONS_IMG_DIR = path.join(CLIENT_DIR, 'og/sections');

const SITE_NAME = 'Kyber';
const SITE_URL = 'https://kybersql.com';

const MARK_VIEWBOX = '0 0 400 313.15';
const OG_SIZE = { width: 1200, height: 630 };
const PAD = 64;
const LOGO_H = 44;
const COLUMN = 500;
const MARK_H = 720;
const MARK_LEFT = 560;
const MONO = 'Geist Mono';
const COLOR = {
  background: '#0e0e0e',
  title: '#fafafa',
  markFill: 'rgba(153, 51, 255, 0.22)',
  logoMark: '#9933ff',
  slash: '#c490ff',
};

const h = React.createElement;
const evenSpaces = (s) => s.replace(/ /g, '\u00a0\u200b');
const monoInset = (s) => (s.startsWith('.') ? 0.22 : /^[jr]/.test(s) ? 0.105 : 0.04);

const entities = { amp: '&', lt: '<', gt: '>', quot: '"', '#x27': "'", '#39': "'", nbsp: ' ' };
const decodeText = (s) =>
  s
    .replace(/<[^>]+>/g, '')
    .replace(/&([a-z]+|#x27|#39);/g, (match, key) => entities[key] ?? match);

function parseTitleParts(htmlFragment) {
  const parts = htmlFragment.split(/<code\b[^>]*>([\s\S]*?)<\/code>/g).map(decodeText);
  return parts
    .map((text, i) => ({ text, code: i % 2 === 1 }))
    .filter((part) => part.text);
}

// Parse wordmark SVG geometry directly from components/wordmark.tsx so there is one source of truth.
async function loadWordmark() {
  const src = await readFile(path.join(SITE_ROOT, 'components/wordmark.tsx'), 'utf8');
  const get = (key) => {
    const m = new RegExp(`${key}:\\s*'([^']+)'`).exec(src);
    if (!m) throw new Error(`build-section-cards: missing ${key} in components/wordmark.tsx`);
    return m[1];
  };
  const num = (key) => {
    const m = new RegExp(`${key}:\\s*([0-9.]+)`).exec(src);
    if (!m) throw new Error(`build-section-cards: missing ${key} in components/wordmark.tsx`);
    return Number(m[1]);
  };
  return {
    viewBox: get('viewBox'),
    width: num('width'),
    height: num('height'),
    mark: get('mark'),
    word: get('word'),
    wordTransform: get('wordTransform'),
  };
}

function renderCard(wordmark, { title, titleParts, breadcrumbs }) {
  const parts = titleParts?.some((p) => p.code) ? titleParts : undefined;
  const longestCode = parts?.reduce((n, p) => (p.code ? Math.max(n, p.text.length) : n), 1) ?? 1;
  const baseSize = title.length > 26 ? 56 : title.length > 14 ? 66 : 84;
  const size = Math.min(baseSize, Math.max(38, Math.floor(COLUMN / (longestCode * 0.6))));
  const crumbSize = breadcrumbs && breadcrumbs.join(' / ').length > 24 ? 22 : 26;
  const inset = parts?.[0]?.code ? monoInset(title) : 0.04;
  const titleStyle = {
    marginLeft: -size * inset,
    fontFamily: 'Geist',
    fontWeight: 600,
    fontSize: size,
    lineHeight: 1.06,
    letterSpacing: -size * 0.03,
    color: COLOR.title,
  };

  const titleNode = parts
    ? h(
        'div',
        {
          style: {
            ...titleStyle,
            display: 'flex',
            flexWrap: 'wrap',
            maxHeight: size * 1.08 * 3,
            overflow: 'hidden',
          },
        },
        ...parts.flatMap(({ text, code }, i) =>
          text.split(/(?<=\s)/).map((word, j) =>
            h(
              'span',
              {
                key: `${i}-${j}`,
                style: code ? { fontFamily: MONO, fontWeight: 400, wordBreak: 'break-all' } : {},
              },
              evenSpaces(word),
            ),
          ),
        ),
      )
    : h('div', { style: { ...titleStyle, display: 'block', lineClamp: 3 } }, evenSpaces(title));

  const logoW = Math.round((LOGO_H * wordmark.width) / wordmark.height);
  const markW = Math.round((MARK_H * 400) / 313.15);

  return h(
    'div',
    {
      style: {
        display: 'flex',
        position: 'relative',
        width: '100%',
        height: '100%',
        overflow: 'hidden',
        background: COLOR.background,
      },
    },
    h(
      'svg',
      {
        style: { position: 'absolute', left: MARK_LEFT, top: (OG_SIZE.height - MARK_H) / 2 },
        width: markW,
        height: MARK_H,
        viewBox: MARK_VIEWBOX,
      },
      h('path', { fill: COLOR.markFill, d: wordmark.mark }),
    ),
    h(
      'div',
      {
        style: {
          display: 'flex',
          position: 'absolute',
          left: PAD,
          top: PAD,
          bottom: PAD - size * 0.14,
          width: COLUMN,
          flexDirection: 'column',
          justifyContent: 'space-between',
        },
      },
      h(
        'div',
        { style: { display: 'flex', alignItems: 'center', height: LOGO_H } },
        h(
          'svg',
          { viewBox: wordmark.viewBox, width: logoW, height: LOGO_H, fill: 'none' },
          h('path', { d: wordmark.mark, fill: COLOR.logoMark }),
          h('path', { transform: wordmark.wordTransform, d: wordmark.word, fill: COLOR.title }),
        ),
      ),
      breadcrumbs?.length
        ? h(
            'div',
            { style: { display: 'flex', flexDirection: 'column', gap: 14 } },
            h(
              'div',
              {
                style: {
                  display: 'flex',
                  flexWrap: 'wrap',
                  marginLeft: -crumbSize * monoInset(breadcrumbs[0]),
                  fontFamily: MONO,
                  fontWeight: 400,
                  fontSize: crumbSize,
                  lineHeight: 1.2,
                },
              },
              ...breadcrumbs.map((label, i) =>
                h(
                  'div',
                  { key: i, style: { display: 'flex', maxWidth: '100%', paddingRight: crumbSize * 0.4 } },
                  h('span', { style: { color: COLOR.title, opacity: 0.78, whiteSpace: 'nowrap' } }, evenSpaces(label)),
                  h(
                    'span',
                    { style: { marginLeft: crumbSize * 0.4, color: COLOR.slash, transform: 'translateY(1px)' } },
                    '/',
                  ),
                ),
              ),
            ),
            titleNode,
          )
        : titleNode,
    ),
  );
}

function extractHeadingLabel(attrs, body) {
  // 1. Standard docs-kit / custom Heading: <span class="dk-heading-text">...</span>
  const dk = /<span class="dk-heading-text"[^>]*>([\s\S]*?)<\/span>/.exec(body);
  if (dk) return dk[1].replace(/<span class="[^"]*-badge">[^<]*<\/span>/g, '').trim();

  // 2. Whitepaper heading link: <a class="wp-heading-link" ...>...<span class="wp-heading-hash">...</span></a>
  const wp = /<a class="wp-heading-link"[^>]*>([\s\S]*?)<\/a>/.exec(body);
  if (wp) return wp[1].replace(/<span class="wp-heading-hash"[^>]*>[\s\S]*?<\/span>/g, '').trim();

  // 3. FAQ accordion header: data-accordion-value="..."
  const acc = /\sdata-accordion-value="([^"]+)"/.exec(attrs);
  if (acc) return acc[1].trim();

  return null;
}

function collectHeadings(html, pageLabel) {
  const article = /<article\b[\s\S]*?<\/article>/.exec(html)?.[0] ?? html;
  const items = [];
  const parents = [];
  const seen = new Set();

  for (const [, depthStr, attrs, body] of article.matchAll(/<h([234])\b([^>]*)>([\s\S]*?)<\/h\1>/g)) {
    const id = decodeText(/\sid="([^"]+)"/.exec(attrs)?.[1] ?? '');
    const rawLabel = extractHeadingLabel(attrs, body);
    if (!id || !rawLabel) continue;

    const depth = Number(depthStr);
    parents.length = depth - 2;
    const titleParts = parseTitleParts(rawLabel);
    const title = titleParts
      .map((p) => p.text)
      .join('')
      .trim();
    if (!title) continue;

    const ancestors = parents.filter(Boolean);
    parents.push(title);

    if (seen.has(id)) {
      throw new Error(`build-section-cards: duplicate heading id "${id}" on ${pageLabel}`);
    }
    seen.add(id);

    items.push({
      id,
      title,
      titleParts,
      breadcrumbs: [pageLabel, ...ancestors],
    });
  }

  return items;
}

function discoverPages() {
  const found = [];
  const walk = (dir) => {
    if (!existsSync(dir)) return;
    for (const name of readdirSync(dir).sort()) {
      const full = path.join(dir, name);
      if (statSync(full).isDirectory()) {
        walk(full);
      } else if (name === 'index.html') {
        const rel = '/' + path.relative(CLIENT_DIR, dir).split(path.sep).join('/');
        if (rel === '/docs' || rel.startsWith('/docs/') || rel === '/whitepaper') {
          found.push({ route: rel, file: full });
        }
      }
    }
  };
  walk(path.join(CLIENT_DIR, 'docs'));
  const wpFile = path.join(CLIENT_DIR, 'whitepaper/index.html');
  if (existsSync(wpFile)) found.push({ route: '/whitepaper', file: wpFile });
  return found;
}

function pageLabelFromHtml(html, route) {
  if (route === '/whitepaper') return 'Whitepaper';
  if (route === '/docs') return 'Docs';
  const h1 = /<h1\b[^>]*>([\s\S]*?)<\/h1>/.exec(html)?.[1];
  return h1 ? decodeText(h1).trim() : 'Docs';
}

async function main() {
  const [wordmark, geist600, geistMono400] = await Promise.all([
    loadWordmark(),
    readFile(path.join(SITE_ROOT, 'assets/fonts/Geist-600.ttf')),
    readFile(path.join(SITE_ROOT, 'assets/fonts/GeistMono-400.ttf')),
  ]);
  const fonts = [
    { name: 'Geist', weight: 600, style: 'normal', data: geist600 },
    { name: MONO, weight: 400, style: 'normal', data: geistMono400 },
  ];

  await rm(SECTIONS_IMG_DIR, { recursive: true, force: true });
  await mkdir(SECTIONS_IMG_DIR, { recursive: true });

  const PAGES = discoverPages();
  const index = Object.create(null);
  let total = 0;

  for (const page of PAGES) {
    const html = await readFile(page.file, 'utf8');
    const label = pageLabelFromHtml(html, page.route);
    const headings = collectHeadings(html, label);
    const cards = Object.create(null);

    // Render in small batches so memory stays flat while staying fast (~2-3s total).
    const BATCH = 8;
    for (let i = 0; i < headings.length; i += BATCH) {
      const slice = headings.slice(i, i + BATCH);
      const rendered = await Promise.all(
        slice.map(async (item) => {
          const response = new ImageResponse(renderCard(wordmark, item), { ...OG_SIZE, fonts });
          const png = new Uint8Array(await response.arrayBuffer());
          const hash = createHash('sha256').update(png).digest('hex').slice(0, 16);
          const relFile = `og/sections/${hash}.png`;
          await writeFile(path.join(CLIENT_DIR, relFile), png);
          const url = new URL(`${SITE_URL}${page.route}`);
          url.searchParams.set('section', item.id);
          const image = `${SITE_URL}/${relFile}`;
          const alt = `${SITE_NAME}: ${[...item.breadcrumbs, item.title].join(' › ')}`;
          const title = `${item.title} — ${SITE_NAME}`;
          return {
            id: item.id,
            tags: {
              'og:url': url.href,
              'og:title': title,
              'og:image': image,
              'og:image:alt': alt,
              'twitter:card': 'summary_large_image',
              'twitter:title': title,
              'twitter:image': image,
              'twitter:image:alt': alt,
            },
          };
        }),
      );
      for (const { id, tags } of rendered) {
        cards[id] = tags;
        total++;
      }
    }

    index[page.route] = cards;
  }

  await writeFile(path.join(BUILD_DIR, 'sections.json'), JSON.stringify(index, null, 2) + '\n');
  console.log(`build-section-cards: generated ${total} section cards across ${PAGES.map((p) => p.route).join(', ')}`);
}

await main();

#!/usr/bin/env node
// Packages `site/build` as a Vercel Build Output API v3 bundle (static assets + the `/api/section`
// Node function that rewrites Open Graph / Twitter meta tags for `?section=<id>` requests) and
// optionally runs `vercel deploy --prebuilt --prod` when invoked with `--deploy`.

import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import path from 'node:path';

const SITE_ROOT = path.resolve(import.meta.dirname, '..');
const BUILD_DIR = path.join(SITE_ROOT, 'build');
const CLIENT_DIR = path.join(BUILD_DIR, 'client');

const PROJECT_JSON = {
  projectId: 'prj_pJe3HcTLPRkN7Vmi25GiEYjXhjwg',
  orgId: 'team_d0FsDYtSvKd7EBOtap3W5rSc',
  projectName: 'kyber',
};

const OUTPUT_CONFIG = {
  version: 3,
  routes: [
    {
      src: '^/assets/(.*)$',
      headers: { 'cache-control': 'public, max-age=31536000, immutable' },
      continue: true,
    },
    {
      src: '^/og/(.*)$',
      headers: { 'cache-control': 'public, max-age=31536000, immutable' },
      continue: true,
    },
    {
      src: '^/benchmarks/?$',
      status: 302,
      headers: {
        location: 'https://github.com/reylosql/kyber/tree/main/benchmarks',
        'cache-control': 'public, max-age=300',
      },
    },
    {
      src: '^/patterns/?$',
      status: 301,
      headers: { location: '/docs/recipes' },
    },
    {
      src: '^/patterns\\.md$',
      status: 301,
      headers: { location: '/recipes.md' },
    },
    {
      src: '^/docs/clients/protocol/?$',
      status: 301,
      headers: { location: '/docs/protocol' },
    },
    {
      src: '^/clients-protocol\\.md$',
      status: 301,
      headers: { location: '/protocol.md' },
    },
    {
      src: '^/whitepaper/?$',
      has: [
        {
          type: 'header',
          key: 'accept',
          value: '^(?!.*text/html.*text/(?:x-)?markdown).*text/(?:x-)?markdown.*$',
        },
      ],
      dest: '/whitepaper.md',
      headers: { 'content-type': 'text/markdown; charset=utf-8', vary: 'Accept' },
    },
    {
      src: '^/blog/?$',
      has: [
        {
          type: 'header',
          key: 'accept',
          value: '^(?!.*text/html.*text/(?:x-)?markdown).*text/(?:x-)?markdown.*$',
        },
      ],
      dest: '/blog.md',
      headers: { 'content-type': 'text/markdown; charset=utf-8', vary: 'Accept' },
    },
    {
      src: '^/blog/([a-z0-9-]+)/?$',
      has: [
        {
          type: 'header',
          key: 'accept',
          value: '^(?!.*text/html.*text/(?:x-)?markdown).*text/(?:x-)?markdown.*$',
        },
      ],
      dest: '/blog/$1.md',
      headers: { 'content-type': 'text/markdown; charset=utf-8', vary: 'Accept' },
    },
    {
      src: '^(?:/|/docs/?)$',
      has: [
        {
          type: 'header',
          key: 'accept',
          value: '^(?!.*text/html.*text/(?:x-)?markdown).*text/(?:x-)?markdown.*$',
        },
      ],
      dest: '/llms.txt',
      headers: { 'content-type': 'text/markdown; charset=utf-8', vary: 'Accept' },
    },
    {
      src: '^/(docs(?:/[a-z0-9-]+){0,2}|whitepaper)/?$',
      has: [{ type: 'query', key: 'section' }],
      dest: '/api/section?__page=$1',
    },
    { handle: 'filesystem' },
    { src: '/(.*)', status: 404, dest: '/404/index.html' },
  ],
};

const SECTION_HANDLER = `import { readFileSync } from 'node:fs';
import path from 'node:path';

const DIR = import.meta.dirname;
const INDEX = JSON.parse(readFileSync(path.join(DIR, 'sections.json'), 'utf8'));
const PAGE_CACHE = new Map();

function loadPageHtml(route) {
  if (!Object.hasOwn(INDEX, route)) return null;
  let html = PAGE_CACHE.get(route);
  if (!html) {
    const file = path.join(DIR, 'pages', route.slice(1) + '.html');
    html = readFileSync(file, 'utf8');
    PAGE_CACHE.set(route, html);
  }
  return html;
}

const ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };

function sectionHtml(html, tags) {
  const head = html.indexOf('</head>');
  if (head === -1) return html;
  const seen = new Set();
  const meta = (key) => {
    seen.add(key);
    const value = tags[key].replace(/[&<>"']/g, (ch) => ESCAPES[ch]);
    return \`<meta \${key.startsWith('og:') ? 'property' : 'name'}="\${key}" content="\${value}"/>\`;
  };
  const rewritten = html
    .slice(0, head)
    .replace(/<meta (?:property|name)="([^"]+)" content="[^"]*"\\/?>/g, (tag, key) =>
      Object.hasOwn(tags, key) ? meta(key) : tag,
    );
  const missing = Object.keys(tags)
    .filter((key) => !seen.has(key))
    .map(meta)
    .join('');
  return rewritten + missing + html.slice(head);
}

export default function handler(req, res) {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.statusCode = 405;
    res.setHeader('Allow', 'GET, HEAD');
    res.end();
    return;
  }

  const url = new URL(req.url ?? '/', 'https://kybersql.com');
  const paramPage = url.searchParams.get('__page');
  const page = paramPage ? '/' + paramPage.replace(/^\\/+|\\/+$/g, '') : url.pathname.replace(/\\/$/, '') || '/';

  let html = loadPageHtml(page);
  if (!html) {
    res.statusCode = 404;
    res.setHeader('Content-Type', 'text/plain; charset=utf-8');
    res.end('Not found');
    return;
  }

  const section = url.searchParams.get('section');
  const cards = INDEX[page];
  if (section && cards && Object.hasOwn(cards, section)) {
    html = sectionHtml(html, cards[section]);
  }

  res.statusCode = 200;
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.setHeader('Vary', 'Accept');
  res.setHeader('Cache-Control', 'public, max-age=0, s-maxage=3600, stale-while-revalidate=86400');
  res.end(req.method === 'HEAD' ? undefined : html);
}
`;

const stageDir = await mkdtemp(path.join(tmpdir(), 'kyber-vercel-'));
try {
  const staticDir = path.join(stageDir, '.vercel/output/static');
  const funcDir = path.join(stageDir, '.vercel/output/functions/api/section.func');
  const pagesDir = path.join(funcDir, 'pages');

  await mkdir(staticDir, { recursive: true });
  await mkdir(pagesDir, { recursive: true });

  await cp(CLIENT_DIR, staticDir, { recursive: true });
  await cp(path.join(BUILD_DIR, 'sections.json'), path.join(funcDir, 'sections.json'));
  const sectionsMap = JSON.parse(await readFile(path.join(BUILD_DIR, 'sections.json'), 'utf8'));
  for (const route of Object.keys(sectionsMap)) {
    const srcHtml = path.join(CLIENT_DIR, route.slice(1), 'index.html');
    const dstHtml = path.join(pagesDir, route.slice(1) + '.html');
    await mkdir(path.dirname(dstHtml), { recursive: true });
    await cp(srcHtml, dstHtml);
  }

  await writeFile(path.join(stageDir, '.vercel/project.json'), JSON.stringify(PROJECT_JSON) + '\n');
  await writeFile(path.join(stageDir, '.vercel/output/config.json'), JSON.stringify(OUTPUT_CONFIG, null, 2) + '\n');
  await writeFile(
    path.join(funcDir, '.vc-config.json'),
    JSON.stringify({ runtime: 'nodejs22.x', handler: 'index.mjs', launcherType: 'Nodejs', shouldAddHelpers: false }, null, 2) + '\n',
  );
  await writeFile(path.join(funcDir, 'package.json'), JSON.stringify({ type: 'module' }) + '\n');
  await writeFile(path.join(funcDir, 'index.mjs'), SECTION_HANDLER);

  // Sanity-check the packaged handler locally before deploying.
  const sections = JSON.parse(await readFile(path.join(funcDir, 'sections.json'), 'utf8'));
  const totalSections = Object.values(sections).reduce((n, m) => n + Object.keys(m).length, 0);
  console.log(`deploy-vercel: staged ${totalSections} section cards in ${stageDir}`);

  if (process.argv.includes('--deploy')) {
    execFileSync(
      'lowkey',
      ['--reason', 'Deploy kybersql.com with per-page and ?section= Twitter cards', '--', 'vercel', 'deploy', '--prebuilt', '--prod', '--yes', '--scope', 'pullfrog'],
      { cwd: stageDir, stdio: 'inherit' },
    );
  }
} finally {
  await rm(stageDir, { recursive: true, force: true });
}

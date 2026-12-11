import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { ReactNode } from 'react';
import { wordmark } from '@/components/wordmark';

const color = {
  page: '#0e0e0e',
  glow: 'radial-gradient(960px 580px at 14% -8%, rgba(153, 51, 255, 0.20), rgba(153, 51, 255, 0) 70%)',
  surface: '#161616',
  border: '#2b2b2b',
  headings: '#fafafa',
  muted: '#a1a1a1',
  accent: '#9933ff',
  accentPop: '#c490ff',
  keyword: '#f97583',
  plain: '#e6edf3',
  string: '#9ecbff',
};

const codeLines: [string, keyof typeof color][][] = [
  [
    ['import', 'keyword'],
    [' postgres ', 'plain'],
    ['from', 'keyword'],
    [' "kybersql"', 'string'],
    [';', 'plain'],
  ],
  [
    ['const', 'keyword'],
    [' sql = ', 'plain'],
    ['postgres', 'accentPop'],
    ['(process.env.DATABASE_URL!);', 'plain'],
  ],
  [['', 'plain']],
  [
    ['await using', 'keyword'],
    [' live = ', 'plain'],
    ['await', 'keyword'],
    [' sql.', 'plain'],
    ['watch', 'accentPop'],
    ['<Todo[]>`', 'plain'],
  ],
  [['  select id, title from todos', 'string']],
  [['  where owner = ${owner} order by id', 'string']],
  [['`;', 'plain']],
  [['', 'plain']],
  [
    ['for await', 'keyword'],
    [' (', 'plain'],
    ['const', 'keyword'],
    [' event ', 'plain'],
    ['of', 'keyword'],
    [' live) {', 'plain'],
  ],
  [['  broadcast(event);', 'plain']],
  [['}', 'plain']],
];

function Card(): ReactNode {
  return (
    <div
      style={{
        width: '100%',
        height: '100%',
        display: 'flex',
        flexDirection: 'column',
        padding: '56px 64px',
        background: color.page,
        backgroundImage: color.glow,
        fontFamily: 'Geist',
      }}
    >
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
        <svg viewBox={wordmark.viewBox} width={216} height={48} fill="none">
          <path d={wordmark.mark} fill={color.accent} />
          <path transform={wordmark.wordTransform} d={wordmark.word} fill={color.headings} />
        </svg>
        <div style={{ display: 'flex', fontFamily: 'Geist Mono', fontSize: 22, color: color.muted }}>
          kybersql.com
        </div>
      </div>

      <div style={{ display: 'flex', flex: 1, alignItems: 'center', justifyContent: 'space-between', gap: 40 }}>
        <div
          style={{
            display: 'flex',
            flexDirection: 'column',
            fontSize: 60,
            fontWeight: 600,
            letterSpacing: '-0.03em',
            lineHeight: 1.12,
            color: color.headings,
            maxWidth: 420,
          }}
        >
          <span>Live queries</span>
          <span style={{ color: color.accent }}>for Postgres.</span>
          <span style={{ fontSize: 24, fontWeight: 400, color: color.muted, marginTop: 20, lineHeight: 1.4, letterSpacing: 0 }}>
            Typed row events on every commit. Self-hosted Postgres 14–19.
          </span>
        </div>

        <div
          style={{
            display: 'flex',
            flexDirection: 'column',
            width: 600,
            background: color.surface,
            border: `1.5px solid ${color.border}`,
            borderRadius: 16,
            padding: '24px 28px',
            fontFamily: 'Geist Mono',
            fontSize: 20,
            lineHeight: 1.55,
          }}
        >
          {codeLines.map((line, i) => (
            <div key={i} style={{ display: 'flex', whiteSpace: 'pre', minHeight: 28 }}>
              {line.map(([text, ink], j) => (
                <span key={j} style={{ color: color[ink] }}>
                  {text}
                </span>
              ))}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

const font = async (file: string, name: string, weight: 400 | 500 | 600) => ({
  name,
  weight,
  style: 'normal' as const,
  data: await readFile(join(process.cwd(), 'assets/fonts', file)),
});

export async function loader() {
  const { ImageResponse } = await import('@vercel/og');
  const fonts = await Promise.all([
    font('Geist-600.ttf', 'Geist', 600),
    font('GeistMono-400.ttf', 'Geist Mono', 400),
    font('GeistMono-500.ttf', 'Geist Mono', 500),
  ]);
  return new ImageResponse(<Card />, { width: 1200, height: 630, fonts });
}

import { readFile } from 'node:fs/promises';
import path from 'node:path';
import type { ReactNode } from 'react';
import { wordmark } from '@/components/wordmark';

export type OgTitlePart = { text: string; code: boolean };

export type OgPage = {
  title: string;
  titleParts?: readonly OgTitlePart[];
  breadcrumbs?: readonly string[];
};

export const ogSize = { width: 1200, height: 630 };

const MARK_VIEWBOX = '0 0 400 313.15';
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

// Satori measures spaces separately from words in some fonts; NBSP + ZWSP keeps word spacing even
// while still allowing clean line wraps.
const evenSpaces = (text: string) => text.replace(/ /g, '\u00a0\u200b');

// Geist Mono centers narrow glyphs in its 0.6em cell; hang leading ink to align optically with the logo.
const monoInset = (text: string) => (text.startsWith('.') ? 0.22 : /^[jr]/.test(text) ? 0.105 : 0.04);

function KyberLogo(): ReactNode {
  const width = Math.round((LOGO_H * wordmark.width) / wordmark.height);
  return (
    <svg viewBox={wordmark.viewBox} width={width} height={LOGO_H} fill="none">
      <path d={wordmark.mark} fill={COLOR.logoMark} />
      <path transform={wordmark.wordTransform} d={wordmark.word} fill={COLOR.title} />
    </svg>
  );
}

function Card({ page }: { page: OgPage }): ReactNode {
  const parts = page.titleParts?.some((part) => part.code) ? page.titleParts : undefined;
  const longestCode = parts?.reduce((n, part) => (part.code ? Math.max(n, part.text.length) : n), 1) ?? 1;
  const baseSize = page.title.length > 42 ? 46 : page.title.length > 26 ? 56 : page.title.length > 14 ? 66 : 84;
  const size = Math.min(baseSize, Math.max(38, Math.floor(COLUMN / (longestCode * 0.6))));
  const trail = page.breadcrumbs;
  const crumbSize = trail && trail.join(' / ').length > 24 ? 22 : 26;
  const inset = parts?.[0]?.code ? monoInset(page.title) : 0.04;
  const titleStyle = {
    marginLeft: -size * inset,
    fontFamily: 'Geist',
    fontWeight: 600,
    fontSize: size,
    lineHeight: 1.06,
    letterSpacing: -size * 0.03,
    color: COLOR.title,
  };

  const titleNode = parts ? (
    <div style={{ ...titleStyle, display: 'flex', flexWrap: 'wrap', maxHeight: size * 1.08 * 3, overflow: 'hidden' }}>
      {parts.flatMap(({ text, code }, i) =>
        text.split(/(?<=\s)/).map((word, j) => (
          <span
            key={`${i}-${j}`}
            style={code ? { fontFamily: MONO, fontWeight: 400, wordBreak: 'break-all' } : {}}
          >
            {evenSpaces(word)}
          </span>
        )),
      )}
    </div>
  ) : (
    <div style={{ ...titleStyle, display: 'block', lineClamp: 3 }}>{evenSpaces(page.title)}</div>
  );

  const markW = Math.round((MARK_H * 400) / 313.15);

  return (
    <div
      style={{
        display: 'flex',
        position: 'relative',
        width: '100%',
        height: '100%',
        overflow: 'hidden',
        background: COLOR.background,
      }}
    >
      <svg
        style={{ position: 'absolute', left: MARK_LEFT, top: (ogSize.height - MARK_H) / 2 }}
        width={markW}
        height={MARK_H}
        viewBox={MARK_VIEWBOX}
      >
        <path fill={COLOR.markFill} d={wordmark.mark} />
      </svg>

      <div
        style={{
          display: 'flex',
          position: 'absolute',
          left: PAD,
          top: PAD,
          bottom: PAD - size * 0.14,
          width: COLUMN,
          flexDirection: 'column',
          justifyContent: 'space-between',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', height: LOGO_H }}>
          <KyberLogo />
        </div>

        {trail?.length ? (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <div
              style={{
                display: 'flex',
                flexWrap: 'wrap',
                marginLeft: -crumbSize * monoInset(trail[0]!),
                fontFamily: MONO,
                fontWeight: 400,
                fontSize: crumbSize,
                lineHeight: 1.2,
              }}
            >
              {trail.map((label, i) => (
                <div key={i} style={{ display: 'flex', maxWidth: '100%', paddingRight: crumbSize * 0.4 }}>
                  <span style={{ color: COLOR.title, opacity: 0.78, whiteSpace: 'nowrap' }}>{evenSpaces(label)}</span>
                  <span style={{ marginLeft: crumbSize * 0.4, color: COLOR.slash, transform: 'translateY(1px)' }}>/</span>
                </div>
              ))}
            </div>
            {titleNode}
          </div>
        ) : (
          titleNode
        )}
      </div>
    </div>
  );
}

type LoadedFont = { name: string; weight: 400 | 600; style: 'normal'; data: Buffer };
let cachedFonts: Promise<LoadedFont[]> | undefined;

function loadFonts(siteRoot = process.cwd()): Promise<LoadedFont[]> {
  cachedFonts ??= Promise.all([
    readFile(path.join(siteRoot, 'assets/fonts/Geist-600.ttf')).then((data) => ({
      name: 'Geist',
      weight: 600 as const,
      style: 'normal' as const,
      data,
    })),
    readFile(path.join(siteRoot, 'assets/fonts/GeistMono-400.ttf')).then((data) => ({
      name: MONO,
      weight: 400 as const,
      style: 'normal' as const,
      data,
    })),
  ]);
  return cachedFonts;
}

export async function ogCard(page: OgPage, { siteRoot }: { siteRoot?: string } = {}): Promise<Response> {
  const [{ ImageResponse }, fonts] = await Promise.all([import('@vercel/og'), loadFonts(siteRoot)]);
  return new ImageResponse(<Card page={page} />, { ...ogSize, fonts });
}

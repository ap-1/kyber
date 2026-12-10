// Draws Kyber's mark ("Open Loop", chosen 2026-12-09) and writes every file made from it:
// a broad flat-lying 60° hexagon cleaved into two 180°-rotationally-symmetric halves by open
// 60° channels around a central crystal diamond core, sharing Reylo's 60° angular grammar and
// rounded Orbitron wordmark. Every length below is in mark units (total height = 100).
//
// Run from the repository root with `nub brand/mark.ts`; PNG and ICO files need rsvg-convert
// (`brew install librsvg`). To regenerate brand/word.svg first, run brand/wordmark.py.
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const root = join(import.meta.dirname, "..");
const S3 = Math.sqrt(3);

// ---------- Construction constants (mark height = 100, centred at (0, 0)) ----------
// Outer flat-lying hexagon: 60° sloped sides (same angle as Reylo's hexagon and chevrons),
// flat top and bottom of width 2 * FLAT_HALF = 70, total width = 70 + 100/sqrt(3) ≈ 127.74 (1.28:1).
const H = 50;
const RUN = H / S3;
const FLAT_HALF = 35;

// Inner crystal diamond core: horizontal half-width 35, vertical half-height 25.
const DX_IN = 35;
const DY_IN = 25;

// Perpendicular width of the open 60° diagonal channels, and the single corner radius everywhere.
// The maintainer chose L2 (Open Loop: 18-unit cut, 4.4 corner radius) on 2026-12-09.
const GAP = 18.0;
const R = 4.4;

// Optical thinning for white ink on a dark ground (including white on #9933ff):
// every edge moves inward by 1.4 units (~6.5% of the typical wall weight) while the outer box
// and corner radius R stay unchanged, matching Reylo's ON_DARK optical correction.
const THIN_ON_DARK = -1.4;

// ---------- Brand colours (locked 2026-12-08 on docs-site, commit 8088f8b) ----------
const PURPLE_DARK = "#9933ff"; // Mace Windu purple on dark surfaces (--dk-accent dark)
const PURPLE_LIGHT = "#7c3aed"; // Mace Windu purple on light surfaces (--dk-accent light)
const TILE = "#0e0e0e"; // docs-site dark background (hsl(0, 0%, 5.5%))
const LIGHT = "#fafafa"; // docs-site dark headings (hsl(0, 0%, 98%))
const BLACK = "#000000";
const WHITE = "#ffffff";

type Pt = [number, number];
type Line = { p: Pt; u: Pt };

function norm([x, y]: Pt): Pt {
  const l = Math.hypot(x, y);
  return [x / l, y / l];
}
const line = (p: Pt, u: Pt): Line => ({ p, u: norm(u) });

function intersect(A: Line, B: Line): Pt {
  const det = A.u[0] * -B.u[1] - A.u[1] * -B.u[0];
  const dx = B.p[0] - A.p[0];
  const dy = B.p[1] - A.p[1];
  const t = (dx * -B.u[1] - dy * -B.u[0]) / det;
  return [A.p[0] + A.u[0] * t, A.p[1] + A.u[1] * t];
}

const rot180 = (P: Pt[]): Pt[] => P.map(([x, y]): Pt => [-x, -y]);

// A simple polygon with each edge moved `g` along its outward normal (inward where `g` is negative).
function offset(P: Pt[], g: number): Pt[] {
  if (!g) return P;
  const turn = Math.sign(
    P.reduce((sum, p, i) => sum + p[0] * P[(i + 1) % P.length]![1] - P[(i + 1) % P.length]![0] * p[1], 0),
  );
  const lines = P.map((p, i) => {
    const q = P[(i + 1) % P.length]!;
    const l = Math.hypot(q[0] - p[0], q[1] - p[1]);
    const n: Pt = [(turn * (q[1] - p[1])) / l, (-turn * (q[0] - p[0])) / l];
    return { n, c: n[0] * p[0] + n[1] * p[1] + g };
  });
  return P.map((_, i): Pt => {
    const a = lines[(i + P.length - 1) % P.length]!;
    const b = lines[i]!;
    const det = a.n[0] * b.n[1] - a.n[1] * b.n[0];
    return [(a.c * b.n[1] - a.n[1] * b.c) / det, (a.n[0] * b.c - a.c * b.n[0]) / det];
  });
}

const outerHex: Pt[] = [
  [-FLAT_HALF, -H],
  [FLAT_HALF, -H],
  [FLAT_HALF + RUN, 0],
  [FLAT_HALF, H],
  [-FLAT_HALF, H],
  [-(FLAT_HALF + RUN), 0],
];

// 60° ascending cut (parallel to the outer hexagon's upper-left & lower-right sides).
const cutDir: Pt = [0.5, -S3 / 2];
const cutN: Pt = [S3 / 2, 0.5]; // down-right normal perpendicular to cutDir
const L_top = line([0, -DY_IN], cutDir);
const L_bot = line([-GAP * cutN[0], DY_IN - GAP * cutN[1]], cutDir);

const eTopOut = line(outerHex[0]!, [1, 0]);
const eBLOut = line(outerHex[5]!, [0.5, S3 / 2]);
const eLLIn = line([-DX_IN, 0], [DX_IN, DY_IN]);

const upperLeftHalf: Pt[] = [
  intersect(eTopOut, L_top),
  [0, -DY_IN],
  [-DX_IN, 0],
  intersect(eLLIn, L_bot),
  intersect(eBLOut, L_bot),
  outerHex[5]!,
  outerHex[0]!,
];
const lowerRightHalf = rot180(upperLeftHalf);

const X0 = -(FLAT_HALF + RUN);
const Y0 = -H;
const WIDTH = 2 * (FLAT_HALF + RUN);
const HEIGHT = 2 * H;

type Shape = { parts: Pt[][]; width: number; height: number };
function shape(grow = 0): Shape {
  return {
    parts: [upperLeftHalf, lowerRightHalf].map((P) => offset(P, grow)),
    width: WIDTH,
    height: HEIGHT,
  };
}

const MARK = shape(0);
const ON_DARK = shape(THIN_ON_DARK);

const num = (n: number) => {
  const v = Math.round(n * 100) / 100;
  return Object.is(v, -0) ? "0" : String(v);
};

// One closed polygon with every corner rounded to R, its points mapped by `at` and radius scaled by `k`.
function rounded(P: Pt[], at: (p: Pt) => Pt, k: number): string {
  let d = "";
  const n = P.length;
  P.forEach((p, i) => {
    const a = P[(i + n - 1) % n]!;
    const b = P[(i + 1) % n]!;
    const toward = (q: Pt): Pt => {
      const l = Math.hypot(q[0] - p[0], q[1] - p[1]);
      return [(q[0] - p[0]) / l, (q[1] - p[1]) / l];
    };
    const u = toward(a);
    const v = toward(b);
    const la = Math.hypot(a[0] - p[0], a[1] - p[1]);
    const lb = Math.hypot(b[0] - p[0], b[1] - p[1]);
    const ang = Math.acos(Math.max(-1, Math.min(1, u[0] * v[0] + u[1] * v[1])));
    const t = Math.min(R / Math.tan(ang / 2), 0.48 * la, 0.48 * lb);
    const rr = t * Math.tan(ang / 2);
    const from = at([p[0] + u[0] * t, p[1] + u[1] * t]);
    const to = at([p[0] + v[0] * t, p[1] + v[1] * t]);
    const clockwise = (p[0] - a[0]) * (b[1] - p[1]) - (p[1] - a[1]) * (b[0] - p[0]) > 0;
    d += `${i ? "L" : "M"}${num(from[0])} ${num(from[1])}A${num(rr * k)} ${num(rr * k)} 0 0 ${clockwise ? 1 : 0} ${num(to[0])} ${num(to[1])}`;
  });
  return d + "Z";
}

// The mark's path, `width` wide with its top-left corner at (x, y).
function path(width: number, x = 0, y = 0, s = MARK): string {
  const k = width / s.width;
  const at = ([px, py]: Pt): Pt => [x + (px - X0) * k, y + (py - Y0) * k];
  return s.parts.map((P) => rounded(P, at, k)).join("");
}

// The mark centred in a square of side `size`, `share` of the square wide.
const centred = (size: number, share: number, s = MARK) =>
  path(size * share, (size * (1 - share)) / 2, (size - (size * share * s.height) / s.width) / 2, s);

const W = 400;
const markH = (W * HEIGHT) / WIDTH;
const markView = `0 0 ${num(W)} ${num(markH)}`;

const markIn = (ink: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${markView}" fill="${ink}"><path d="${path(W, 0, 0, s)}"/></svg>\n`;
const markSvg = markIn("currentColor");

// Favicons: the mark bare, edge to edge in a 100×100 square (consistent with Reylo: one mark everywhere).
const iconSvg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><style>.l{fill:${BLACK}}.d{fill:${WHITE};display:none}@media (prefers-color-scheme:dark){.l{display:none}.d{display:inline}}</style><path class="l" d="${centred(100, 1)}"/><path class="d" d="${centred(100, 1, ON_DARK)}"/></svg>\n`;
const iconIn = (ink: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><path fill="${ink}" d="${centred(100, 1, s)}"/></svg>\n`;

const tileSvg = (size: number, share: number, ground: string, ink: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size} ${size}"><rect width="${size}" height="${size}" fill="${ground}"/><path fill="${ink}" d="${centred(size, share, s)}"/></svg>\n`;

// iOS continuous-corner superellipse |x|^5 + |y|^5 = 1, edge to edge in a square of side `size`.
function squircle(size: number): string {
  const h = size / 2;
  const n = 5;
  const steps = 360;
  const points: string[] = [];
  for (let i = 0; i < steps; i++) {
    const t = (2 * Math.PI * i) / steps;
    const c = Math.cos(t);
    const s = Math.sin(t);
    points.push(`${num(h + h * Math.sign(c) * Math.abs(c) ** (2 / n))} ${num(h + h * Math.sign(s) * Math.abs(s) ** (2 / n))}`);
  }
  return `M${points.join("L")}Z`;
}

const AVATAR = 0.68; // furthest vertices at 0.68 of circle radius; top/bottom corners at 0.65
const APP = 0.70;
const appIconSvg = (ground: string, ink: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><path fill="${ground}" d="${squircle(512)}"/><path fill="${ink}" d="${centred(512, APP, s)}"/></svg>\n`;

const png = (svg: string, size: number) => execFileSync("rsvg-convert", ["-w", String(size), "-h", String(size)], { input: svg });
const pngWide = (svg: string, width: number) => execFileSync("rsvg-convert", ["-w", String(width)], { input: svg });

// Multi-size PNG-backed ICO (16, 32, 48 px).
function ico(sizes: number[], svg: string): Buffer {
  const images = sizes.map((s) => png(svg, s));
  const head = Buffer.alloc(6 + 16 * images.length);
  head.writeUInt16LE(1, 2);
  head.writeUInt16LE(images.length, 4);
  let off = head.length;
  images.forEach((image, i) => {
    const e = 6 + 16 * i;
    head.writeUInt8(sizes[i]!, e);
    head.writeUInt8(sizes[i]!, e + 1);
    head.writeUInt16LE(1, e + 4);
    head.writeUInt16LE(32, e + 6);
    head.writeUInt32LE(image.length, e + 8);
    head.writeUInt32LE(off, e + 12);
    off += image.length;
  });
  return Buffer.concat([head, ...images]);
}

const icoIn = (ink: string, s = MARK) =>
  ico([16, 32, 48], `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 48"><path fill="${ink}" d="${centred(48, 1, s)}"/></svg>`);

// ---------- Wordmark (mark + rounded Orbitron "Kyber") ----------
// Matching Reylo's proportions: mark is 1.35 × the capitals' height, capitals vertically centred
// on the mark's middle, with 0.27 × mark height between the mark's right vertex and the K's stem.
const word = readFileSync(join(root, "brand/word.svg"), "utf8");
const [, wordTop, wordWidth, wordHeight] = word.match(/viewBox="([^"]+)"/)![1]!.split(" ").map(Number) as [number, number, number, number];
const wordCap = Number(word.match(/data-cap="([^"]+)"/)![1]);
const wordPath = word.match(/ d="([^"]+)"/)![1]!;

const capH = markH / 1.35;
const wordScale = capH / wordCap;
const wordX = W + 0.27 * markH;
const baseline = markH / 2 + capH / 2;
const lockTop = Math.min(0, baseline + wordTop * wordScale);
const lockBottom = Math.max(markH, baseline + (wordTop + wordHeight) * wordScale);
const lockWidth = wordX + wordWidth * wordScale;
const lockView = `0 ${num(lockTop)} ${num(lockWidth)} ${num(lockBottom - lockTop)}`;
const wordTransform = `translate(${num(wordX)} ${num(baseline)}) scale(${wordScale.toFixed(5)})`;

const wordmarkIn = (ink: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${lockView}" fill="${ink}"><path d="${path(W, 0, 0, s)}"/><path transform="${wordTransform}" d="${wordPath}"/></svg>\n`;
const wordmarkDuo = (markInk: string, wordInk: string, s = MARK) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${lockView}"><path fill="${markInk}" d="${path(W, 0, 0, s)}"/><path fill="${wordInk}" transform="${wordTransform}" d="${wordPath}"/></svg>\n`;

// ---------- Stacked README hero logos (light & dark themes, matching Reylo's bloom) ----------
const README_INK = {
  light: { mark: PURPLE_LIGHT, word: "#1f2328", near: 0.32, far: 0.16, nearColor: "#7c3aed", farColor: "#6d28d9" },
  dark: { mark: PURPLE_DARK, word: "#f0f6fc", near: 0.72, far: 0.45, nearColor: "#9933ff", farColor: "#7c3aed" },
};
const stackMarkH = 1.6 * capH;
const stackMarkW = (stackMarkH * WIDTH) / HEIGHT;
const stackWordW = wordWidth * wordScale;
const stackWidth = Math.max(stackMarkW, stackWordW);
const stackBaseline = stackMarkH + 0.58 * capH + capH;
const stackBottom = stackBaseline + (wordTop + wordHeight) * wordScale;
const bloomNear = 0.015 * stackWidth;
const bloomFar = 0.04125 * stackWidth;
const bloomPad = 0.1544 * stackWidth;
const README_WIDTH = Math.round((160 * (stackWidth + 2 * bloomPad)) / stackWidth);
const bloomFilter = (ink: typeof README_INK.dark) =>
  `<filter id="bloom" x="-40%" y="-60%" width="180%" height="220%" color-interpolation-filters="sRGB"><feGaussianBlur in="SourceAlpha" stdDeviation="${num(bloomNear)}" result="near"/><feFlood flood-color="${ink.nearColor}" flood-opacity="${ink.near}"/><feComposite in2="near" operator="in" result="nearLight"/><feGaussianBlur in="SourceAlpha" stdDeviation="${num(bloomFar)}" result="far"/><feFlood flood-color="${ink.farColor}" flood-opacity="${ink.far}"/><feComposite in2="far" operator="in" result="farLight"/><feMerge><feMergeNode in="farLight"/><feMergeNode in="nearLight"/><feMergeNode in="SourceGraphic"/></feMerge></filter>`;
const readmeLogo = (ink: typeof README_INK.dark) =>
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${num(-bloomPad)} ${num(-bloomPad)} ${num(stackWidth + 2 * bloomPad)} ${num(stackBottom + 2 * bloomPad)}"><defs>${bloomFilter(ink)}</defs><path fill="${ink.mark}" filter="url(#bloom)" d="${path(stackMarkW, (stackWidth - stackMarkW) / 2)}"/><path fill="${ink.word}" transform="translate(${num((stackWidth - stackWordW) / 2)} ${num(stackBaseline)}) scale(${wordScale.toFixed(5)})" d="${wordPath}"/></svg>\n`;

// ---------- Write all derived assets ----------
const write = (file: string, data: string | Buffer) => writeFileSync(join(root, file), data);

// Mark alone
write("brand/mark.svg", markSvg);
for (const [name, ink, s] of [
  ["black", BLACK, MARK],
  ["white", WHITE, ON_DARK],
  ["purple", PURPLE_DARK, MARK],
  ["purple-light", PURPLE_LIGHT, MARK],
] as const) {
  const svg = markIn(ink, s);
  write(`brand/mark-${name}.svg`, svg);
  write(`brand/mark-${name}-1024.png`, pngWide(svg, 1024));
}

// Favicons
write("brand/icon.svg", iconSvg);
write("brand/icon-light.svg", iconIn(BLACK, MARK));
write("brand/icon-dark.svg", iconIn(WHITE, ON_DARK));
write("brand/favicon.ico", icoIn(BLACK, MARK));
write("brand/favicon-dark.ico", icoIn(WHITE, ON_DARK));

// Neutral tiles (dark & light) + web/iOS PNGs
const tileDark = tileSvg(512, 0.64, TILE, LIGHT, ON_DARK);
const tileLight = tileSvg(512, 0.64, WHITE, BLACK, MARK);
write("brand/tile.svg", tileDark);
write("brand/tile-512.png", png(tileDark, 512));
write("brand/tile-1024.png", png(tileDark, 1024));
write("brand/tile-light.svg", tileLight);
write("brand/tile-light-512.png", png(tileLight, 512));
write("brand/tile-light-1024.png", png(tileLight, 1024));
write("brand/apple-icon.png", png(tileSvg(180, 0.64, TILE, LIGHT, ON_DARK), 180));

// Purple brand tiles, circular-crop avatars, and iOS squircle app icons
const PURPLE_VARIANTS = [
  ["purple-on-black", BLACK, PURPLE_DARK, MARK],
  ["white-on-purple", PURPLE_DARK, WHITE, ON_DARK],
] as const;
for (const [name, ground, ink, s] of PURPLE_VARIANTS) {
  for (const [kind, svg] of [
    ["tile", tileSvg(512, 0.64, ground, ink, s)],
    ["avatar", tileSvg(512, AVATAR, ground, ink, s)],
    ["app-icon", appIconSvg(ground, ink, s)],
  ] as const) {
    write(`brand/${kind}-${name}.svg`, svg);
    write(`brand/${kind}-${name}-512.png`, png(svg, 512));
    write(`brand/${kind}-${name}-1024.png`, png(svg, 1024));
  }
}

// Wordmarks
write("brand/wordmark.svg", wordmarkIn("currentColor"));
for (const [name, ink, s] of [
  ["black", BLACK, MARK],
  ["white", WHITE, ON_DARK],
] as const) {
  const svg = wordmarkIn(ink, s);
  write(`brand/wordmark-${name}.svg`, svg);
  write(`brand/wordmark-${name}-2048.png`, pngWide(svg, 2048));
}
for (const [name, markInk, wordInk] of [
  ["purple-dark", PURPLE_DARK, "#f0f6fc"],
  ["purple-light", PURPLE_LIGHT, "#1f2328"],
] as const) {
  const svg = wordmarkDuo(markInk, wordInk, MARK);
  write(`brand/wordmark-${name}.svg`, svg);
  write(`brand/wordmark-${name}-2048.png`, pngWide(svg, 2048));
}

// README stacked hero logos
write("brand/readme-logo-light.svg", readmeLogo(README_INK.light));
write("brand/readme-logo-dark.svg", readmeLogo(README_INK.dark));

console.log(`Generated brand/ assets successfully (mark viewBox="${markView}", lockup viewBox="${lockView}", README width="${README_WIDTH}").`);

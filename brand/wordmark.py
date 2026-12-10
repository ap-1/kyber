# Draws the word of Kyber's wordmark and writes brand/word.svg: "Kyber" in Orbitron semibold,
# with the font's own advances and kerning, every visible corner on its outline rounded to the
# mark's corner radius at the word's size (brand/README.md). brand/mark.ts reads word.svg and
# sets it beside the mark. Orbitron is under the SIL Open Font License (brand/fonts/OFL.txt),
# which allows the change; the wordmark is artwork, not a renamed font.
#
# Run from the repository root, with fontTools and uharfbuzz:
#   python3 -m venv /tmp/brand-venv && /tmp/brand-venv/bin/pip install fonttools uharfbuzz
#   /tmp/brand-venv/bin/python brand/wordmark.py
import math
import os
import sys

import uharfbuzz as hb
from fontTools.pens.recordingPen import RecordingPen
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
FONT = os.path.join(ROOT, "brand/fonts/Orbitron[wght].ttf")
WORD = sys.argv[1] if len(sys.argv) > 1 else "Kyber"
WEIGHT = 600
# The mark's corner radius as a share of its height: 4.4 / 100 = 0.044.
# The word's visible corners take the same share of its capitals' height.
R_SHARE = 4.4 / 100.0


def contours(rec):
    """A pen's recording as closed contours, each a list of segments ('L', p0, p1) or ('Q', p0, control, p1)."""
    out, cur, start, pos = [], [], None, None
    for op, args in rec.value:
        if op == "moveTo":
            start = pos = args[0]
            cur = []
        elif op == "lineTo":
            if args[0] != pos:
                cur.append(("L", pos, args[0]))
            pos = args[0]
        elif op == "qCurveTo":
            offs, end = list(args[:-1]), args[-1]
            p = pos
            for i, c in enumerate(offs):
                nxt = end if i == len(offs) - 1 else ((c[0] + offs[i + 1][0]) / 2, (c[1] + offs[i + 1][1]) / 2)
                cur.append(("Q", p, c, nxt))
                p = nxt
            pos = end
        elif op in ("closePath", "endPath"):
            if pos != start:
                cur.append(("L", pos, start))
            out.append(cur)
            cur = []
        else:
            raise SystemExit(f"unexpected outline operation {op}")
    return out


def unit(a, b):
    l = math.hypot(b[0] - a[0], b[1] - a[1])
    return ((b[0] - a[0]) / l, (b[1] - a[1]) / l), l


def lerp(a, b, t):
    return (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t)


def qpt(s, t):
    return lerp(lerp(s[1], s[2], t), lerp(s[2], s[3], t), t)


def seglen(s):
    if s[0] == "L":
        return math.hypot(s[2][0] - s[1][0], s[2][1] - s[1][1])
    pts = [qpt(s, k / 16) for k in range(17)]
    return sum(math.hypot(pts[k + 1][0] - pts[k][0], pts[k + 1][1] - pts[k][1]) for k in range(16))


def trim_end(s, t):
    """The segment shortened by a distance t at its end."""
    if s[0] == "L":
        u, _ = unit(s[2], s[1])
        return ("L", s[1], (s[2][0] + u[0] * t, s[2][1] + u[1] * t))
    lo, hi = 0.0, 1.0
    for _ in range(40):
        m = (lo + hi) / 2
        q = qpt(s, m)
        lo, hi = (m, hi) if math.hypot(q[0] - s[3][0], q[1] - s[3][1]) > t else (lo, m)
    return ("Q", s[1], lerp(s[1], s[2], lo), qpt(s, lo))


def trim_start(s, t):
    """The segment shortened by a distance t at its start."""
    if s[0] == "L":
        u, _ = unit(s[1], s[2])
        return ("L", (s[1][0] + u[0] * t, s[1][1] + u[1] * t), s[2])
    lo, hi = 0.0, 1.0
    for _ in range(40):
        m = (lo + hi) / 2
        q = qpt(s, m)
        lo, hi = (lo, m) if math.hypot(q[0] - s[1][0], q[1] - s[1][1]) > t else (m, hi)
    return ("Q", qpt(s, hi), lerp(s[2], s[3], hi), s[3])


def flat(segs):
    pts = []
    for s in segs:
        pts += [s[1]] if s[0] == "L" else [qpt(s, k / 8) for k in range(8)]
    return pts


def winding(polys, p):
    w = 0
    for P in polys:
        for i in range(len(P)):
            a, b = P[i], P[(i + 1) % len(P)]
            side = (b[0] - a[0]) * (p[1] - a[1]) - (p[0] - a[0]) * (b[1] - a[1])
            if a[1] <= p[1] < b[1] and side > 0:
                w += 1
            elif b[1] <= p[1] < a[1] and side < 0:
                w -= 1
    return w


def rounded(segs, r, dx, polys):
    """One contour as an SVG path, shifted dx and flipped to y down, every visible corner rounded to r."""
    n = len(segs)
    P = lambda p: f"{p[0] + dx:.1f} {-p[1]:.1f}"
    trims = [[0.0, 0.0] for _ in range(n)]
    arcs = {}
    for i in range(n):
        a, b = segs[i], segs[(i + 1) % n]
        v, back, fwd = a[-1], a[1] if a[0] == "L" else a[2], b[2]
        if math.hypot(back[0] - v[0], back[1] - v[1]) < 1e-6 or math.hypot(fwd[0] - v[0], fwd[1] - v[1]) < 1e-6:
            continue
        u1, _ = unit(v, back)
        u2, _ = unit(v, fwd)
        ang = math.acos(max(-1, min(1, u1[0] * u2[0] + u1[1] * u2[1])))
        if ang > math.radians(165):
            continue
        bis = (u1[0] + u2[0], u1[1] + u2[1])
        bl = math.hypot(*bis) or 1
        inside = winding(polys, (v[0] + bis[0] / bl * 3, v[1] + bis[1] / bl * 3)) != 0
        outside = winding(polys, (v[0] - bis[0] / bl * 3, v[1] - bis[1] / bl * 3)) != 0
        if inside == outside:
            continue
        t = min(r / math.tan(ang / 2), 0.45 * seglen(a), 0.45 * seglen(b))
        trims[i][1] = trims[(i + 1) % n][0] = t
        cross = (v[0] - back[0]) * (fwd[1] - v[1]) - (v[1] - back[1]) * (fwd[0] - v[0])
        arcs[i] = (t * math.tan(ang / 2), cross)
    cut = []
    for j, s in enumerate(segs):
        if trims[j][1]:
            s = trim_end(s, trims[j][1])
        if trims[j][0]:
            s = trim_start(s, trims[j][0])
        cut.append(s)
    d = f"M{P(cut[0][1])}"
    for i, s in enumerate(cut):
        d += f"L{P(s[2])}" if s[0] == "L" else f"Q{P(s[2])} {P(s[3])}"
        if i in arcs:
            rr, cross = arcs[i]
            d += f"A{rr:.1f} {rr:.1f} 0 0 {0 if cross > 0 else 1} {P(cut[(i + 1) % n][1])}"
    return d + "Z"


def main():
    font = instancer.instantiateVariableFont(TTFont(FONT), {"wght": WEIGHT})
    order, glyphs = font.getGlyphOrder(), font.getGlyphSet()
    cap = font["OS/2"].sCapHeight
    shaper = hb.Font(hb.Face(hb.Blob.from_file_path(FONT)))
    shaper.set_variations({"wght": WEIGHT})
    buf = hb.Buffer()
    buf.add_str(WORD)
    buf.guess_segment_properties()
    hb.shape(shaper, buf, {"kern": True})

    # Measure tight ink bounds horizontally so word.svg has zero hidden sidebearing padding
    # (exact spacing in horizontal lockups and dead-centre alignment in stacked heroes).
    glyph_runs = []
    x = 0.0
    xmin, xmax = 1e9, -1e9
    top, bottom = -1e9, 1e9
    for info, pos in zip(buf.glyph_infos, buf.glyph_positions):
        rec = RecordingPen()
        glyphs[order[info.codepoint]].draw(rec)
        cs = contours(rec)
        polys = [flat(c) for c in cs]
        dx = x + pos.x_offset
        glyph_runs.append((cs, polys, dx))
        for c in cs:
            for s in c:
                for pt in s[1:]:
                    xmin = min(xmin, pt[0] + dx)
                    xmax = max(xmax, pt[0] + dx)
                    top = max(top, pt[1])
                    bottom = min(bottom, pt[1])
        x += pos.x_advance

    d = ""
    for cs, polys, dx in glyph_runs:
        for c in cs:
            d += rounded(c, R_SHARE * cap, dx - xmin, polys)

    width = xmax - xmin
    # Baseline is y = 0, capitals' top is y = -cap; viewBox spans tight ink width and full ascender-to-descender height.
    svg = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 {-top:.1f} {width:.1f} {top - bottom:.1f}" data-cap="{cap}" fill="currentColor"><path d="{d}"/></svg>\n'
    out_path = sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, "brand/word.svg")
    with open(out_path, "w") as f:
        f.write(svg)


main()

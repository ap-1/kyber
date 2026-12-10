# Kyber's mark and wordmark

<img src="./tile-purple-on-black-512.png" width="128" alt="Kyber's mark: a flat-lying hexagon split by open 60° channels around a central crystal core">

A broad flat-lying hexagon cleaved into two 180°-symmetric halves by open 60° channels around a central crystal diamond core. It shares Reylo's 60° angular geometry, rounded corners, and Orbitron wordmark without repeating Reylo's brackets. The maintainer locked it in on 2026-12-09 (variant `L2`, Open Loop, with rounded Orbitron Semibold), and [mark.ts](./mark.ts) draws the mark and writes every derived file.

## Construction

The mark is 100 units tall and centred at the origin. Every length below defines the geometry completely:

| Length | Value |
| --- | --- |
| Outer flat-lying hexagon height | 100 (half-height `H = 50`, sloped sides at 60° from horizontal) |
| Outer flat top and bottom edges | 70 (`FLAT_HALF = 35`); total width `70 + 100 / √3 ≈ 127.74` (aspect `1.28:1`) |
| Inner crystal diamond core | 70 wide by 50 tall (`DX_IN = 35`, `DY_IN = 25`), centred at `(0, 0)` |
| Open 60° channel width | 18.0 (`GAP = 18.0`), ascending at 60° parallel to the outer hexagon's upper-left and lower-right edges |
| Corner radius | 4.4 (`R = 4.4`, 4.4% of height) on every corner of both halves |

The upper-left half meets the outer top edge along the 60° line through `(0, -25)` and closes along the parallel 60° line 18 units down-right from `(0, +25)`. The lower-right half is its exact 180° rotation.

### Optical corrections

White ink on a dark ground blooms visually and reads heavier than black on white. Wherever a file places white ink on a dark ground (black, dark grey, or `#9933ff` purple), every edge of both halves moves inward by 1.4 units (~6.5% of wall weight) while the bounding box and the 4.4 corner radius stay fixed:

| Colours | Correction | Files |
| --- | --- | --- |
| Black on white, black on transparent | None (as drawn) | `mark-black`, `tile-light`, `favicon.ico`, `icon-light.svg`, `wordmark-black`, light half of `icon.svg` |
| Purple (`#9933ff` dark, `#7c3aed` light) | None (as drawn) | `mark-purple`, `mark-purple-light`, `tile-`, `avatar-`, and `app-icon-purple-on-black`, `wordmark-purple-dark`, `wordmark-purple-light`, `readme-logo-*` |
| White on black, dark grey, or purple | Thinned inward by 1.4 units | `mark-white`, `tile`, `apple-icon.png`, `favicon-dark.ico`, `icon-dark.svg`, dark half of `icon.svg`, `wordmark-white`, `tile-`, `avatar-`, and `app-icon-white-on-purple` |

Files using `currentColor` (`mark.svg`, `wordmark.svg`) carry the as-drawn geometry because they do not know their background.

### Colours

The brand palette uses neutral greys paired with Mace Windu purple, locked on `docs-site` (`8088f8b`) as the complement to Reylo's gold (`#fbc40e`):

| Role | Dark theme | Light theme |
| --- | --- | --- |
| Brand mark fill, CTA, hero glow (`--dk-accent`) | `#9933ff` | `#7c3aed` |
| High-contrast inline / hairline accent (`--color-fd-primary`) | `#c490ff` | `#6d28d9` |
| Neutral tile ground and ink | `#0e0e0e` ground, `#fafafa` ink | `#ffffff` ground, `#000000` ink |

## Use

- Keep the mark flat and single-colour: no gradients, no 3D bevel shading, and no two colours inside the mark. A solid purple square or squircle behind a white mark is a ground, not a second ink colour.
- Keep the diagonal cut ascending (bottom-left to top-right). Never mirror it, rotate it, or outline it.
- Always set the mark beside the name with the bundled wordmark assets rather than live browser text. When placing the mark inline beside body text, match its height to 1.35 × the text's cap height and centre the capitals on the mark's vertical midpoint.
- Keep the favicon bare and edge to edge on a transparent square. One silhouette runs from 16 px up to 1024 px with no simplified small-size redraw.

## Wordmark

The word "Kyber" is set in Orbitron Semibold (The League of Moveable Type, SIL Open Font License in [fonts/](./fonts)), matching Reylo's sibling wordmark. Each visible corner on the outline is rounded to 4.4% of the capitals' height so the word and mark share one corner radius. Tight ink trimming removes horizontal sidebearings so stacked heroes centre cleanly and horizontal lockups keep an exact gap of `0.27 ×` mark height between the mark's right vertex and the `K`. The mark stands `1.35 ×` as tall as the capitals, centred vertically on them.

## Files

Every generated asset in this folder comes from [wordmark.py](./wordmark.py) and [mark.ts](./mark.ts):

| File | What it is | Where it is used |
| --- | --- | --- |
| [mark.svg](./mark.svg) | Mark alone in `currentColor`, `400 × 313.15` | Inline on web pages |
| [mark-black.svg](./mark-black.svg), [mark-black-1024.png](./mark-black-1024.png), [mark-white.svg](./mark-white.svg), [mark-white-1024.png](./mark-white-1024.png) | Plain black (as drawn) and plain white (thinned) on transparent ground | Slides, listings, design tools |
| [mark-purple.svg](./mark-purple.svg), [mark-purple-1024.png](./mark-purple-1024.png), [mark-purple-light.svg](./mark-purple-light.svg), [mark-purple-light-1024.png](./mark-purple-light-1024.png) | Brand purple in `#9933ff` (dark surfaces) and `#7c3aed` (light surfaces) | Dark and light banners, slides, docs |
| [icon.svg](./icon.svg), [icon-light.svg](./icon-light.svg), [icon-dark.svg](./icon-dark.svg) | Bare edge-to-edge favicon: adaptive media-query SVG plus fixed light and dark SVGs | Browser tabs and docs-site theme switcher |
| [favicon.ico](./favicon.ico), [favicon-dark.ico](./favicon-dark.ico) | Multi-size ICO (16, 32, 48 px) in black and thinned white | Browsers without SVG favicon support |
| [tile.svg](./tile.svg), [tile-512.png](./tile-512.png), [tile-1024.png](./tile-1024.png), [apple-icon.png](./apple-icon.png) | Thinned `#fafafa` mark (0.64 width) on `#0e0e0e` square, plus 180 px iOS icon | Neutral avatars, web manifests, iOS home screen |
| [tile-light.svg](./tile-light.svg), [tile-light-512.png](./tile-light-512.png), [tile-light-1024.png](./tile-light-1024.png) | Black mark on white square | Print and light-theme tiles |
| [tile-purple-on-black.svg](./tile-purple-on-black.svg), [tile-white-on-purple.svg](./tile-white-on-purple.svg) (`-512.png`, `-1024.png`) | Brand square tiles (mark 0.64 width) in `#9933ff` on black and thinned white on `#9933ff` | Square and mildly rounded avatars (GitHub, npm, Docker Hub) |
| [avatar-purple-on-black.svg](./avatar-purple-on-black.svg), [avatar-white-on-purple.svg](./avatar-white-on-purple.svg) (`-512.png`, `-1024.png`) | Circular-crop avatars (mark 0.68 width; outer vertices sit at 0.68 of circle radius) | X, Bluesky, Discord, Slack |
| [app-icon-purple-on-black.svg](./app-icon-purple-on-black.svg), [app-icon-white-on-purple.svg](./app-icon-white-on-purple.svg) (`-512.png`, `-1024.png`) | Mark (0.70 width) on iOS continuous superellipse `\|x\|⁵ + \|y\|⁵ = 1`, transparent corners | Slides, download pages, app showcases |
| [wordmark.svg](./wordmark.svg) | Mark and rounded Orbitron "Kyber" in `currentColor` | Inline horizontal lockups |
| [wordmark-black.svg](./wordmark-black.svg), [wordmark-white.svg](./wordmark-white.svg) (`-2048.png`) | Monochrome horizontal wordmarks (white mark thinned, word as drawn) | Slides, print, listings |
| [wordmark-purple-dark.svg](./wordmark-purple-dark.svg), [wordmark-purple-light.svg](./wordmark-purple-light.svg) (`-2048.png`) | Two-tone brand lockups (`#9933ff` + `#f0f6fc` for dark, `#7c3aed` + `#1f2328` for light) | Docs chrome, launch decks, banners |
| [readme-logo-dark.svg](./readme-logo-dark.svg), [readme-logo-light.svg](./readme-logo-light.svg) | Stacked hero lockup with purple bloom (`width="209"` at 160 px visual width) | Repository README `<picture>` header |
| [word.svg](./word.svg) | Rounded Orbitron "Kyber" path read by [mark.ts](./mark.ts) | Generated by [wordmark.py](./wordmark.py) |

To regenerate the word outline after editing [wordmark.py](./wordmark.py), run it with Python holding `fonttools` and `uharfbuzz`:

```sh
python3 -m venv /tmp/brand-venv && /tmp/brand-venv/bin/pip install fonttools uharfbuzz
/tmp/brand-venv/bin/python brand/wordmark.py
```

To regenerate every SVG, PNG, and ICO after editing [mark.ts](./mark.ts), run `nub` with `rsvg-convert` (`brew install librsvg`) on `PATH`:

```sh
nub brand/mark.ts
```

## Prior art

Checked on 2026-12-08 and 2026-12-09 by automated dihedral ink-mask scan and visual inspection against all 3,477 icons in `simple-icons` 16.40.0 and 2,097 developer logos in `gilbarbara/logos` (5,574 brands total), plus web searches for split-hexagon, lightning-hexagon, and Postgres/realtime developer tool marks. Two earlier concepts were discarded during screening after matching Void Linux (45°-split ring, 94% IoU) and AnyDesk (solid diamond with interlocked chevron, 82% IoU).

No developer tool or database brand found uses a flat-lying hexagon split completely into two 180°-symmetric halves around a diamond core. The closest neighbours:

1. [PyTorch Lightning](https://cdn.jsdelivr.net/npm/simple-icons@16.40.0/icons/lightning.svg) (`#792EE5`): the closest conceptual neighbour in purple — a solid vertical-pointed hexagon with a small closed lightning bolt cut out inside. Kyber's mark lies flat side down, breaks cleanly into two separate open halves, and frames a central diamond aperture rather than an enclosed bolt.
2. [WebComponents.org](https://cdn.jsdelivr.net/gh/gilbarbara/logos@main/logos/webcomponents.svg): closest pixel-overlap score (78% IoU on `L2`) — a closed hollow flat-lying hexagon with multi-colour angled bands on its right half.
3. [Codio](https://cdn.jsdelivr.net/npm/simple-icons@16.40.0/icons/codio.svg): a single continuous C-shaped hexagon open only on the right.
4. [WorkOS](https://cdn.jsdelivr.net/gh/gilbarbara/logos@main/logos/workos-icon.svg): a vertical purple hexagon split into two symmetric left/right chevrons.
5. **Kyber Network** (blockchain software, holding live software trademarks on the name): a vertical-pointed hexagon with a K cut through it. Kyber's mark uses a flat-lying hexagon and no letter K.

Trademark registers (USPTO, EUIPO, WIPO) and reverse image search were not checked.

## How it was chosen

Three rounds of self-contained HTML reviews led to the final mark:

1. **Round 1 (earlier session, rejected):** 22 narrow vertical crystal polygons generated mechanically from Reylo's chevron rules (vertical shards, shards in chevrons, skinny K sticks, stacked crystal rows). Rejected as formulaic and weak at favicon size.
2. **Round 2 (2026-12-08):** Eight compact, distinct studio directions (`0.97:1` to `1.28:1`) screened against `simple-icons` and `gilbarbara/logos` — optical refraction (`Refract`), end-on cut crystal (`Crown`), delta emission (`Emit`), three-blade hex aperture (`Triad`), watch lens (`Aperture`), split hex loop (`Loop`), and two open-silhouette K monograms (`Kinetic K`, `Prism K`). The maintainer picked `F — Loop` and asked to compare alternative geometric typefaces.
3. **Round 3 (2026-12-09):** Six refinements of `Loop` (baseline, widened gap, regular 60° hex, open regular hex, 30° orthogonal crystal aperture, and uniform Reylo wall ribbon) paired interactively with seven SIL OFL geometric typefaces (Orbitron, Oxanium, Tomorrow, Space Grotesk, Sora, Geist, Syne) in the locked Mace Windu purple palette (`#9933ff` / `#7c3aed`). The maintainer locked in `L2 — Open Loop` with rounded Orbitron Semibold (`T1`).

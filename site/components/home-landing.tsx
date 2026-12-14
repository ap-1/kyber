import { useEffect, useState, type ReactNode } from 'react';
import { Brand } from './brand';
import { CompareTable } from './compare-table';
import { HeroDemo, type DemoStatus } from './hero-demo';
import { Wordmark, wordmark } from './wordmark';
import site from '@/docs.config';
import { KYBER_AGENT_PROMPT } from '@/lib/agent-prompt';
import './home-landing.css';
import './home-blueprint.css';

/*
 * Kyber's Blueprint Sentence Homepage (app/routes/home.tsx):
 * sticky announcement bar above the nav, continuous 1024px (16 × 64px exact) vertical rails with
 * 11px `+` drafting crosshairs, open glowing Kyber mark over a 64px drafting grid, single-row
 * multi-method install CTA paired with solid accent "Copy agent prompt", compact capability strip,
 * eight top-to-bottom sentence-and-visual beats (`01`–`08`) with full light/dark `.ml-win` parity,
 * and a luminous purple closing CTA band. Zero scroll listeners; no tab turns by itself.
 */

const NEWS = {
  href: 'https://github.com/reylosql/kyber/releases/tag/v0.1.0',
  title: 'Kyber v0.1.0 — Live queries inside vanilla Postgres 14–19',
};

const HERO_TAGLINE = 'Live queries for vanilla Postgres 14–19';

type InstallMethod = {
  label: string;
  command: string;
  prompt?: string;
};

const HOME_INSTALLS: readonly InstallMethod[] = [
  { label: 'SQL', command: 'CREATE EXTENSION kyber;', prompt: '=#' },
  { label: 'Docker', command: 'docker pull ghcr.io/reylosql/kyber:18' },
  { label: 'PGXN', command: 'pgxn install --testing kyber' },
  { label: 'npm', command: 'npm install kybersql' },
];

const POSTGRES_PATH =
  'M23.5594 14.7228a.5269.5269 0 0 0-.0563-.1191c-.139-.2632-.4768-.3418-1.0074-.2321-1.6533.3411-2.2935.1312-2.5256-.0191 1.342-2.0482 2.445-4.522 3.0411-6.8297.2714-1.0507.7982-3.5237.1222-4.7316a1.5641 1.5641 0 0 0-.1509-.235C21.6931.9086 19.8007.0248 17.5099.0005c-1.4947-.0158-2.7705.3461-3.1161.4794a9.449 9.449 0 0 0-.5159-.0816 8.044 8.044 0 0 0-1.3114-.1278c-1.1822-.0184-2.2038.2642-3.0498.8406-.8573-.3211-4.7888-1.645-7.2219.0788C.9359 2.1526.3086 3.8733.4302 6.3043c.0409.818.5069 3.334 1.2423 5.7436.4598 1.5065.9387 2.7019 1.4334 3.582.553.9942 1.1259 1.5933 1.7143 1.7895.4474.1491 1.1327.1441 1.8581-.7279.8012-.9635 1.5903-1.8258 1.9446-2.2069.4351.2355.9064.3625 1.39.3772a.0569.0569 0 0 0 .0004.0041 11.0312 11.0312 0 0 0-.2472.3054c-.3389.4302-.4094.5197-1.5002.7443-.3102.064-1.1344.2339-1.1464.8115-.0025.1224.0329.2309.0919.3268.2269.4231.9216.6097 1.015.6331 1.3345.3335 2.5044.092 3.3714-.6787-.017 2.231.0775 4.4174.3454 5.0874.2212.5529.7618 1.9045 2.4692 1.9043.2505 0 .5263-.0291.8296-.0941 1.7819-.3821 2.5557-1.1696 2.855-2.9059.1503-.8707.4016-2.8753.5388-4.1012.0169-.0703.0357-.1207.057-.1362.0007-.0005.0697-.0471.4272.0307a.3673.3673 0 0 0 .0443.0068l.2539.0223.0149.001c.8468.0384 1.9114-.1426 2.5312-.4308.6438-.2988 1.8057-1.0323 1.5951-1.6698zM2.371 11.8765c-.7435-2.4358-1.1779-4.8851-1.2123-5.5719-.1086-2.1714.4171-3.6829 1.5623-4.4927 1.8367-1.2986 4.8398-.5408 6.108-.13-.0032.0032-.0066.0061-.0098.0094-2.0238 2.044-1.9758 5.536-1.9708 5.7495-.0002.0823.0066.1989.0162.3593.0348.5873.0996 1.6804-.0735 2.9184-.1609 1.1504.1937 2.2764.9728 3.0892.0806.0841.1648.1631.2518.2374-.3468.3714-1.1004 1.1926-1.9025 2.1576-.5677.6825-.9597.5517-1.0886.5087-.3919-.1307-.813-.5871-1.2381-1.3223-.4796-.839-.9635-2.0317-1.4155-3.5126zm6.0072 5.0871c-.1711-.0428-.3271-.1132-.4322-.1772.0889-.0394.2374-.0902.4833-.1409 1.2833-.2641 1.4815-.4506 1.9143-1.0002.0992-.126.2116-.2687.3673-.4426a.3549.3549 0 0 0 .0737-.1298c.1708-.1513.2724-.1099.4369-.0417.156.0646.3078.26.3695.4752.0291.1016.0619.2945-.0452.4444-.9043 1.2658-2.2216 1.2494-3.1676 1.0128zm2.094-3.988-.0525.141c-.133.3566-.2567.6881-.3334 1.003-.6674-.0021-1.3168-.2872-1.8105-.8024-.6279-.6551-.9131-1.5664-.7825-2.5004.1828-1.3079.1153-2.4468.079-3.0586-.005-.0857-.0095-.1607-.0122-.2199.2957-.2621 1.6659-.9962 2.6429-.7724.4459.1022.7176.4057.8305.928.5846 2.7038.0774 3.8307-.3302 4.7363-.084.1866-.1633.3629-.2311.5454zm7.3637 4.5725c-.0169.1768-.0358.376-.0618.5959l-.146.4383a.3547.3547 0 0 0-.0182.1077c-.0059.4747-.054.6489-.115.8693-.0634.2292-.1353.4891-.1794 1.0575-.11 1.4143-.8782 2.2267-2.4172 2.5565-1.5155.3251-1.7843-.4968-2.0212-1.2217a6.5824 6.5824 0 0 0-.0769-.2266c-.2154-.5858-.1911-1.4119-.1574-2.5551.0165-.5612-.0249-1.9013-.3302-2.6462.0044-.2932.0106-.5909.019-.8918a.3529.3529 0 0 0-.0153-.1126 1.4927 1.4927 0 0 0-.0439-.208c-.1226-.4283-.4213-.7866-.7797-.9351-.1424-.059-.4038-.1672-.7178-.0869.067-.276.1831-.5875.309-.9249l.0529-.142c.0595-.16.134-.3257.213-.5012.4265-.9476 1.0106-2.2453.3766-5.1772-.2374-1.0981-1.0304-1.6343-2.2324-1.5098-.7207.0746-1.3799.3654-1.7088.5321a5.6716 5.6716 0 0 0-.1958.1041c.0918-1.1064.4386-3.1741 1.7357-4.4823a4.0306 4.0306 0 0 1 .3033-.276.3532.3532 0 0 0 .1447-.0644c.7524-.5706 1.6945-.8506 2.802-.8325.4091.0067.8017.0339 1.1742.081 1.939.3544 3.2439 1.4468 4.0359 2.3827.8143.9623 1.2552 1.9315 1.4312 2.4543-1.3232-.1346-2.2234.1268-2.6797.779-.9926 1.4189.543 4.1729 1.2811 5.4964.1353.2426.2522.4522.2889.5413.2403.5825.5515.9713.7787 1.2552.0696.087.1372.1714.1885.245-.4008.1155-1.1208.3825-1.0552 1.717-.0123.1563-.0423.4469-.0834.8148-.0461.2077-.0702.4603-.0994.7662zm.8905-1.6211c-.0405-.8316.2691-.9185.5967-1.0105a2.8566 2.8566 0 0 0 .135-.0406 1.202 1.202 0 0 0 .1342.103c.5703.3765 1.5823.4213 3.0068.1344-.2016.1769-.5189.3994-.9533.6011-.4098.1903-1.0957.333-1.7473.3636-.7197.0336-1.0859-.0807-1.1721-.151zm.5695-9.2712c-.0059.3508-.0542.6692-.1054 1.0017-.055.3576-.112.7274-.1264 1.1762-.0142.4368.0404.8909.0932 1.3301.1066.887.216 1.8003-.2075 2.7014a3.5272 3.5272 0 0 1-.1876-.3856c-.0527-.1276-.1669-.3326-.3251-.6162-.6156-1.1041-2.0574-3.6896-1.3193-4.7446.3795-.5427 1.3408-.5661 2.1781-.463zm.2284 7.0137a12.3762 12.3762 0 0 0-.0853-.1074l-.0355-.0444c.7262-1.1995.5842-2.3862.4578-3.4385-.0519-.4318-.1009-.8396-.0885-1.2226.0129-.4061.0666-.7543.1185-1.0911.0639-.415.1288-.8443.1109-1.3505.0134-.0531.0188-.1158.0118-.1902-.0457-.4855-.5999-1.938-1.7294-3.253-.6076-.7073-1.4896-1.4972-2.6889-2.0395.5251-.1066 1.2328-.2035 2.0244-.1859 2.0515.0456 3.6746.8135 4.8242 2.2824a.908.908 0 0 1 .0667.1002c.7231 1.3556-.2762 6.2751-2.9867 10.5405zm-8.8166-6.1162c-.025.1794-.3089.4225-.6211.4225a.5821.5821 0 0 1-.0809-.0056c-.1873-.026-.3765-.144-.5059-.3156-.0458-.0605-.1203-.178-.1055-.2844.0055-.0401.0261-.0985.0925-.1488.1182-.0894.3518-.1226.6096-.0867.3163.0441.6426.1938.6113.4186zm7.9305-.4114c.0111.0792-.049.201-.1531.3102-.0683.0717-.212.1961-.4079.2232a.5456.5456 0 0 1-.075.0052c-.2935 0-.5414-.2344-.5607-.3717-.024-.1765.2641-.3106.5611-.352.297-.0414.6111.0088.6356.1851z';

const VARIADIC_SQUARE = { size: 41.25, rx: 8.66 };
const VARIADIC_SQUARES: readonly { x: number; y: number; fill: string }[] = [
  { x: 93.95, y: 93.95, fill: '#65adff' },
  { x: 141.09, y: 93.95, fill: '#c88ef1' },
  { x: 329.66, y: 93.95, fill: '#00c89c' },
  { x: 376.8, y: 93.95, fill: '#00bdf1' },
  { x: 93.95, y: 141.09, fill: '#65adff' },
  { x: 141.09, y: 141.09, fill: '#c88ef1' },
  { x: 329.66, y: 141.09, fill: '#00c89c' },
  { x: 376.8, y: 141.09, fill: '#00bdf1' },
  { x: 93.95, y: 188.23, fill: '#65adff' },
  { x: 141.09, y: 188.23, fill: '#c88ef1' },
  { x: 329.66, y: 188.23, fill: '#00c89c' },
  { x: 376.8, y: 188.23, fill: '#00bdf1' },
  { x: 93.95, y: 235.38, fill: '#65adff' },
  { x: 141.09, y: 235.38, fill: '#c88ef1' },
  { x: 282.52, y: 235.38, fill: '#a8b532' },
  { x: 329.66, y: 235.38, fill: '#00c89c' },
  { x: 93.95, y: 282.52, fill: '#65adff' },
  { x: 141.09, y: 282.52, fill: '#c88ef1' },
  { x: 235.38, y: 282.52, fill: '#ee9138' },
  { x: 282.52, y: 282.52, fill: '#a8b532' },
  { x: 93.95, y: 329.66, fill: '#65adff' },
  { x: 141.09, y: 329.66, fill: '#c88ef1' },
  { x: 188.23, y: 329.66, fill: '#f77f9e' },
  { x: 235.38, y: 329.66, fill: '#ee9138' },
  { x: 93.95, y: 376.8, fill: '#65adff' },
  { x: 141.09, y: 376.8, fill: '#c88ef1' },
  { x: 188.23, y: 376.8, fill: '#f77f9e' },
];

/* ── Syntax-highlighting token helpers (theme-aware GitHub Light / Dark) ── */
const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

/* ── Icons ──────────────────────────────────────────────────────────────── */

function FileIcon() {
  return (
    <svg viewBox="0 0 16 16" aria-hidden="true">
      <path d="M4 2.25h5.25L12.5 5.5v8.25a.75.75 0 0 1-.75.75H4a.75.75 0 0 1-.75-.75V3a.75.75 0 0 1 .75-.75Z" />
      <path d="M9 2.25V5.75h3.5" />
    </svg>
  );
}

function CopyIcon({ done }: { done: boolean }) {
  return done ? (
    <svg viewBox="0 0 16 16" aria-hidden="true">
      <path d="M3 8.5l3.2 3.2L13 4.8" />
    </svg>
  ) : (
    <svg viewBox="0 0 16 16" aria-hidden="true">
      <rect x="5.25" y="5.25" width="8.5" height="8.5" rx="1.75" />
      <path d="M10.75 5.25v-1.5a1.5 1.5 0 0 0-1.5-1.5h-5.5a1.5 1.5 0 0 0-1.5 1.5v5.5a1.5 1.5 0 0 0 1.5 1.5h1.5" />
    </svg>
  );
}

function GitHubIcon() {
  return (
    <svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
      <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
    </svg>
  );
}

function SparklesIcon() {
  return (
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="M9.937 15.5A2 2 0 0 0 8.5 14.063l-6.135-1.582a.5.5 0 0 1 0-.962L8.5 9.936A2 2 0 0 0 9.937 8.5l1.582-6.135a.5.5 0 0 1 .963 0L14.063 8.5A2 2 0 0 0 15.5 9.937l6.135 1.581a.5.5 0 0 1 0 .964L15.5 14.063a2 2 0 0 0-1.437 1.437l-1.582 6.135a.5.5 0 0 1-.963 0z" />
      <path d="M20 3v4" />
      <path d="M22 5h-4" />
      <path d="M4 17v2" />
      <path d="M5 18H3" />
    </svg>
  );
}

function DownArrowIcon() {
  return (
    <svg className="kh-ov-arrow" viewBox="0 0 16 16" aria-hidden="true">
      <path d="M8 2.5v11M3.5 9 8 13.5 12.5 9" />
    </svg>
  );
}

function VariadicMark() {
  return (
    <svg viewBox="90 90 332 332" aria-hidden="true">
      {VARIADIC_SQUARES.map((q) => (
        <rect key={`${q.x},${q.y}`} x={q.x} y={q.y} width={VARIADIC_SQUARE.size} height={VARIADIC_SQUARE.size} rx={VARIADIC_SQUARE.rx} fill={q.fill} />
      ))}
    </svg>
  );
}

/* ── Blueprint chrome ───────────────────────────────────────────────────── */

function StickyAnnouncementBar() {
  return (
    <div className="kh-top-banner" role="region" aria-label="Latest release">
      <a className="kh-top-banner-link" href={NEWS.href}>
        <span className="kh-new-chip">
          <span>New</span>
        </span>
        <span className="kh-top-banner-title">{NEWS.title}</span>
        <span className="kh-top-banner-arrow" aria-hidden="true">
          →
        </span>
      </a>
    </div>
  );
}

function Crosshairs({ bottom = false }: { bottom?: boolean }) {
  return (
    <>
      <span className="kh-xhair kh-xhair-tl" aria-hidden="true" />
      <span className="kh-xhair kh-xhair-tr" aria-hidden="true" />
      {bottom && (
        <>
          <span className="kh-xhair kh-xhair-bl" aria-hidden="true" />
          <span className="kh-xhair kh-xhair-br" aria-hidden="true" />
        </>
      )}
    </>
  );
}

function ThemeToggle() {
  const [dark, setDark] = useState(true);

  useEffect(() => {
    setDark(document.documentElement.classList.contains('dark'));
  }, []);

  function toggle() {
    const next = !document.documentElement.classList.contains('dark');
    document.documentElement.classList.toggle('dark', next);
    document.documentElement.style.colorScheme = next ? 'dark' : 'light';
    try {
      localStorage.setItem('theme', next ? 'dark' : 'light');
    } catch {
      // ignore storage errors
    }
    setDark(next);
  }

  return (
    <button type="button" className="kh-theme" onClick={toggle} aria-label={dark ? 'Switch to light theme' : 'Switch to dark theme'}>
      {dark ? (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <circle cx="12" cy="12" r="4" />
          <path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41" />
        </svg>
      ) : (
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z" />
        </svg>
      )}
    </button>
  );
}

function StarNote() {
  return (
    <svg className="kh-star-note" viewBox="0 0 170 84" fill="none" aria-hidden="true">
      <text x="66" y="62" transform="rotate(-4 66 62)">
        Leave a star!
      </text>
      <path d="M 58 57 C 34 60, 20 36, 20 3" />
      <path d="M 12 14 L 20 3 L 28 15" />
    </svg>
  );
}

function Nav() {
  return (
    <div className="kh-bp-nav-wrap">
      <nav className="ml-nav kh-nav" aria-label="Main">
        <Brand />
        <div className="ml-links kh-links">
          <a href="/docs">Docs</a>
          <a href="/whitepaper" className="kh-nav-hide-sm">
            Whitepaper
          </a>
          <a href="#demo" className="kh-nav-hide-sm">
            Live demo
          </a>
          <a href="#compare" className="kh-nav-hide-sm">
            Compare
          </a>
          <ThemeToggle />
          <span className="kh-star-wrap">
            <a className="star-pill" href={site.repo} aria-label="Star Kyber on GitHub">
              <GitHubIcon />
              <svg className="star-pill-star" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                <path d="M8 .25a.75.75 0 0 1 .673.418l1.882 3.815 4.21.612a.75.75 0 0 1 .416 1.279l-3.046 2.97.719 4.192a.751.751 0 0 1-1.088.791L8 12.347l-3.766 1.98a.75.75 0 0 1-1.088-.79l.72-4.194L.818 6.374a.75.75 0 0 1 .416-1.28l4.21-.611L7.327.668A.75.75 0 0 1 8 .25Zm0 2.445L6.615 5.5a.75.75 0 0 1-.564.41l-3.097.45 2.24 2.184a.75.75 0 0 1 .216.664l-.528 3.084 2.769-1.456a.75.75 0 0 1 .698 0l2.77 1.456-.53-3.084a.75.75 0 0 1 .216-.664l2.24-2.183-3.096-.45a.75.75 0 0 1-.564-.41L8 2.694Z" />
              </svg>
              <span>Star</span>
            </a>
            <StarNote />
          </span>
        </div>
      </nav>
    </div>
  );
}

function CopyAgentPromptButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      className="ml-docs ml-docs-primary kh-agent-primary"
      onClick={() => {
        void navigator.clipboard.writeText(text);
        setCopied(true);
        setTimeout(() => setCopied(false), 1600);
      }}
    >
      {copied ? <CopyIcon done /> : <SparklesIcon />}
      <span className="ml-agent-label">
        <span data-shown={!copied || undefined}>Copy agent prompt</span>
        <span data-shown={copied || undefined} aria-live="polite">
          Copied
        </span>
      </span>
    </button>
  );
}

function CopyAgentPromptLink({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      className="ml-agent"
      onClick={() => {
        void navigator.clipboard.writeText(text);
        setCopied(true);
        setTimeout(() => setCopied(false), 1600);
      }}
    >
      <SparklesIcon />
      <span className="ml-agent-label">
        <span data-shown={!copied || undefined}>Copy agent prompt</span>
        <span data-shown={copied || undefined} aria-live="polite">
          Copied
        </span>
      </span>
    </button>
  );
}

function Install({
  methods,
  centered = false,
  primaryAgentPrompt = false,
}: {
  methods: readonly InstallMethod[];
  centered?: boolean;
  primaryAgentPrompt?: boolean;
}) {
  const [copied, setCopied] = useState(false);
  const [methodAt, setMethodAt] = useState(0);
  const active = methods[methodAt]!;
  const prompt = active.prompt ?? '$';

  return (
    <div className={`ml-install${centered ? ' ml-centered' : ''}`}>
      <div className="ml-big">
        <div className="kh-install-box">
          <div className="kh-install-labels" role="tablist" aria-label="Install method">
            {methods.map((m, i) => (
              <button
                key={m.label}
                type="button"
                role="tab"
                aria-selected={i === methodAt}
                className={i === methodAt ? 'on' : undefined}
                onClick={() => {
                  setMethodAt(i);
                  setCopied(false);
                }}
              >
                {m.label}
              </button>
            ))}
          </div>
          <div className="ml-cmd">
            <span className="ml-dollar">{prompt}</span>
            <span className="kh-cmd-stack">
              {methods.map((m, i) => (
                <span key={m.label} className="kh-cmd-item" data-on={i === methodAt || undefined} aria-hidden={i !== methodAt || undefined}>
                  {m.command}
                </span>
              ))}
            </span>
            <button
              type="button"
              className="ml-copybtn"
              aria-label={copied ? 'Copied' : 'Copy the command'}
              title={copied ? 'Copied' : 'Copy the command'}
              onClick={() => {
                void navigator.clipboard
                  ?.writeText(active.command)
                  .then(() => {
                    setCopied(true);
                    setTimeout(() => setCopied(false), 1400);
                  })
                  .catch(() => {});
              }}
            >
              <CopyIcon done={copied} />
            </button>
          </div>
        </div>
        {primaryAgentPrompt ? (
          <CopyAgentPromptButton text={KYBER_AGENT_PROMPT} />
        ) : (
          <a className="ml-docs ml-docs-primary" href="/docs">
            Read the docs
            <svg viewBox="0 0 16 16" aria-hidden="true">
              <path d="M2.5 8h11M9 3.5 13.5 8 9 12.5" />
            </svg>
          </a>
        )}
      </div>
      {!primaryAgentPrompt && <CopyAgentPromptLink text={KYBER_AGENT_PROMPT} />}
    </div>
  );
}

/* ── Hero + compact capability strip ────────────────────────────────────── */

function GlowingMark() {
  return (
    <svg viewBox="0 0 400 313.15" fill="currentColor" aria-hidden="true" className="kh-bp-mark">
      <defs>
        <filter id="kh-hero-bloom" x="-45%" y="-65%" width="190%" height="230%" colorInterpolationFilters="sRGB">
          <feGaussianBlur in="SourceAlpha" stdDeviation="9" result="near" />
          <feFlood className="kh-bloom-near" />
          <feComposite in2="near" operator="in" result="nearLight" />
          <feGaussianBlur in="SourceAlpha" stdDeviation="24" result="far" />
          <feFlood className="kh-bloom-far" />
          <feComposite in2="far" operator="in" result="farLight" />
          <feMerge>
            <feMergeNode in="farLight" />
            <feMergeNode in="nearLight" />
            <feMergeNode in="SourceGraphic" />
          </feMerge>
        </filter>
      </defs>
      <path className="kyber-mark-light" d={wordmark.mark} filter="url(#kh-hero-bloom)" />
      <path className="kyber-mark-dark" d={wordmark.markDark} filter="url(#kh-hero-bloom)" />
    </svg>
  );
}

function Hero() {
  return (
    <header className="kh-bp-band kh-bp-hero">
      <Crosshairs />
      <div className="kh-bp-bg" aria-hidden="true">
        <div className="kh-bp-grid" />
        <div className="kh-bp-aura" />
      </div>
      <div className="kh-bp-hero-inner">
        <GlowingMark />
        <h1 className="kh-bp-word">Kyber</h1>
        <p className="kh-bp-tagline">{HERO_TAGLINE}</p>
        <div className="kh-hero-actions">
          <Install methods={HOME_INSTALLS} centered primaryAgentPrompt />
        </div>
      </div>
    </header>
  );
}

function WorksWithStrip() {
  return (
    <div className="kh-bp-band kh-bp-works" role="region" aria-label="Supported targets">
      <Crosshairs />
      <span className="kh-bp-works-label">Works with</span>
      <div className="kh-bp-works-list">
        <a href="/docs#setup" className="kh-bp-work">
          <svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
            <path d={POSTGRES_PATH} />
          </svg>
          <span>Postgres 14–19</span>
        </a>
        <a href="/docs#driver" className="kh-bp-work">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <polyline points="4 17 10 11 4 5" />
            <line x1="12" y1="19" x2="20" y2="19" />
          </svg>
          <span>postgres.js</span>
        </a>
        <a href="/docs#typed-sql-imports" className="kh-bp-work">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <polyline points="16 18 22 12 16 6" />
            <polyline points="8 6 2 12 8 18" />
          </svg>
          <span>Reylo .sql</span>
        </a>
        <a href="/docs#read-replicas" className="kh-bp-work">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <rect x="2" y="3" width="20" height="7" rx="2" />
            <rect x="2" y="14" width="20" height="7" rx="2" />
            <line x1="6" y1="6.5" x2="6.01" y2="6.5" />
            <line x1="6" y1="17.5" x2="6.01" y2="17.5" />
          </svg>
          <span>Physical standbys</span>
        </a>
        <a href="/docs#identities-and-rls" className="kh-bp-work">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />
          </svg>
          <span>Postgres RLS</span>
        </a>
      </div>
    </div>
  );
}

/* ── Beat 01: Two framed overview cards ─────────────────────────────────── */

function ExtensionTile() {
  return (
    <span className="kh-prod-tile" aria-hidden="true">
      <svg viewBox="0 0 400 313.15" fill="currentColor" className="kh-prod-svg-mark">
        <path className="kyber-mark-light" d={wordmark.mark} />
        <path className="kyber-mark-dark" d={wordmark.markDark} />
      </svg>
    </span>
  );
}

function DriverTile() {
  return (
    <span className="kh-prod-tile" aria-hidden="true">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" className="kh-prod-svg-driver">
        <polyline points="4 17 10 11 4 5" />
        <line x1="12" y1="19" x2="20" y2="19" />
      </svg>
    </span>
  );
}

function OverviewCards() {
  return (
    <div className="kh-ov-grid">
      <div className="kh-ov-card">
        <div className="kh-ov-card-head">
          <ExtensionTile />
          <h3 className="kh-ov-title">kyber extension</h3>
        </div>
        <p className="kh-ov-body">
          Runs inside vanilla Postgres 14–19. Records each query&apos;s index scans and matches committed WAL tuples in-process, with no fork or sync server.
        </p>
        <pre className="kh-ov-code" aria-hidden="true">
          <span className="kh-ov-line">
            <Kw>create extension</Kw> kyber;
          </span>
          <span className="kh-ov-line">
            <Kw>select</Kw> kyber.<Fn>version</Fn>(); <Cm>-- 0.1.0</Cm>
          </span>
          <span className="kh-ov-line">
            <Cm>-- worker starts on first watch</Cm>
          </span>
        </pre>
        <div className="kh-ov-foot">
          <a href="#invalidation" className="kh-ov-cta kh-ov-stretched">
            <span>Explore how it works</span>
            <DownArrowIcon />
          </a>
        </div>
      </div>

      <div className="kh-ov-card">
        <div className="kh-ov-card-head">
          <DriverTile />
          <h3 className="kh-ov-title">kybersql driver</h3>
        </div>
        <p className="kh-ov-body">
          A drop-in <code>postgres.js</code> 4.1 client with <code>sql.watch</code>. Delivers initial rows and typed <code>added</code>, <code>changed</code>, and <code>removed</code> events.
        </p>
        <pre className="kh-ov-code" aria-hidden="true">
          <span className="kh-ov-line">
            <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;
          </span>
          <span className="kh-ov-line">
            <Kw>const</Kw> q = <Kw>await</Kw> sql.<Fn>watch</Fn><Str>`select * from todos`</Str>;
          </span>
          <span className="kh-ov-line">
            <Kw>for await</Kw> (<Kw>const</Kw> e <Kw>of</Kw> q) console.<Fn>log</Fn>(e.kind, e.row);
          </span>
        </pre>
        <div className="kh-ov-foot">
          <a href="#driver" className="kh-ov-cta kh-ov-stretched">
            <span>Explore the driver</span>
            <DownArrowIcon />
          </a>
        </div>
      </div>
    </div>
  );
}

/* ── Beat 03: Twin schema.sql + live.ts windows (controlled by top switcher) ── */

function WatchPairVisual({ mode }: { mode: 'sql' | 'reylo' }) {
  const [activePop, setActivePop] = useState<'event' | 'query' | null>(null);

  useEffect(() => {
    setActivePop(null);
  }, [mode]);

  return (
    <div className="ml-pair kh-hero-pair">
      <div className="ml-win ml-editor">
        <div className="ml-bar">
          <FileIcon />
          schema.sql
        </div>
        <pre className="kh-code">
          <Kw>create table</Kw> todos ({'\n'}
          {'  '}id <Ty>int</Ty> <Kw>primary key</Kw>,{'\n'}
          {'  '}owner <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
          {'  '}title <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
          {'  '}done <Ty>boolean</Ty> <Kw>not null default false</Kw>{'\n'}
          );{'\n'}
          <Kw>create index on</Kw> todos (owner);
        </pre>
      </div>

      <div className="ml-win ml-under kh-hero-ts">
        <div className="ml-bar">
          <FileIcon />
          live.ts
        </div>

        {mode === 'sql' ? (
          <pre className="kh-code">
            <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
            <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
            {'\n'}
            <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn>&lt;<Ty>Todo</Ty>[]&gt;<Str>`</Str>{'\n'}
            <Str>  select id, title, done from todos</Str>{'\n'}
            <Str>  where owner = </Str>${'{'}owner{'}'}<Str> order by id</Str>{'\n'}
            <Str>`</Str>;{'\n'}
            {'\n'}
            <Cm>{'// hover `event` to inspect its type'}</Cm>{'\n'}
            <Kw>for await</Kw> (<Kw>const</Kw>{' '}
            <span
              className="kh-ref kh-sym"
              tabIndex={0}
              aria-label="event: hover to inspect discriminated union type"
              onMouseEnter={() => setActivePop('event')}
              onMouseLeave={() => setActivePop((p) => (p === 'event' ? null : p))}
              onFocus={() => setActivePop('event')}
              onBlur={() => setActivePop((p) => (p === 'event' ? null : p))}
            >
              event
            </span>{' '}
            <Kw>of</Kw> live) {'{'}{'\n'}
            {'  '}console.<Fn>log</Fn>(event.kind, event.row);{'\n'}
            {'}'}
          </pre>
        ) : (
          <pre className="kh-code">
            <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
            <Kw>import</Kw> listTodos <Kw>from</Kw> <Str>&quot;./list_todos.sql&quot;</Str>;{'\n'}
            <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
            {'\n'}
            <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn>(
            <span
              className="kh-ref"
              tabIndex={0}
              aria-label="listTodos: preview imported SQL"
              onMouseEnter={() => setActivePop('query')}
              onMouseLeave={() => setActivePop((p) => (p === 'query' ? null : p))}
              onFocus={() => setActivePop('query')}
              onBlur={() => setActivePop((p) => (p === 'query' ? null : p))}
            >
              listTodos
            </span>
            , {'{'} owner {'}'});{'\n'}
            {'\n'}
            <Cm>{'// hover `event` to inspect its type'}</Cm>{'\n'}
            <Kw>for await</Kw> (<Kw>const</Kw>{' '}
            <span
              className="kh-ref kh-sym"
              tabIndex={0}
              aria-label="event: hover to inspect discriminated union type"
              onMouseEnter={() => setActivePop('event')}
              onMouseLeave={() => setActivePop((p) => (p === 'event' ? null : p))}
              onFocus={() => setActivePop('event')}
              onBlur={() => setActivePop((p) => (p === 'event' ? null : p))}
            >
              event
            </span>{' '}
            <Kw>of</Kw> live) {'{'}{'\n'}
            {'  '}console.<Fn>log</Fn>(event.kind, event.row);{'\n'}
            {'}'}
          </pre>
        )}

        {activePop === 'query' && mode === 'reylo' && (
          <div className="kh-hover kh-hover-float" role="tooltip">
            <pre className="kh-code">
              <Cm>-- list_todos.sql</Cm>{'\n'}
              <Kw>select</Kw> id, title, done <Kw>from</Kw> todos{'\n'}
              <Kw>where</Kw> owner = :owner <Kw>order by</Kw> id
            </pre>
          </div>
        )}

        {activePop === 'event' && (
          <div className="kh-hover kh-hover-float" role="tooltip">
            <pre className="kh-code">
              <Kw>const</Kw> event:{'\n'}
              {'  '}| {'{'} kind: <Str>&quot;added&quot;</Str>; row: <Ty>Todo</Ty>; newIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}{'\n'}
              {'  '}| {'{'} kind: <Str>&quot;changed&quot;</Str>; row: <Ty>Todo</Ty>; previous: <Ty>Todo</Ty>;{'\n'}
              {'      '}oldIndex: <Ty>number</Ty>; newIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}{'\n'}
              {'  '}| {'{'} kind: <Str>&quot;removed&quot;</Str>; row: <Ty>Todo</Ty>; oldIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}
            </pre>
          </div>
        )}
      </div>
    </div>
  );
}

/* ── Beat 04: Pure Postgres SELECT examples (joins, aggregates, CTEs, window) ── */

function SelectQueriesVisual() {
  const [tab, setTab] = useState<'joins' | 'aggregates' | 'ctes' | 'window'>('joins');

  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        queries.sql
      </div>
      <div className="ml-tabs" role="tablist" aria-label="SQL query examples">
        <button type="button" role="tab" aria-selected={tab === 'joins'} className={tab === 'joins' ? 'on' : undefined} onClick={() => setTab('joins')}>
          Joins
        </button>
        <button type="button" role="tab" aria-selected={tab === 'aggregates'} className={tab === 'aggregates' ? 'on' : undefined} onClick={() => setTab('aggregates')}>
          Aggregates
        </button>
        <button type="button" role="tab" aria-selected={tab === 'ctes'} className={tab === 'ctes' ? 'on' : undefined} onClick={() => setTab('ctes')}>
          CTEs
        </button>
        <button type="button" role="tab" aria-selected={tab === 'window'} className={tab === 'window' ? 'on' : undefined} onClick={() => setTab('window')}>
          Window
        </button>
      </div>
      {tab === 'joins' && (
        <pre className="kh-code kh-pad">
          <Kw>select</Kw> o.id, c.name, o.status, o.total{'\n'}
          <Kw>from</Kw> orders o{'\n'}
          <Kw>join</Kw> customers c <Kw>on</Kw> c.id = o.customer_id{'\n'}
          <Kw>where</Kw> o.org_id = $1{'\n'}
          <Kw>order by</Kw> o.created_at <Kw>desc</Kw>, o.id{'\n'}
          <Kw>limit</Kw> 25;
        </pre>
      )}
      {tab === 'aggregates' && (
        <pre className="kh-code kh-pad">
          <Kw>select</Kw> status,{'\n'}
          {'  '}<Fn>count</Fn>(*) <Kw>as</Kw> orders,{'\n'}
          {'  '}<Fn>sum</Fn>(total) <Kw>as</Kw> revenue{'\n'}
          <Kw>from</Kw> orders{'\n'}
          <Kw>where</Kw> org_id = $1{'\n'}
          <Kw>group by</Kw> status{'\n'}
          <Kw>order by</Kw> status;
        </pre>
      )}
      {tab === 'ctes' && (
        <pre className="kh-code kh-pad">
          <Kw>with</Kw> open_tasks <Kw>as</Kw> ({'\n'}
          {'  '}<Kw>select</Kw> user_id, <Fn>count</Fn>(*) <Kw>as</Kw> open{'\n'}
          {'  '}<Kw>from</Kw> tasks <Kw>where not</Kw> done{'\n'}
          {'  '}<Kw>group by</Kw> user_id{'\n'}
          ){'\n'}
          <Kw>select</Kw> u.id, u.name, <Fn>coalesce</Fn>(t.open, 0) <Kw>as</Kw> open{'\n'}
          <Kw>from</Kw> users u{'\n'}
          <Kw>left join</Kw> open_tasks t <Kw>on</Kw> t.user_id = u.id{'\n'}
          <Kw>where</Kw> u.team_id = $1 <Kw>order by</Kw> u.id;
        </pre>
      )}
      {tab === 'window' && (
        <pre className="kh-code kh-pad">
          <Kw>select</Kw> id, player, score,{'\n'}
          {'  '}<Fn>rank</Fn>() <Kw>over</Kw> (<Kw>order by</Kw> score <Kw>desc</Kw>) <Kw>as</Kw> place{'\n'}
          <Kw>from</Kw> scores{'\n'}
          <Kw>where</Kw> season_id = $1{'\n'}
          <Kw>order by</Kw> score <Kw>desc</Kw>, id{'\n'}
          <Kw>limit</Kw> 50;
        </pre>
      )}
    </div>
  );
}

/* ── Beat 05: WAL matcher terminal trace ────────────────────────────────── */

function WalMatcherVisual() {
  return (
    <div className="ml-win">
      <div className="ml-bar">
        <span className="ml-dots" aria-hidden="true">
          <i />
          <i />
          <i />
        </span>
        postgres · kyber worker
      </div>
      <pre className="kh-code kh-pad kh-term">
        <Cm># recorded read set for sub #1</Cm>{'\n'}
        <span className="tk-dim">plan   </span>index scan todos_owner_idx  owner ∈ [<Str>&apos;ada&apos;</Str>, <Str>&apos;ada&apos;</Str>]{'\n'}
        {'\n'}
        <Cm># commit xid 742 — unrelated owner</Cm>{'\n'}
        <span className="tk-dim">wal    </span>INSERT todos (id=9, owner=<Str>&apos;bob&apos;</Str>){'\n'}
        <span className="tk-dim">match  </span>0 subscriptions touched → <span className="tk-ok">0 reruns</span>{'\n'}
        {'\n'}
        <Cm># commit xid 743 — inside scan range</Cm>{'\n'}
        <span className="tk-dim">wal    </span>UPDATE todos SET done=true WHERE id=1 (owner=<Str>&apos;ada&apos;</Str>){'\n'}
        <span className="tk-dim">match  </span>sub #1 → delta probe key=1 → <span className="tk-ty">changed [0]</span>
      </pre>
    </div>
  );
}

/* ── Beat 06: Postgres roles and RLS ────────────────────────────────────── */

function RlsVisual() {
  return (
    <div className="ml-pair kh-rls-pair">
      <div className="ml-win ml-editor">
        <div className="ml-bar">
          <FileIcon />
          policy.sql
        </div>
        <pre className="kh-code">
          <Kw>alter table</Kw> todos <Kw>enable row level security</Kw>;{'\n'}
          <Kw>create policy</Kw> owner_only <Kw>on</Kw> todos{'\n'}
          {'  '}<Kw>for select to</Kw> authenticated{'\n'}
          {'  '}<Kw>using</Kw> (owner = <Fn>current_setting</Fn>(<Str>&apos;app.user&apos;</Str>, <Kw>true</Kw>));
        </pre>
      </div>
      <div className="ml-win ml-under">
        <div className="ml-bar">
          <FileIcon />
          session.ts
        </div>
        <pre className="kh-code">
          <Kw>const</Kw> user = sql.<Fn>as</Fn>({'{'} {'\n'}
          {'  '}role: <Str>&quot;authenticated&quot;</Str>,{'\n'}
          {'  '}settings: {'{'} <Str>&quot;app.user&quot;</Str>: session.sub {'}'},{'\n'}
          {'}'});{'\n'}
          {'\n'}
          <Kw>await using</Kw> live = <Kw>await</Kw> user.<Fn>watch</Fn>&lt;<Ty>Todo</Ty>[]&gt;<Str>`</Str>{'\n'}
          <Str>  select id, title from todos order by id</Str>{'\n'}
          <Str>`</Str>;{'\n'}
          {'\n'}
          <Kw>for await</Kw> (<Kw>const</Kw> event <Kw>of</Kw> live) console.<Fn>log</Fn>(event.kind, event.row);
        </pre>
      </div>
    </div>
  );
}

/* ── Beat 07: First-party TypeScript driver (postgres.js, Reylo, Replicas) ── */

function DriverVisual() {
  const [tab, setTab] = useState<'swap' | 'reylo' | 'replicas'>('swap');
  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        {tab === 'swap' ? 'db.ts' : tab === 'reylo' ? 'app.ts' : 'client.ts'}
      </div>
      <div className="ml-tabs" role="tablist" aria-label="Driver usage">
        <button type="button" role="tab" aria-selected={tab === 'swap'} className={tab === 'swap' ? 'on' : undefined} onClick={() => setTab('swap')}>
          postgres.js swap
        </button>
        <button type="button" role="tab" aria-selected={tab === 'reylo'} className={tab === 'reylo' ? 'on' : undefined} onClick={() => setTab('reylo')}>
          Reylo .sql
        </button>
        <button type="button" role="tab" aria-selected={tab === 'replicas'} className={tab === 'replicas' ? 'on' : undefined} onClick={() => setTab('replicas')}>
          Replicas &amp; standby
        </button>
      </div>
      {tab === 'swap' && (
        <pre className="ml-code kh-diff">
          <span className="ml-l ml-del" data-g="-">
            <Kw>import</Kw> postgres <Kw>from</Kw> <Str>&quot;postgres&quot;</Str>;
          </span>
          <span className="ml-l ml-add" data-g="+">
            <Kw>import</Kw> postgres <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;
          </span>
          <span className="ml-l" data-g=" ">
            {' '}
          </span>
          <span className="ml-l" data-g=" ">
            <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);
          </span>
          <span className="ml-l" data-g=" ">
            {' '}
          </span>
          <span className="ml-l ml-add" data-g="+">
            <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn><Str>`</Str>
          </span>
          <span className="ml-l ml-add" data-g="+">
            <Str>  select * from todos where owner = </Str>${'{'}me{'}'}<Str> order by id</Str>
          </span>
          <span className="ml-l ml-add" data-g="+">
            <Str>`</Str>;
          </span>
        </pre>
      )}
      {tab === 'reylo' && (
        <pre className="kh-code kh-pad">
          <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
          <Kw>import</Kw> listTodos <Kw>from</Kw> <Str>&quot;./queries/list_todos.sql&quot;</Str>;{'\n'}
          {'\n'}
          <Cm>{'// row type and primary key inferred directly from Postgres'}</Cm>{'\n'}
          <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn>(listTodos, {'{'} owner: <Str>&quot;ada&quot;</Str> {'}'});{'\n'}
          {'\n'}
          <Kw>for await</Kw> (<Kw>const</Kw> event <Kw>of</Kw> live) {'{'}{'\n'}
          {'  '}<Kw>if</Kw> (event.kind === <Str>&quot;added&quot;</Str>) console.<Fn>log</Fn>(event.row.title);{'\n'}
          {'}'}
        </pre>
      )}
      {tab === 'replicas' && (
        <pre className="kh-code kh-pad">
          <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.PRIMARY_URL!, {'{'}{'\n'}
          {'  '}<Cm>{'// reads wait for primary LSN (WAIT FOR LSN on Postgres 19)'}</Cm>{'\n'}
          {'  '}replicas: [process.env.REPLICA_1!, process.env.REPLICA_2!],{'\n'}
          {'  '}<Cm>{'// offload live-query reruns to a PG 16+ physical standby'}</Cm>{'\n'}
          {'  '}watchUrl: process.env.STANDBY_URL!,{'\n'}
          {'}'});
        </pre>
      )}
    </div>
  );
}

/* ── Footer ─────────────────────────────────────────────────────────────── */

function Foot() {
  return (
    <footer className="ml-foot">
      <div className="kh-foot-top">
        <a className="kh-foot-brand" href="/" aria-label="Kyber home">
          <Wordmark className="kh-foot-wordmark" />
        </a>
        <div className="ml-foot-links">
          <a href="/docs">Docs</a>
          <a href="/docs#setup">Setup</a>
          <a href="/docs#recipes">Recipes</a>
          <a href="/whitepaper">Whitepaper</a>
          <a href="/docs#production">Production</a>
          <a href={site.repo}>GitHub</a>
          <a href="https://www.npmjs.com/package/kybersql">npm</a>
          <a href="https://reylo.dev">Reylo</a>
        </div>
      </div>
      <div className="kh-foot-bottom">
        <div className="kh-foot-legal">
          <span className="kh-foot-copy">© 2026 Pullfrog, Inc.</span>
          <span className="kh-foot-sep" aria-hidden="true">
            ·
          </span>
          <span className="kh-foot-license">MIT License</span>
        </div>
        <a className="kh-variadic" href="https://variadic.sh">
          <VariadicMark />A Variadic project
        </a>
      </div>
    </footer>
  );
}

/* ── Main Blueprint Homepage ────────────────────────────────────────────── */

type Beat = {
  id: string;
  topControl?: ReactNode;
  heading: ReactNode;
  note?: ReactNode;
  extraHead?: ReactNode;
  width?: 'code' | 'medium' | 'wide';
  visual: ReactNode;
};

export function HomeLanding() {
  const [demoStatus, setDemoStatus] = useState<DemoStatus>({ state: 'connecting' });
  const [watchMode, setWatchMode] = useState<'sql' | 'reylo'>('sql');

  const beats: Beat[] = [
    {
      id: 'overview',
      heading: 'Kyber has two parts: the kyber extension and the kybersql driver.',
      width: 'wide',
      visual: <OverviewCards />,
    },
    {
      id: 'demo',
      heading: 'Try a live query against Postgres right now.',
      note: (
        <>
          Draw on the left; <code>node tail-prod.ts</code> streams live commits from <code>events</code>.
        </>
      ),
      extraHead: (
        <div className="kh-beat-status-row">
          <span className="kh-demo-status" data-state={demoStatus.state}>
            <i className="kd-dot" aria-hidden="true" />
            {demoStatus.state === 'live'
              ? `Postgres ${demoStatus.pg ?? ''} · kyber ${demoStatus.kyber ?? ''} · GCE us-west2`.trim()
              : demoStatus.state === 'connecting'
                ? 'Connecting to Postgres…'
                : 'Demo backend offline'}
          </span>
        </div>
      ),
      width: 'wide',
      visual: <HeroDemo onStatus={setDemoStatus} />,
    },
    {
      id: 'watch',
      topControl: (
        <div className="kh-beat-switch">
          <div className="kh-seg-switch" role="tablist" aria-label="Query style">
            <button
              type="button"
              role="tab"
              aria-selected={watchMode === 'sql'}
              data-state={watchMode === 'sql' ? 'active' : undefined}
              onClick={() => setWatchMode('sql')}
            >
              SQL
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={watchMode === 'reylo'}
              data-state={watchMode === 'reylo' ? 'active' : undefined}
              onClick={() => setWatchMode('reylo')}
            >
              Reylo
            </button>
          </div>
        </div>
      ),
      heading:
        watchMode === 'sql'
          ? 'Turn any Postgres SELECT into a typed live stream.'
          : 'Watch typed Reylo .sql files with zero hand-written row types.',
      note:
        watchMode === 'sql' ? (
          <>
            Pass a query to <code>sql.watch</code> and iterate typed <code>added</code>, <code>changed</code>, and <code>removed</code> events after every commit that changes its result.
          </>
        ) : (
          <>
            Pass an imported <a href="https://reylo.dev">Reylo</a> <code>.sql</code> query straight to <code>sql.watch</code>. Parameter types, row types, and primary keys carry through automatically.
          </>
        ),
      width: 'code',
      visual: <WatchPairVisual mode={watchMode} />,
    },
    {
      id: 'sql',
      heading: 'Watch joins, aggregates, CTEs, and window functions.',
      note: 'Write plain Postgres SQL — no custom query language, no single-table restrictions, and no client-side join layer.',
      width: 'code',
      visual: <SelectQueriesVisual />,
    },
    {
      id: 'invalidation',
      heading: 'Unrelated writes never rerun your query.',
      note: (
        <>
          The <code>kyber</code> extension records every B-tree scan range a query reads and matches committed WAL tuples inside Postgres, probing only affected keys.
        </>
      ),
      width: 'code',
      visual: <WalMatcherVisual />,
    },
    {
      id: 'rls',
      heading: 'Postgres roles and row-level security run on every rerun.',
      note: (
        <>
          Set a role and session parameters with <code>sql.as(...)</code>. Subscribers sharing an identity share one worker run.
        </>
      ),
      width: 'code',
      visual: <RlsVisual />,
    },
    {
      id: 'driver',
      heading: (
        <>
          Swap one import from <code>postgres.js</code> to add live queries.
        </>
      ),
      note: 'Keep your existing queries and transactions, route reads to LSN-synced replicas, or offload live reruns to a Postgres 16+ physical standby.',
      width: 'code',
      visual: <DriverVisual />,
    },
    {
      id: 'compare',
      heading: 'See how Kyber compares across Postgres live-query approaches.',
      note: (
        <>
          Hover any cross to see why. Read <a href="/docs#alternatives">Alternatives</a> for when another tool fits better.
        </>
      ),
      width: 'wide',
      visual: <CompareTable />,
    },
  ];

  return (
    <div className="ml kh kh-bp-page">
      <StickyAnnouncementBar />
      <Nav />

      <div className="kh-bp-rails">
        <Hero />
        <WorksWithStrip />

        <main className="kh-bp-flow">
          {beats.map((beat, idx) => (
            <section key={beat.id} id={beat.id} className={`kh-bp-band kh-bp-beat kh-beat-${beat.width ?? 'code'}`}>
              <Crosshairs />
              <span className="kh-bp-index" aria-hidden="true">
                {String(idx + 1).padStart(2, '0')}
              </span>
              {beat.topControl}
              <div className="kh-beat-head">
                <h2 className="kh-beat-h">{beat.heading}</h2>
                {beat.note && <p className="kh-beat-note">{beat.note}</p>}
                {beat.extraHead}
              </div>
              <div className="kh-visual">{beat.visual}</div>
            </section>
          ))}
        </main>

        <section className="kh-bp-band kh-bp-end ml-end">
          <Crosshairs bottom />
          <span className="kh-bp-cta-sep" aria-hidden="true" />
          <span className="kh-bp-end-glow" aria-hidden="true" />
          <div className="kh-bp-end-inner">
            <h2>Add live queries to vanilla Postgres</h2>
            <Install methods={HOME_INSTALLS} centered />
          </div>
        </section>
      </div>

      <Foot />
    </div>
  );
}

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
 * multi-method install CTA paired with solid accent "Copy agent prompt",
 * eight top-to-bottom sentence-and-visual beats (`01`–`08`) with full light/dark `.ml-win` parity,
 * and a luminous purple closing CTA band. Zero scroll listeners; no tab turns by itself.
 */

const NEWS = {
  href: '/whitepaper',
  title: 'Introducing Kyber — A reactivity engine for live queries in Postgres',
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
            <span className="ml-dollar kh-prompt-stack" aria-hidden="true">
              {methods.map((m, i) => (
                <span key={m.label} className="kh-prompt-item" data-on={i === methodAt || undefined}>
                  {m.prompt ?? '$'}
                </span>
              ))}
            </span>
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

/* ── Hero ───────────────────────────────────────────────────────────────── */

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

/* ── Beat 06: Works with any language or Postgres driver ─────────────────── */

function AnyDriverVisual() {
  const [tab, setTab] = useState<'sql' | 'python' | 'go' | 'rust'>('sql');
  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        {tab === 'sql' ? 'watch.sql' : tab === 'python' ? 'live.py' : tab === 'go' ? 'main.go' : 'main.rs'}
      </div>
      <div className="ml-tabs" role="tablist" aria-label="Postgres client language">
        <button type="button" role="tab" aria-selected={tab === 'sql'} className={tab === 'sql' ? 'on' : undefined} onClick={() => setTab('sql')}>
          SQL
        </button>
        <button type="button" role="tab" aria-selected={tab === 'python'} className={tab === 'python' ? 'on' : undefined} onClick={() => setTab('python')}>
          Python
        </button>
        <button type="button" role="tab" aria-selected={tab === 'go'} className={tab === 'go' ? 'on' : undefined} onClick={() => setTab('go')}>
          Go
        </button>
        <button type="button" role="tab" aria-selected={tab === 'rust'} className={tab === 'rust' ? 'on' : undefined} onClick={() => setTab('rust')}>
          Rust
        </button>
      </div>
      {tab === 'sql' && (
        <pre className="kh-code kh-pad">
          <Cm>-- 1. subscribe on any connection (returns id, epoch, lease)</Cm>{'\n'}
          <Kw>select</Kw> id, epoch <Kw>from</Kw> kyber.<Fn>subscribe</Fn>({'\n'}
          {'  '}42,{'\n'}
          {'  '}<Str>$$select id, title from todos where owner = $1 order by id$$</Str>,{'\n'}
          {'  '}<Kw>array</Kw>[<Str>&apos;ada&apos;</Str>]{'\n'}
          );{'\n'}
          {'\n'}
          <Cm>-- 2. block for row edits on a dedicated connection</Cm>{'\n'}
          <Kw>select</Kw> seq, sub, body <Kw>from</Kw> kyber.<Fn>next</Fn>(42, 0, 10000, epoch);{'\n'}
          {'\n'}
          <Cm>-- 3. stop the subscription</Cm>{'\n'}
          <Kw>select</Kw> kyber.<Fn>unsubscribe</Fn>(id);
        </pre>
      )}
      {tab === 'python' && (
        <pre className="kh-code kh-pad">
          <Kw>import</Kw> psycopg{'\n'}
          {'\n'}
          <Kw>with</Kw> psycopg.<Fn>connect</Fn>(DATABASE_URL, autocommit=<Kw>True</Kw>) <Kw>as</Kw> conn:{'\n'}
          {'  '}sub_id, epoch = conn.<Fn>execute</Fn>({'\n'}
          {'    '}<Str>&quot;select id, epoch from kyber.subscribe(%s, %s, %s)&quot;</Str>,{'\n'}
          {'    '}(42, <Str>&quot;select id, title from todos where owner = $1 order by id&quot;</Str>, [<Str>&quot;ada&quot;</Str>]),{'\n'}
          {'  '}).<Fn>fetchone</Fn>(){'\n'}
          {'  '}after = 0{'\n'}
          {'  '}<Kw>while True</Kw>:{'\n'}
          {'    '}<Kw>for</Kw> seq, sub, body <Kw>in</Kw> conn.<Fn>execute</Fn>(<Str>&quot;select seq, sub, body from kyber.next(%s, %s, 10000, %s)&quot;</Str>, (42, after, epoch)):{'\n'}
          {'      '}after = seq{'\n'}
          {'      '}<Fn>print</Fn>(body)
        </pre>
      )}
      {tab === 'go' && (
        <pre className="kh-code kh-pad">
          <Kw>var</Kw> subID, epoch <Ty>int64</Ty>{'\n'}
          conn.<Fn>QueryRow</Fn>(ctx,{'\n'}
          {'  '}<Str>&quot;select id, epoch from kyber.subscribe($1, $2, $3)&quot;</Str>,{'\n'}
          {'  '}42, <Str>&quot;select id, title from todos where owner = $1 order by id&quot;</Str>, []<Ty>string</Ty>{'{'}<Str>&quot;ada&quot;</Str>{'}'},{'\n'}
          ).<Fn>Scan</Fn>(&amp;subID, &amp;epoch){'\n'}
          {'\n'}
          <Kw>for</Kw> after := <Ty>int64</Ty>(0); ; {'{'}{'\n'}
          {'  '}rows, _ := conn.<Fn>Query</Fn>(ctx, <Str>&quot;select seq, sub, body from kyber.next($1, $2, 10000, $3)&quot;</Str>, 42, after, epoch){'\n'}
          {'  '}<Kw>for</Kw> rows.<Fn>Next</Fn>() {'{'} <Cm>{'/* apply row edits in body */'}</Cm> {'}'}{'\n'}
          {'}'}
        </pre>
      )}
      {tab === 'rust' && (
        <pre className="kh-code kh-pad">
          <Kw>let</Kw> sub = client.<Fn>query_one</Fn>({'\n'}
          {'  '}<Str>&quot;select id, epoch from kyber.subscribe($1, $2, $3)&quot;</Str>,{'\n'}
          {'  '}&amp;[&amp;42_i64, &amp;<Str>&quot;select id, title from todos where owner = $1 order by id&quot;</Str>, &amp;&amp;[<Str>&quot;ada&quot;</Str>][..]],{'\n'}
          ).<Kw>await</Kw>?;{'\n'}
          <Kw>let</Kw> (epoch, <Kw>mut</Kw> after): (<Ty>i64</Ty>, <Ty>i64</Ty>) = (sub.<Fn>get</Fn>(1), 0);{'\n'}
          <Kw>loop</Kw> {'{'}{'\n'}
          {'  '}<Kw>for</Kw> row <Kw>in</Kw> client.<Fn>query</Fn>(<Str>&quot;select seq, sub, body from kyber.next($1, $2, 10000, $3)&quot;</Str>, &amp;[&amp;42_i64, &amp;after, &amp;epoch]).<Kw>await</Kw>? {'{'}{'\n'}
          {'    '}after = row.<Fn>get</Fn>(0);{'\n'}
          {'    '}<Fn>println!</Fn>(<Str>&quot;{'{}'}&quot;</Str>, row.<Fn>get</Fn>::&lt;_, <Ty>String</Ty>&gt;(2));{'\n'}
          {'  '}{'}'}{'\n'}
          {'}'}
        </pre>
      )}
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
            <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn><Str>`</Str>{'\n'}
            <Str>  select id, title, done from todos</Str>{'\n'}
            <Str>  where owner = </Str>${'{'}owner{'}'}<Str> order by id</Str>{'\n'}
            <Str>`</Str>;{'\n'}
            {'\n'}
            <Cm>{'// hover `event` to inspect its shape'}</Cm>{'\n'}
            <Kw>for await</Kw> (<Kw>const</Kw>{' '}
            <span
              className="kh-ref kh-sym"
              tabIndex={0}
              aria-label="event: hover to inspect diff event shape"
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
            <Cm>{'// hover `event` to inspect its inferred type'}</Cm>{'\n'}
            <Kw>for await</Kw> (<Kw>const</Kw>{' '}
            <span
              className="kh-ref kh-sym"
              tabIndex={0}
              aria-label="event: hover to inspect inferred discriminated union type"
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
          <div className="kh-hover kh-hover-float kh-hover-query" role="tooltip">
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
              {'  '}| {'{'} kind: <Str>&quot;added&quot;</Str>; row: <Ty>{mode === 'reylo' ? 'Todo' : 'Row'}</Ty>; newIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}{'\n'}
              {'  '}| {'{'} kind: <Str>&quot;changed&quot;</Str>; row: <Ty>{mode === 'reylo' ? 'Todo' : 'Row'}</Ty>; previous: <Ty>{mode === 'reylo' ? 'Todo' : 'Row'}</Ty>;{'\n'}
              {'      '}oldIndex: <Ty>number</Ty>; newIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}{'\n'}
              {'  '}| {'{'} kind: <Str>&quot;removed&quot;</Str>; row: <Ty>{mode === 'reylo' ? 'Todo' : 'Row'}</Ty>; oldIndex: <Ty>number</Ty>;{'\n'}
              {'      '}key?: <Ty>unknown</Ty>; txids: <Ty>string</Ty>[] {'}'}
            </pre>
          </div>
        )}
      </div>
    </div>
  );
}

/* ── Beat 04: Reylo-style unified SELECT + live diff event card ─────────── */

function SelectQueriesVisual() {
  const [tab, setTab] = useState<'joins' | 'aggregates' | 'ctes' | 'window'>('joins');

  return (
    <div className="kh-sql-card">
      <div className="kh-sql-tabs" role="tablist" aria-label="SQL query examples">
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

      <div className="kh-sql-row">
        <div className="kh-sql-label">Query</div>
        {tab === 'joins' && (
          <pre className="kh-code">
            <Kw>select</Kw> o.id, c.name, o.status, o.total{'\n'}
            <Kw>from</Kw> orders o{'\n'}
            <Kw>join</Kw> customers c <Kw>on</Kw> c.id = o.customer_id{'\n'}
            <Kw>where</Kw> o.org_id = $1{'\n'}
            <Kw>order by</Kw> o.created_at <Kw>desc</Kw>, o.id{'\n'}
            <Kw>limit</Kw> 25;
          </pre>
        )}
        {tab === 'aggregates' && (
          <pre className="kh-code">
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
          <pre className="kh-code">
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
          <pre className="kh-code">
            <Kw>select</Kw> id, player, score,{'\n'}
            {'  '}<Fn>rank</Fn>() <Kw>over</Kw> (<Kw>order by</Kw> score <Kw>desc</Kw>) <Kw>as</Kw> place{'\n'}
            <Kw>from</Kw> scores{'\n'}
            <Kw>where</Kw> season_id = $1{'\n'}
            <Kw>order by</Kw> score <Kw>desc</Kw>, id{'\n'}
            <Kw>limit</Kw> 50;
          </pre>
        )}
      </div>

      <div className="kh-sql-tray">
        <div className="kh-sql-row">
          <div className="kh-sql-label">After commit</div>
          {tab === 'joins' && (
            <pre className="kh-code">
              <Kw>update</Kw> customers <Kw>set</Kw> name = <Str>&apos;Acme Labs&apos;</Str> <Kw>where</Kw> id = 7;
            </pre>
          )}
          {tab === 'aggregates' && (
            <pre className="kh-code">
              <Kw>insert into</Kw> orders (org_id, status, total) <Kw>values</Kw> ($1, <Str>&apos;paid&apos;</Str>, 250);
            </pre>
          )}
          {tab === 'ctes' && (
            <pre className="kh-code">
              <Kw>update</Kw> tasks <Kw>set</Kw> done = <Kw>true</Kw> <Kw>where</Kw> id = 91;
            </pre>
          )}
          {tab === 'window' && (
            <pre className="kh-code">
              <Kw>update</Kw> scores <Kw>set</Kw> score = 980 <Kw>where</Kw> player = <Str>&apos;ada&apos;</Str>;
            </pre>
          )}
        </div>

        <div className="kh-sql-row">
          <div className="kh-sql-label">Emitted event</div>
          {tab === 'joins' && (
            <pre className="kh-code">
              {'{'} kind: <Str>&quot;changed&quot;</Str>, oldIndex: <Ty>0</Ty>, newIndex: <Ty>0</Ty>,{'\n'}
              {'  '}row: {'{'} id: <Ty>42</Ty>, name: <Str>&quot;Acme Labs&quot;</Str>, status: <Str>&quot;paid&quot;</Str>, total: <Ty>120</Ty> {'}'},{'\n'}
              {'  '}previous: {'{'} id: <Ty>42</Ty>, name: <Str>&quot;Acme&quot;</Str>, status: <Str>&quot;paid&quot;</Str>, total: <Ty>120</Ty> {'}'} {'}'}
            </pre>
          )}
          {tab === 'aggregates' && (
            <pre className="kh-code">
              {'{'} kind: <Str>&quot;changed&quot;</Str>, oldIndex: <Ty>1</Ty>, newIndex: <Ty>1</Ty>,{'\n'}
              {'  '}row: {'{'} status: <Str>&quot;paid&quot;</Str>, orders: <Ty>19</Ty>, revenue: <Ty>4850</Ty> {'}'},{'\n'}
              {'  '}previous: {'{'} status: <Str>&quot;paid&quot;</Str>, orders: <Ty>18</Ty>, revenue: <Ty>4600</Ty> {'}'} {'}'}
            </pre>
          )}
          {tab === 'ctes' && (
            <pre className="kh-code">
              {'{'} kind: <Str>&quot;changed&quot;</Str>, oldIndex: <Ty>2</Ty>, newIndex: <Ty>2</Ty>,{'\n'}
              {'  '}row: {'{'} id: <Ty>3</Ty>, name: <Str>&quot;Ada&quot;</Str>, open: <Ty>4</Ty> {'}'},{'\n'}
              {'  '}previous: {'{'} id: <Ty>3</Ty>, name: <Str>&quot;Ada&quot;</Str>, open: <Ty>5</Ty> {'}'} {'}'}
            </pre>
          )}
          {tab === 'window' && (
            <pre className="kh-code">
              {'{'} kind: <Str>&quot;changed&quot;</Str>, oldIndex: <Ty>2</Ty>, newIndex: <Ty>0</Ty>,{'\n'}
              {'  '}row: {'{'} id: <Ty>12</Ty>, player: <Str>&quot;ada&quot;</Str>, score: <Ty>980</Ty>, place: <Ty>1</Ty> {'}'},{'\n'}
              {'  '}previous: {'{'} id: <Ty>12</Ty>, player: <Str>&quot;ada&quot;</Str>, score: <Ty>840</Ty>, place: <Ty>3</Ty> {'}'} {'}'}
            </pre>
          )}
        </div>
      </div>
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
          <Kw>await using</Kw> live = <Kw>await</Kw> user.<Fn>watch</Fn><Str>`</Str>{'\n'}
          <Str>  select id, title from todos order by id</Str>{'\n'}
          <Str>`</Str>;{'\n'}
          {'\n'}
          <Kw>for await</Kw> (<Kw>const</Kw> event <Kw>of</Kw> live) console.<Fn>log</Fn>(event.kind, event.row);
        </pre>
      </div>
    </div>
  );
}

/* ── Beat 07: First-party TypeScript driver (Replicas, Reylo, postgres.js) ── */

function DriverVisual() {
  const [tab, setTab] = useState<'replicas' | 'reylo' | 'postgres'>('replicas');
  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        {tab === 'replicas' ? 'client.ts' : tab === 'reylo' ? 'app.ts' : 'db.ts'}
      </div>
      <div className="ml-tabs" role="tablist" aria-label="Driver usage">
        <button type="button" role="tab" aria-selected={tab === 'replicas'} className={tab === 'replicas' ? 'on' : undefined} onClick={() => setTab('replicas')}>
          Replicas &amp; standby
        </button>
        <button type="button" role="tab" aria-selected={tab === 'reylo'} className={tab === 'reylo' ? 'on' : undefined} onClick={() => setTab('reylo')}>
          Reylo .sql
        </button>
        <button type="button" role="tab" aria-selected={tab === 'postgres'} className={tab === 'postgres' ? 'on' : undefined} onClick={() => setTab('postgres')}>
          postgres.js API
        </button>
      </div>
      {tab === 'replicas' && (
        <pre className="kh-code kh-pad">
          <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
          {'\n'}
          <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.PRIMARY_URL!, {'{'}{'\n'}
          {'  '}<Cm>{'// reads wait for primary LSN (WAIT FOR LSN on Postgres 19)'}</Cm>{'\n'}
          {'  '}replicas: [process.env.REPLICA_1!, process.env.REPLICA_2!],{'\n'}
          {'  '}<Cm>{'// offload live-query reruns to a PG 16+ physical standby'}</Cm>{'\n'}
          {'  '}watchUrl: process.env.STANDBY_URL!,{'\n'}
          {'}'});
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
      {tab === 'postgres' && (
        <pre className="kh-code kh-pad">
          <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
          <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
          {'\n'}
          <Cm>{'// ordinary postgres.js queries & transactions work as usual'}</Cm>{'\n'}
          <Kw>const</Kw> rows = <Kw>await</Kw> sql<Str>`select * from todos where owner = </Str>${'{'}me{'}'}<Str>`</Str>;{'\n'}
          {'\n'}
          <Cm>{'// add sql.watch wherever a query should stay live'}</Cm>{'\n'}
          <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn><Str>`select * from todos where owner = </Str>${'{'}me{'}'}<Str>`</Str>;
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
  width?: 'code' | 'medium' | 'wide';
  visual: ReactNode;
};

export function HomeLanding() {
  const [demoStatus, setDemoStatus] = useState<DemoStatus>({ state: 'connecting' });
  const [watchMode, setWatchMode] = useState<'sql' | 'reylo'>('sql');

  const beats: Beat[] = [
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
          ? 'Subscribe to a query and get a Firebase-style diff stream.'
          : 'Subscribe to a typed Reylo .sql query and get a diff stream.',
      note:
        watchMode === 'sql' ? (
          <>
            Call <code>sql.watch</code> to stream <code>added</code>, <code>changed</code>, and <code>removed</code> events on every commit. One Postgres connection waits in <code>kyber.next()</code> for batches from the server worker — no sidecar, no custom protocol.
          </>
        ) : (
          <>
            Pass an imported <a href="https://reylo.dev">Reylo</a> <code>.sql</code> query to <code>sql.watch</code> for inferred parameter types, row types, and primary keys. Events stream over one Postgres connection waiting in <code>kyber.next()</code>.
          </>
        ),
      width: 'code',
      visual: <WatchPairVisual mode={watchMode} />,
    },
    {
      id: 'sql',
      heading: (
        <>
          Works with any <code>SELECT</code>.
        </>
      ),
      note: 'Watch joins, aggregates, CTEs, and window functions in plain Postgres SQL — no custom query language, no single-table restrictions, and no client-side join layer.',
      width: 'medium',
      visual: <SelectQueriesVisual />,
    },
    {
      id: 'invalidation',
      heading: 'No polling. No LISTEN/NOTIFY.',
      note: (
        <>
          The <code>kyber</code> extension records every B-tree scan range a query reads and matches committed WAL tuples inside Postgres, rerunning only queries a commit can actually change.
        </>
      ),
      width: 'code',
      visual: <WalMatcherVisual />,
    },
    {
      id: 'rls',
      heading: 'Plays nice with row-level security.',
      note: (
        <>
          Pass a Postgres role and session settings with <code>sql.as(...)</code>. Policies run inside Postgres on every rerun, and subscribers sharing an identity share one worker run.
        </>
      ),
      width: 'code',
      visual: <RlsVisual />,
    },
    {
      id: 'demo',
      heading: 'Try a live query against Postgres right now.',
      note: (
        <>
          Draw on the left; <code>node tail-prod.ts</code> streams live commits from <code>events</code>.
        </>
      ),
      width: 'wide',
      visual: (
        <>
          <HeroDemo onStatus={setDemoStatus} />
          <p className="kh-demo-meta">
            {demoStatus.state === 'live'
              ? `Postgres ${demoStatus.pg ?? ''} · kyber ${demoStatus.kyber ?? ''} · GCE us-west2`.trim()
              : demoStatus.state === 'connecting'
                ? 'Connecting to Postgres…'
                : 'Demo backend offline'}
          </p>
        </>
      ),
    },
    {
      id: 'clients',
      heading: 'Works with any language or driver.',
      note: (
        <>
          Subscribe over plain SQL with <code>kyber.subscribe()</code> and <code>kyber.next()</code> from any Postgres client — no replication protocol, no sidecar. See all ten clients in <a href="/docs#driver-examples">Driver examples</a>.
        </>
      ),
      width: 'code',
      visual: <AnyDriverVisual />,
    },
    {
      id: 'driver',
      heading: (
        <>
          Or use <code>kybersql</code>, the first-party TypeScript driver.
        </>
      ),
      note: (
        <>
          Built on <code>postgres.js</code> 4.1 — decodes Postgres types, manages local row state, routes reads to LSN-synced replicas, and offloads live reruns to a Postgres 16+ physical standby.
        </>
      ),
      width: 'code',
      visual: <DriverVisual />,
    },
    {
      id: 'compare',
      heading: 'See how Kyber compares across Postgres live-query approaches.',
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

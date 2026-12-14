import { useEffect, useState, type ReactNode } from 'react';
import { Brand } from './brand';
import { CompareTable } from './compare-table';
import { HeroDemo, type DemoStatus } from './hero-demo';
import { Wordmark } from './wordmark';
import site from '@/docs.config';
import { KYBER_AGENT_PROMPT } from '@/lib/agent-prompt';
import './home-landing.css';

/* ── Syntax-highlighting token helpers (GitHub Dark palette, matching Shiki) ── */
const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

function FileIcon() {
  return (
    <svg viewBox="0 0 16 16" aria-hidden="true">
      <path d="M4 2.25h5.25L12.5 5.5v8.25a.75.75 0 0 1-.75.75H4a.75.75 0 0 1-.75-.75V3a.75.75 0 0 1 .75-.75Z" />
      <path d="M9 2.25V5.75h3.5" />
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
    <button
      type="button"
      className="kh-theme"
      onClick={toggle}
      aria-label={dark ? 'Switch to light theme' : 'Switch to dark theme'}
    >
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

/** Shown only in the outer right margin on wide viewports (≥1480px) so it never touches the hero code blocks. */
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
    <nav className="ml-nav kh-nav" aria-label="Main">
      <Brand />
      <div className="ml-links kh-links">
        <a href="/docs">Docs</a>
        <a href="/patterns" className="kh-nav-hide-sm">
          Patterns
        </a>
        <a href="/whitepaper" className="kh-nav-hide-sm">
          Whitepaper
        </a>
        <a href="#demo">Live demo</a>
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
  );
}

function InstallRow({ centered = false }: { centered?: boolean }) {
  const [copiedCmd, setCopiedCmd] = useState(false);
  const [copiedAgent, setCopiedAgent] = useState(false);
  const cmd = 'CREATE EXTENSION kyber;';

  return (
    <div className={`ml-install kh-install${centered ? ' ml-centered' : ''}`}>
      <div className="ml-big">
        <div className="ml-box">
          <div className="ml-cmd">
            <span className="ml-dollar">=#</span>
            <span>{cmd}</span>
            <button
              type="button"
              className="ml-copybtn"
              aria-label={copiedCmd ? 'Copied' : 'Copy SQL command'}
              title={copiedCmd ? 'Copied' : 'Copy SQL command'}
              onClick={() => {
                void navigator.clipboard
                  ?.writeText(cmd)
                  .then(() => {
                    setCopiedCmd(true);
                    setTimeout(() => setCopiedCmd(false), 1600);
                  })
                  .catch(() => {});
              }}
            >
              {copiedCmd ? (
                <svg viewBox="0 0 24 24" aria-hidden="true">
                  <path d="M20 6 9 17l-5-5" />
                </svg>
              ) : (
                <svg viewBox="0 0 24 24" aria-hidden="true">
                  <rect width="14" height="14" x="8" y="8" rx="2" />
                  <path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2" />
                </svg>
              )}
            </button>
          </div>
        </div>
        <a className="ml-docs ml-docs-primary" href="/docs">
          Read the docs
          <svg viewBox="0 0 16 16" aria-hidden="true">
            <path d="M2.5 8h11M9 3.5 13.5 8 9 12.5" />
          </svg>
        </a>
      </div>
      <button
        type="button"
        className="ml-agent"
        onClick={() => {
          void navigator.clipboard.writeText(KYBER_AGENT_PROMPT);
          setCopiedAgent(true);
          setTimeout(() => setCopiedAgent(false), 1600);
        }}
      >
        <SparklesIcon />
        <span className="ml-agent-label">
          <span data-shown={!copiedAgent || undefined}>Copy agent prompt</span>
          <span data-shown={copiedAgent || undefined} aria-live="polite">
            Copied
          </span>
        </span>
      </button>
    </div>
  );
}

function Hero() {
  const [heroTab, setHeroTab] = useState<'sql' | 'reylo'>('sql');
  const [activePop, setActivePop] = useState<'event' | 'query' | null>(null);

  return (
    <header className="ml-hero kh-hero-split">
      <div className="ml-hero-words">
        <h1 className="ml-h1">
          <span>Live queries</span> <em>for Postgres</em>
        </h1>
        <p className="ml-lede">
          A Postgres extension that turns any <code>SELECT</code> into a live query. Runs inside vanilla Postgres 14–19 — no sync server, no fork, no polling.
        </p>
        <InstallRow />
      </div>

      {/* Twin overlapping dark windows with subtle SQL / Reylo switcher; hovering `event` reveals its discriminated union */}
      <div className="ml-hero-visual kh-hero-pair">
        <div className="ml-pair">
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
            <div className="ml-bar kh-bar-split">
              <span className="kh-bar-file">
                <FileIcon />
                live.ts
              </span>
              <span className="kh-mode-switch" role="group" aria-label="Query style">
                <button
                  type="button"
                  aria-pressed={heroTab === 'sql'}
                  data-state={heroTab === 'sql' ? 'active' : undefined}
                  onClick={() => {
                    setHeroTab('sql');
                    setActivePop(null);
                  }}
                >
                  SQL
                </button>
                <button
                  type="button"
                  aria-pressed={heroTab === 'reylo'}
                  data-state={heroTab === 'reylo' ? 'active' : undefined}
                  onClick={() => {
                    setHeroTab('reylo');
                    setActivePop(null);
                  }}
                >
                  Reylo
                </button>
              </span>
            </div>

            {heroTab === 'sql' ? (
              <pre className="kh-code">
                <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
                <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
                {'\n'}
                <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn>&lt;<Ty>Todo</Ty>[]&gt;<Str>`</Str>{'\n'}
                <Str>  select id, title, done from todos</Str>{'\n'}
                <Str>  where owner = </Str>${'{'}owner{'}'}<Str> order by id</Str>{'\n'}
                <Str>`</Str>;{'\n'}
                {'\n'}
                <Cm>{'//               👇 hover to see the type'}</Cm>{'\n'}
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
                <Cm>{'//               👇 hover to see the type'}</Cm>{'\n'}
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

            {activePop === 'query' && heroTab === 'reylo' && (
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
      </div>
    </header>
  );
}

function Row({
  n,
  title,
  visual,
  flip = false,
  children,
}: {
  n: number;
  title: ReactNode;
  visual: ReactNode;
  flip?: boolean;
  children: ReactNode;
}) {
  return (
    <section className={flip ? 'ml-row ml-flip' : 'ml-row'}>
      <div className="ml-row-text">
        <span className="ml-num">{String(n).padStart(2, '0')}</span>
        <h2>{title}</h2>
        {children}
      </div>
      <div className="ml-row-visual">{visual}</div>
    </section>
  );
}

/* ── Row 01: Pure Postgres SELECT examples (joins, aggregates, CTEs, window functions) ── */
function SelectQueriesVisual() {
  const [tab, setTab] = useState<'joins' | 'aggregates' | 'ctes' | 'window'>('joins');

  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        queries.sql
      </div>
      <div className="ml-tabs" role="group" aria-label="SQL query examples">
        <button type="button" className={tab === 'joins' ? 'on' : undefined} aria-pressed={tab === 'joins'} onClick={() => setTab('joins')}>
          Joins
        </button>
        <button type="button" className={tab === 'aggregates' ? 'on' : undefined} aria-pressed={tab === 'aggregates'} onClick={() => setTab('aggregates')}>
          Aggregates
        </button>
        <button type="button" className={tab === 'ctes' ? 'on' : undefined} aria-pressed={tab === 'ctes'} onClick={() => setTab('ctes')}>
          CTEs
        </button>
        <button type="button" className={tab === 'window' ? 'on' : undefined} aria-pressed={tab === 'window'} onClick={() => setTab('window')}>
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

/* ── Row 02: Clean WAL matcher terminal trace ── */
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

/* ── Row 03: Postgres roles and RLS ── */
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

/* ── Row 04: First-party TypeScript driver (postgres.js 4.1, Reylo, Replicas) ── */
function DriverVisual() {
  const [tab, setTab] = useState<'swap' | 'reylo' | 'replicas'>('swap');
  return (
    <div className="ml-win">
      <div className="ml-bar">
        <FileIcon />
        {tab === 'swap' ? 'db.ts' : tab === 'reylo' ? 'app.ts' : 'client.ts'}
      </div>
      <div className="ml-tabs" role="group" aria-label="Driver usage">
        <button type="button" className={tab === 'swap' ? 'on' : undefined} aria-pressed={tab === 'swap'} onClick={() => setTab('swap')}>
          postgres.js swap
        </button>
        <button type="button" className={tab === 'reylo' ? 'on' : undefined} aria-pressed={tab === 'reylo'} onClick={() => setTab('reylo')}>
          Reylo .sql
        </button>
        <button type="button" className={tab === 'replicas' ? 'on' : undefined} aria-pressed={tab === 'replicas'} onClick={() => setTab('replicas')}>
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

function CompareSection() {
  return (
    <section id="compare" className="ml-table">
      <h2>Compared with other approaches</h2>
      <p>
        Hover a cross to see why. See <a href="/docs#alternatives">Alternatives</a> for when another tool fits better.
      </p>
      <CompareTable />
    </section>
  );
}

function Foot() {
  return (
    <footer className="ml-foot">
      <a className="kh-foot-brand" href="/" aria-label="Kyber home">
        <Wordmark className="kh-foot-wordmark" />
      </a>
      <div className="ml-foot-links">
        <a href="/docs">Docs</a>
        <a href="/patterns">Patterns</a>
        <a href="/docs#setup">Setup</a>
        <a href="/docs#live-queries">Live queries</a>
        <a href="/whitepaper">Whitepaper</a>
        <a href="/docs#production">Production</a>
        <a href={site.repo}>GitHub</a>
        <a href="https://reylo.dev">Reylo</a>
      </div>
      <span className="ml-license">Released under the MIT License.</span>
    </footer>
  );
}

export function HomeLanding() {
  const [demoStatus, setDemoStatus] = useState<DemoStatus>({ state: 'connecting' });

  return (
    <div className="ml kh">
      <Nav />
      <Hero />

      <section id="demo" className="kh-demo-section" aria-labelledby="demo-heading">
        <header className="kh-demo-head">
          <div className="kh-demo-title-row">
            <h2 id="demo-heading">Try it live</h2>
            <span className="kh-demo-status" data-state={demoStatus.state}>
              <i className="kd-dot" aria-hidden="true" />
              {demoStatus.state === 'live'
                ? `Postgres ${demoStatus.pg ?? ''} · kyber ${demoStatus.kyber ?? ''} · GCE us-west2`.trim()
                : demoStatus.state === 'connecting'
                  ? 'Connecting to Postgres…'
                  : 'Demo backend offline'}
            </span>
          </div>
          <p>
            Draw on the left; <code>node tail-prod.ts</code> streams live changes from <code>events</code>.
          </p>
        </header>
        <HeroDemo onStatus={setDemoStatus} />
      </section>

      <div className="kh-rows">
        <Row n={1} title="Works with any SELECT" visual={<SelectQueriesVisual />}>
          <p>
            Watch joins, aggregates, CTEs, and window functions on vanilla Postgres. Every commit that changes the
            result pushes minimal <code>added</code>, <code>changed</code>, and <code>removed</code> row events.
          </p>
        </Row>

        <Row n={2} title="Smart invalidation, not polling" visual={<WalMatcherVisual />} flip>
          <p>
            The <code>kyber</code> C extension runs inside vanilla Postgres 14–19. It records every B-tree scan range a
            query reads and matches committed WAL tuples in-process, so unrelated writes never rerun the query.
          </p>
        </Row>

        <Row n={3} title="Plays nice with RLS" visual={<RlsVisual />}>
          <p>
            Row-level security policies run inside vanilla Postgres on every rerun. Subscribers sharing a role and
            session settings share one worker run.
          </p>
        </Row>

        <Row n={4} title="First-party TypeScript driver" visual={<DriverVisual />} flip>
          <p>
            Swap one import from <code>postgres.js</code> 4.1 to get live queries alongside your existing queries and
            transactions. Run typed <a href="https://reylo.dev">Reylo</a> <code>.sql</code> imports, route reads to
            LSN-synced replicas, or offload live reruns to a physical standby.
          </p>
        </Row>
      </div>

      <CompareSection />

      <div className="kh-cta-sep" aria-hidden="true" />

      <section className="ml-end">
        <h2>Add live queries to vanilla Postgres</h2>
        <InstallRow centered />
      </section>

      <Foot />
    </div>
  );
}

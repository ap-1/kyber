import { useEffect, useReducer, useRef, useState, type ReactNode } from 'react';
import { COLORS, WIDTHS, swatchStops, useSharedCanvas, type LogRow, type SharedCanvas, type Status } from './shared-canvas.ts';

export type { Status as DemoStatus } from './shared-canvas.ts';

const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

/** Formats a row object the way Node's `console.log(name, row)` prints it. */
function formatRow(row: Record<string, string | number>): string {
  const parts = Object.entries(row).map(([k, v]) => `${k}: ${typeof v === 'string' ? `'${v}'` : v}`);
  return `{ ${parts.join(', ')} }`;
}

/**
 * Formats the live canvas event stream in the exact output shape produced by `examples/draw/tail-prod.ts`
 * (two live queries on `cursors` merged into one stream).
 */
function formatTailOutput(events: LogRow[]): string[] {
  const pens = new Map<string, { color: string; width: number }>();
  const lines: string[] = [];

  for (const ev of events) {
    if (ev.type === 'canvas_cleared') continue;
    const client = ev.client ?? 'peer';
    let pen = pens.get(client);
    if (!pen) {
      pen = {
        color: typeof ev.data.color === 'string' ? ev.data.color : 'purple',
        width: typeof ev.data.width === 'number' ? ev.data.width : 8,
      };
      pens.set(client, pen);
      lines.push(`visitor_joined ${formatRow({ client, color: pen.color, width: pen.width })}`);
    }

    if (ev.type === 'color_changed' && typeof ev.data.color === 'string') {
      if (pen.color !== ev.data.color) {
        pen.color = ev.data.color;
        lines.push(`color_changed ${formatRow({ client, color: pen.color, width: pen.width })}`);
      }
    } else if (ev.type === 'width_changed' && typeof ev.data.width === 'number') {
      if (pen.width !== ev.data.width) {
        pen.width = ev.data.width;
        lines.push(`width_changed ${formatRow({ client, color: pen.color, width: pen.width })}`);
      }
    } else if (ev.type === 'clicked') {
      if (typeof ev.data.color === 'string') pen.color = ev.data.color;
      if (typeof ev.data.width === 'number') pen.width = ev.data.width;
      const x = Number(ev.data.x ?? 0);
      const y = Number(ev.data.y ?? 0);
      const row = formatRow({ client, color: pen.color, width: pen.width, x, y });
      lines.push(`drag_started ${row}`, `drag_ended ${row}`);
    } else if (ev.type === 'drag_started' || ev.type === 'drag_moved' || ev.type === 'drag_ended') {
      if (typeof ev.data.color === 'string') pen.color = ev.data.color;
      if (typeof ev.data.width === 'number') pen.width = ev.data.width;
      const x = Number(ev.data.x ?? 0);
      const y = Number(ev.data.y ?? 0);
      lines.push(`${ev.type} ${formatRow({ client, color: pen.color, width: pen.width, x, y })}`);
    }
  }
  return lines;
}

/** Other visitors' cursors, sized and coloured to each one's pen, re-rendered alone on every frame they move. */
function PeerCursors({ board, isDark }: { board: SharedCanvas; isDark: boolean }) {
  const [, moved] = useReducer((n: number) => n + 1, 0);
  useEffect(() => board.onPeers(moved), [board]);
  return board.peers.map((peer) => {
    const [c0] = swatchStops(peer.color, isDark);
    const size = Math.max(8, peer.size + 2);
    return (
      <span
        key={peer.id}
        className="kd-peer-cursor"
        data-drawing={peer.drawing || undefined}
        aria-hidden="true"
        style={{
          transform: `translate(${peer.x - size / 2}px, ${peer.y - size / 2}px)`,
          width: `${size}px`,
          height: `${size}px`,
          background: c0,
        }}
      />
    );
  });
}

/**
 * The homepage's view of the shared canvas at draw.kybersql.com, split by a single hairline beside a plain
 * monochrome terminal showing the stdout produced by `node tail-prod.ts`.
 */
export function HeroDemo({ onStatus }: { onStatus?: (status: Status) => void }) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const logRef = useRef<HTMLDivElement | null>(null);
  const [tab, setTab] = useState<'terminal' | 'watch' | 'query'>('terminal');
  const [isDark, setIsDark] = useState(true);

  const demoApi =
    (import.meta as unknown as { env?: Record<string, string | undefined> }).env?.VITE_DEMO_API?.replace(/\/$/, '') ??
    'https://draw.kybersql.com/api/demo';
  const drawUrl = demoApi.replace(/\/api\/demo$/, '') || 'https://draw.kybersql.com';
  const board = useSharedCanvas({
    api: demoApi,
    canvasRef,
    dark: isDark,
  });
  const status: Status = board?.status ?? { state: 'connecting' };
  const events = board?.log ?? [];
  const color = board?.color ?? 'purple';
  const width = board?.width ?? 8;
  const hasStrokes = board ? !board.empty : false;
  const outputLines = formatTailOutput(events);

  useEffect(() => {
    const check = () => setIsDark(document.documentElement.classList.contains('dark'));
    check();
    const obs = new MutationObserver(check);
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ['class'] });
    return () => obs.disconnect();
  }, []);

  useEffect(() => {
    onStatus?.(status);
  }, [status]);

  useEffect(() => {
    const el = logRef.current;
    if (el && tab === 'terminal') el.scrollTop = el.scrollHeight;
  }, [outputLines.length, tab]);

  const [activeHex] = swatchStops(color, isDark);

  return (
    <div className="kd-band">
      <div className="kd-draw-grid">
        {/* Left pane: shared canvas with flush hairline toolbar (colors, sizes, viewers, Reset, pop-out) */}
        <section className="kd-draw-pane" aria-label="Drawing canvas">
          <div className="kd-pane-bar">
            <div className="kd-pane-controls">
              <div className="kd-bar-group" role="group" aria-label="Pen color">
                {COLORS.map((c) => {
                  const [c0, c1] = isDark ? c.dark : c.light;
                  return (
                    <button
                      key={c.name}
                      type="button"
                      className="kd-swatch"
                      title={c.label}
                      aria-label={c.label}
                      aria-pressed={color === c.name}
                      style={{ '--swatch': c0, '--swatch-end': c1 } as React.CSSProperties}
                      onClick={() => board?.pickColor(c.name)}
                    />
                  );
                })}
              </div>

              <span className="kd-bar-sep" aria-hidden="true" />

              <div
                className="kd-bar-group"
                role="group"
                aria-label="Pen width"
                style={{ '--pen': activeHex } as React.CSSProperties}
              >
                {WIDTHS.map((w) => (
                  <button
                    key={w}
                    type="button"
                    className="kd-size"
                    title={`${w}px`}
                    aria-label={`${w}px pen`}
                    aria-pressed={width === w}
                    onClick={() => board?.pickWidth(w)}
                  >
                    <i style={{ width: `${Math.max(4, w)}px`, height: `${Math.max(4, w)}px` }} />
                  </button>
                ))}
              </div>
            </div>

            <div className="kd-pane-meta">
              {status.subscribers !== undefined && (
                <span
                  className="kd-viewers"
                  title={status.subscribers === 1 ? '1 viewer' : `${status.subscribers} viewers`}
                >
                  <svg viewBox="0 0 16 16" aria-hidden="true">
                    <path d="M8 3.5C4.6 3.5 2.1 6 1.2 8c.9 2 3.4 4.5 6.8 4.5s5.9-2.5 6.8-4.5c-.9-2-3.4-4.5-6.8-4.5Z" />
                    <circle cx="8" cy="8" r="2.2" />
                  </svg>
                  <span>{status.subscribers.toLocaleString()}</span>
                </span>
              )}

              <button
                type="button"
                className="kd-reset-btn"
                title="Reset shared canvas"
                onClick={() => void board?.clear()}
              >
                <svg viewBox="0 0 24 24" aria-hidden="true">
                  <path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" />
                  <path d="M3 3v5h5" />
                </svg>
                <span>Reset</span>
              </button>

              <a
                className="kd-popout-btn"
                href={drawUrl}
                target="_blank"
                rel="noopener noreferrer"
                title="Open full canvas at draw.kybersql.com"
                aria-label="Open full canvas at draw.kybersql.com"
              >
                <svg viewBox="0 0 24 24" aria-hidden="true">
                  <path d="M15 3h6v6" />
                  <path d="M10 14 21 3" />
                  <path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" />
                </svg>
              </a>
            </div>
          </div>

          <div className="kd-canvas-wrap" data-loaded={board?.loaded || undefined}>
            <canvas ref={canvasRef} className="kd-canvas" />

            {board && <PeerCursors board={board} isDark={isDark} />}

            {board?.loaded && !hasStrokes && (
              <div className="kd-canvas-hint" aria-hidden="true">
                Draw or click to commit rows to Postgres
              </div>
            )}
          </div>
        </section>

        {/* Right pane: live Postgres subscriber, separated by one 1px hairline */}
        <section className="kd-draw-term" aria-label="Live Postgres subscriber">
          <div className="kd-term-tabs" role="tablist" aria-label="Subscriber view">
            <button
              type="button"
              role="tab"
              aria-selected={tab === 'terminal'}
              data-state={tab === 'terminal' ? 'active' : undefined}
              onClick={() => setTab('terminal')}
            >
              node tail-prod.ts
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === 'watch'}
              data-state={tab === 'watch' ? 'active' : undefined}
              onClick={() => setTab('watch')}
            >
              tail-prod.ts
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === 'query'}
              data-state={tab === 'query' ? 'active' : undefined}
              onClick={() => setTab('query')}
            >
              query.sql
            </button>
          </div>

          {tab === 'terminal' && (
            <div ref={logRef} className="kd-draw-log" aria-live="polite">
              <pre className="kd-term-out">
                <span className="kd-term-prompt">$</span> node tail-prod.ts
                {'\n'}
                {outputLines.length > 0 ? (
                  outputLines.join('\n')
                ) : (
                  <span className="kd-term-prompt">
                    {status.state === 'offline' ? 'Reconnecting…' : 'Waiting for events…'}
                  </span>
                )}
              </pre>
            </div>
          )}

          {tab === 'watch' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Kw>import</Kw> postgres, {'{'} <Kw>type</Kw> <Ty>PendingQuery</Ty>, <Kw>type</Kw> <Ty>RowEvent</Ty> {'}'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>; <Cm>{'// augmented postgres.js'}</Cm>{'\n'}
                {'\n'}
                <Kw>interface</Kw> <Ty>Pen</Ty> {'{'}{'\n'}
                {'  '}client: <Ty>string</Ty>;{'\n'}
                {'  '}color: <Ty>string</Ty>;{'\n'}
                {'  '}width: <Ty>number</Ty>;{'\n'}
                {'}'}{'\n'}
                {'\n'}
                <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL); <Cm>{'// driver'}</Cm>{'\n'}
                {'\n'}
                <Kw>const</Kw> drawing = <Fn>sql</Fn>&lt;(<Ty>Pen</Ty> &amp; {'{'} x: <Ty>number</Ty>; y: <Ty>number</Ty> {'}'})[]&gt;<Str>`select client, color, width, x, y from cursors where stroke is not null order by client`</Str>{'\n'}
                <Kw>const</Kw> pens = <Fn>sql</Fn>&lt;<Ty>Pen</Ty>[]&gt;<Str>`select client, color, width from cursors order by client`</Str>{'\n'}
                {'\n'}
                <Kw>async function</Kw> <Fn>log</Fn>&lt;<Ty>R</Ty> <Kw>extends</Kw> <Ty>Pen</Ty>&gt;(query: <Ty>PendingQuery</Ty>&lt;<Ty>R</Ty>[]&gt;, name: (e: <Ty>RowEvent</Ty>&lt;<Ty>R</Ty>&gt;) =&gt; <Ty>string</Ty>) {'{'}{'\n'}
                {'  '}<Kw>for await</Kw> (<Kw>const</Kw> e <Kw>of</Kw> <Kw>await</Kw> query.<Fn>watch</Fn>({'{'} key: (r) =&gt; r.client {'}'})) console.<Fn>log</Fn>(<Fn>name</Fn>(e), e.row);{'\n'}
                {'}'}{'\n'}
                {'\n'}
                <Kw>await</Kw> Promise.<Fn>all</Fn>([ <Cm>{'// two live queries, one stream'}</Cm>{'\n'}
                {'  '}<Fn>log</Fn>(drawing, (e) =&gt; ({'{'} added: <Str>&quot;drag_started&quot;</Str>, changed: <Str>&quot;drag_moved&quot;</Str>, removed: <Str>&quot;drag_ended&quot;</Str> {'}'})[e.kind]),{'\n'}
                {'  '}<Fn>log</Fn>(pens, (e) =&gt;{'\n'}
                {'    '}e.kind === <Str>&quot;added&quot;</Str> ? <Str>&quot;visitor_joined&quot;</Str>{'\n'}
                {'    '}: e.kind === <Str>&quot;removed&quot;</Str> ? <Str>&quot;visitor_left&quot;</Str>{'\n'}
                {'    '}: e.row.color !== e.previous.color ? <Str>&quot;color_changed&quot;</Str>{'\n'}
                {'    '}: <Str>&quot;width_changed&quot;</Str>),{'\n'}
                ]);
              </pre>
            </div>
          )}

          {tab === 'query' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Cm>-- tracked unlogged table written by the canvas</Cm>{'\n'}
                <Kw>create unlogged table</Kw> cursors ({'\n'}
                {'  '}client <Ty>text</Ty> <Kw>primary key</Kw>,{'\n'}
                {'  '}x      <Ty>int</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}y      <Ty>int</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}t      <Ty>bigint</Ty>,{'\n'}
                {'  '}color  <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}width  <Ty>int</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}no     <Ty>bigint</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}stroke <Ty>jsonb</Ty>,{'\n'}
                {'  '}at     <Ty>timestamptz</Ty> <Kw>not null default</Kw> clock_timestamp(){'\n'}
                );{'\n'}
                <Kw>select</Kw> kyber.<Fn>track</Fn>(<Str>&apos;cursors&apos;</Str>);{'\n'}
                {'\n'}
                <Cm>-- live queries watched by tail-prod.ts</Cm>{'\n'}
                <Kw>select</Kw> client, color, width, x, y{'\n'}
                <Kw>from</Kw> cursors{'\n'}
                <Kw>where</Kw> stroke <Kw>is not null</Kw>{'\n'}
                <Kw>order by</Kw> client;{'\n'}
                {'\n'}
                <Kw>select</Kw> client, color, width{'\n'}
                <Kw>from</Kw> cursors{'\n'}
                <Kw>order by</Kw> client;
              </pre>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

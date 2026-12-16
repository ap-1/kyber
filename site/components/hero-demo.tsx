import { useEffect, useReducer, useRef, useState, type ReactNode } from 'react';
import { COLORS, WIDTHS, swatchStops, useSharedCanvas, type EventData, type LogRow, type SharedCanvas, type Status } from './shared-canvas.ts';

export type { Status as DemoStatus } from './shared-canvas.ts';

const CONNECTING_STATUS: Status = { state: 'connecting' };
const EMPTY_LOG: LogRow[] = [];

const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

/** Formats an event's JSON data the way Node's `console.log(type, data)` prints it. */
function formatData(data: EventData): string {
  const entries = Object.entries(data);
  if (entries.length === 0) return '{}';
  return `{ ${entries.map(([k, v]) => `${k}: ${typeof v === 'string' ? `'${v}'` : v}`).join(', ')} }`;
}

interface FormattedLogLine {
  client: string;
  type: string;
  data: string;
}

/**
 * Formats the live canvas event stream in the exact output shape produced by `examples/draw/tail-prod.ts`
 * (`console.log(e.row.client, e.row.type, e.row.data)` on `select client, type, data from events order by id`).
 */
function formatTailOutput(events: LogRow[]): FormattedLogLine[] {
  const lines: FormattedLogLine[] = [];
  for (const ev of events) {
    const client = ev.client ?? 'anon';
    if (ev.type === 'clicked') {
      lines.push({ client, type: 'drag_started', data: formatData(ev.data) });
      lines.push({
        client,
        type: 'drag_ended',
        data: formatData({ x: Number(ev.data.x ?? 0), y: Number(ev.data.y ?? 0) }),
      });
    } else {
      lines.push({ client, type: ev.type, data: formatData(ev.data) });
    }
  }
  return lines;
}

/** Other visitors' cursors: angled multiplayer pointer + pen-down halo + client ID pill. */
function PeerCursors({ board, isDark }: { board: SharedCanvas; isDark: boolean }) {
  const [, moved] = useReducer((n: number) => n + 1, 0);
  useEffect(() => board.onPeers(moved), [board]);
  return board.peers.map((peer) => {
    const [c0] = swatchStops(peer.color, isDark);
    const darkPillText = isDark && peer.color === 'ink';
    return (
      <span
        key={peer.id}
        className="kd-peer-cursor"
        data-drawing={peer.drawing || undefined}
        aria-hidden="true"
        style={
          {
            transform: `translate3d(${peer.x}px, ${peer.y}px, 0)`,
            '--peer-color': c0,
            '--peer-fg': darkPillText ? '#18181b' : '#ffffff',
          } as React.CSSProperties
        }
      >
        {peer.drawing && <span className="kd-peer-ring" />}
        <svg className="kd-peer-arrow" viewBox="0 0 20 20" width="18" height="18">
          <path
            d="M2.2 1.8L16.8 9.2L10.3 11.1L7.8 17.5L2.2 1.8Z"
            fill="var(--peer-color)"
            stroke={isDark ? '#0e0e12' : '#ffffff'}
            strokeWidth="1.6"
            strokeLinejoin="round"
          />
        </svg>
        <span className="kd-peer-tag">{peer.id}</span>
      </span>
    );
  });
}

/**
 * The homepage's view of the shared canvas at draw.kybersql.com, split by a single hairline beside a plain
 * monochrome terminal showing the stdout produced by `node tail-prod.ts`.
 */
export function HeroDemo({ onStatus }: { onStatus?: (status: Status) => void }) {
  const bandRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const logRef = useRef<HTMLDivElement | null>(null);
  const [tab, setTab] = useState<'terminal' | 'watch' | 'query'>('terminal');
  const [isDark, setIsDark] = useState(true);
  const [active, setActive] = useState(false);

  // Defer opening the live Postgres stream until the demo band is near the viewport so initial
  // above-the-fold loads stay free of background SSE/WebSocket traffic.
  useEffect(() => {
    const el = bandRef.current;
    if (!el || typeof IntersectionObserver === 'undefined') {
      setActive(true);
      return;
    }
    const obs = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          setActive(true);
          obs.disconnect();
        }
      },
      { rootMargin: '400px 0px' },
    );
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  const demoApi =
    (import.meta as unknown as { env?: Record<string, string | undefined> }).env?.VITE_DEMO_API?.replace(/\/$/, '') ??
    'https://draw.kybersql.com/api/demo';
  const drawUrl = demoApi.replace(/\/api\/demo$/, '') || 'https://draw.kybersql.com';
  const board = useSharedCanvas({
    api: demoApi,
    canvasRef,
    dark: isDark,
    enabled: active,
  });
  const status: Status = board?.status ?? CONNECTING_STATUS;
  const events = board?.log ?? EMPTY_LOG;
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

  // Holding D draws from the pointer (matching draw.kybersql.com). Capture phase runs before
  const [keyDrawing, setKeyDrawing] = useState(false);

  // Fumadocs's global `d` theme-toggle hotkey so pressing D on the homepage never flips the theme.
  useEffect(() => {
    if (!board) return;
    const isTyping = (target: EventTarget | null) =>
      target instanceof HTMLElement &&
      (target.isContentEditable ||
        ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName) ||
        target.closest('[role="dialog"]') !== null);
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.code !== 'KeyD' || e.metaKey || e.ctrlKey || e.altKey || e.isComposing || isTyping(e.target)) return;
      e.preventDefault();
      e.stopImmediatePropagation();
      if (!e.repeat) {
        setKeyDrawing(true);
        board.press();
      }
    };
    const onKeyUp = (e: KeyboardEvent) => {
      if (e.code === 'KeyD') {
        setKeyDrawing(false);
        board.release();
      }
    };
    const onBlur = () => {
      setKeyDrawing(false);
      board.release();
    };
    window.addEventListener('keydown', onKeyDown, true);
    window.addEventListener('keyup', onKeyUp);
    window.addEventListener('blur', onBlur);
    return () => {
      window.removeEventListener('keydown', onKeyDown, true);
      window.removeEventListener('keyup', onKeyUp);
      window.removeEventListener('blur', onBlur);
    };
  }, [board]);

  const [activeHex] = swatchStops(color, isDark);

  return (
    <div ref={bandRef} className="kd-band">
      <div className="kd-draw-grid">
        {/* Left pane: shared canvas with flush hairline toolbar (colors, sizes, viewers, pop-out) */}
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

            <div className="kd-key-hint" data-active={keyDrawing || undefined} aria-hidden="true">
              Hold <kbd>D</kbd> to draw
            </div>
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
                {status.state === 'offline' ? (
                  'Reconnecting…'
                ) : (
                  <>
                    Streaming events from draw.kybersql.com...
                    {outputLines.map((line, i) => (
                      <span key={i} className="kd-term-line">
                        {'\n'}
                        <span className="kd-term-client">{line.client.padEnd(11)}</span>{' '}
                        <span className="kd-term-type">{line.type.padEnd(13)}</span> {line.data}
                      </span>
                    ))}
                  </>
                )}
              </pre>
            </div>
          )}

          {tab === 'watch' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Kw>import</Kw> {'{ postgres }'} <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>; <Cm>{'// augmented postgres.js'}</Cm>{'\n'}
                {'\n'}
                <Kw>interface</Kw> <Ty>Event</Ty> {'{'}{'\n'}
                {'  '}client: <Ty>string</Ty>;{'\n'}
                {'  '}type: <Ty>string</Ty>;{'\n'}
                {'  '}data: <Ty>any</Ty>;{'\n'}
                {'}'}{'\n'}
                {'\n'}
                <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL); <Cm>{'// driver'}</Cm>{'\n'}
                {'\n'}
                <Kw>const</Kw> events = <Fn>sql</Fn>&lt;<Ty>Event</Ty>[]&gt;<Str>`select client, type, data from events order by id`</Str>{'\n'}
                {'\n'}
                console.<Fn>log</Fn>(<Str>&quot;Streaming events from draw.kybersql.com...&quot;</Str>);{'\n'}
                <Kw>for await</Kw> (<Kw>const</Kw> e <Kw>of</Kw> <Kw>await</Kw> events.<Fn>watch</Fn>()) {'{'} <Cm>{'// live change stream!'}</Cm>{'\n'}
                {'  '}<Kw>if</Kw> (e.kind === <Str>&quot;added&quot;</Str>) console.<Fn>log</Fn>(e.row.client, e.row.type, e.row.data);{'\n'}
                {'}'}
              </pre>
            </div>
          )}

          {tab === 'query' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Cm>-- event log table written by the canvas (keeps newest 5,000)</Cm>{'\n'}
                <Kw>create table</Kw> events ({'\n'}
                {'  '}id     <Ty>bigint</Ty> <Kw>generated always as identity primary key</Kw>,{'\n'}
                {'  '}type   <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}data   <Ty>jsonb</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}client <Ty>text</Ty>,{'\n'}
                {'  '}at     <Ty>timestamptz</Ty> <Kw>not null default</Kw> clock_timestamp(){'\n'}
                );{'\n'}
                {'\n'}
                <Cm>-- live query watched by tail-prod.ts</Cm>{'\n'}
                <Kw>select</Kw> client, type, data{'\n'}
                <Kw>from</Kw> events{'\n'}
                <Kw>order by</Kw> id;
              </pre>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

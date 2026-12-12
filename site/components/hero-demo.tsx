import { useEffect, useReducer, useRef, useState, type ReactNode } from 'react';
import { COLORS, WIDTHS, swatchStops, useSharedCanvas, type EventData, type SharedCanvas, type Status } from './shared-canvas.ts';

export type { Status as DemoStatus } from './shared-canvas.ts';

const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

function formatData(data: EventData): string {
  const entries = Object.entries(data);
  if (entries.length === 0) return '{}';
  return `{ ${entries.map(([k, v]) => `${k}: ${typeof v === 'string' ? `"${v}"` : v}`).join(', ')} }`;
}

/** The homepage's view of the shared canvas at draw.kybersql.com, beside a terminal printing each commit it makes. */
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

export function HeroDemo({ onStatus }: { onStatus?: (status: Status) => void }) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const logRef = useRef<HTMLDivElement | null>(null);
  const [tab, setTab] = useState<'terminal' | 'watch' | 'query'>('terminal');
  const [isDark, setIsDark] = useState(true);

  const demoApi =
    (import.meta as unknown as { env?: Record<string, string | undefined> }).env?.VITE_DEMO_API?.replace(/\/$/, '') ??
    'https://draw.kybersql.com/api/demo';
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
  }, [events.length, tab]);

  const [activeHex] = swatchStops(color, isDark);

  return (
    <div className="kd-win kd-draw-win">
      <div className="kd-draw-grid">
        {/* Left pane: writer (canvas with matching header bar & inset floating pen controls) */}
        <section className="kd-draw-pane" aria-label="Drawing canvas">
          <div className="kd-pane-bar">
            <span className="kd-pane-label">Canvas</span>
            {status.subscribers !== undefined && (
              <span
                className="kd-pane-label kd-pane-muted kd-viewers"
                title={status.subscribers === 1 ? '1 viewer' : `${status.subscribers} viewers`}
              >
                <svg viewBox="0 0 16 16" aria-hidden="true">
                  <path d="M8 3.5C4.6 3.5 2.1 6 1.2 8c.9 2 3.4 4.5 6.8 4.5s5.9-2.5 6.8-4.5c-.9-2-3.4-4.5-6.8-4.5Z" />
                  <circle cx="8" cy="8" r="2.2" />
                </svg>
                {status.subscribers.toLocaleString()}
              </span>
            )}
          </div>

          <div className="kd-canvas-wrap" data-loaded={board?.loaded || undefined}>
            <div className="kd-canvas-tools">
              <div className="kd-draw-group" role="group" aria-label="Pen color">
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

              <div
                className="kd-draw-group"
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

            <canvas ref={canvasRef} className="kd-canvas" />

            {board && <PeerCursors board={board} isDark={isDark} />}

            {board?.loaded && !hasStrokes && (
              <div className="kd-canvas-hint" aria-hidden="true">
                Draw here to commit rows to Postgres
              </div>
            )}
          </div>
        </section>

        {/* Right pane: live Postgres subscriber (node tail-prod.ts | tail-prod.ts | query.sql) */}
        <section className="kd-col kd-col-events kd-draw-term" aria-label="Live Postgres subscriber">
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
              <div className="kd-term-cmd">
                <span className="tk-dim">$</span> node tail-prod.ts
              </div>
              {status.state === 'offline' ? (
                <div className="kd-empty">
                  Reconnecting…
                </div>
              ) : events.length === 0 ? (
                <div className="kd-empty">
                  Waiting for a commit…
                </div>
              ) : (
                <ol className="kd-draw-lines">
                  {events.map((ev) => (
                    <li key={ev.id} className="kd-draw-line">
                      <span className="kd-ev-tx">{ev.txid ? `#${ev.txid}` : ''}</span>
                      <span className="kd-ev-rtt">{ev.rttMs !== undefined ? `${ev.rttMs}ms` : ''}</span>
                      <span className="kd-kind" data-kind="added">added</span>
                      <span className="kd-ev-type" data-accent={ev.type !== 'drag_moved' || undefined}>
                        {ev.type}
                      </span>
                      <span className="kd-ev-data">{formatData(ev.data)}</span>
                    </li>
                  ))}
                </ol>
              )}
            </div>
          )}

          {tab === 'watch' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Kw>import</Kw> postgres <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
                {'\n'}
                <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
                <Kw>await using</Kw> live = <Kw>await</Kw> sql.<Fn>watch</Fn><Str>`</Str>{'\n'}
                <Str>  select id, type, data from events order by id</Str>{'\n'}
                <Str>`</Str>;{'\n'}
                {'\n'}
                <Kw>for await</Kw> (<Kw>const</Kw> e <Kw>of</Kw> live) {'{'}{'\n'}
                {'  '}console.<Fn>log</Fn>(e.txids[0], e.kind, e.row.type, e.row.data);{'\n'}
                {'}'}
              </pre>
            </div>
          )}

          {tab === 'query' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Cm>-- table written by the canvas</Cm>{'\n'}
                <Kw>create table</Kw> events ({'\n'}
                {'  '}id     <Ty>bigint</Ty> <Kw>generated always as identity primary key</Kw>,{'\n'}
                {'  '}type   <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}data   <Ty>jsonb</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}client <Ty>text</Ty>,{'\n'}
                {'  '}at     <Ty>timestamptz</Ty> <Kw>not null default</Kw> clock_timestamp(){'\n'}
                );{'\n'}
                {'\n'}
                <Cm>-- live query watched inside Postgres</Cm>{'\n'}
                <Kw>select</Kw> id, type, data{'\n'}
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

import { useEffect, useReducer, useRef, useState, type ReactNode } from 'react';
import { COLORS, WIDTHS, swatchStops, useSharedCanvas, type LogRow, type SharedCanvas, type Status } from './shared-canvas.ts';

export type { Status as DemoStatus } from './shared-canvas.ts';

const Kw = ({ children }: { children: ReactNode }) => <span className="tk-kw">{children}</span>;
const Fn = ({ children }: { children: ReactNode }) => <span className="tk-fn">{children}</span>;
const Str = ({ children }: { children: ReactNode }) => <span className="tk-str">{children}</span>;
const Ty = ({ children }: { children: ReactNode }) => <span className="tk-ty">{children}</span>;
const Cm = ({ children }: { children: ReactNode }) => <span className="tk-cm">{children}</span>;

interface StrokeEntry {
  color: string;
  width: number;
  points: number;
}

interface CommitBlock {
  batchId: number;
  txid: string;
  ms?: number;
  cleared?: boolean;
  strokes: StrokeEntry[];
}

/**
 * Turns the stream's per-stroke events into the finished-stroke commits `tail-prod.ts` logs when watching `strokes`.
 * Mid-stroke `cursors` updates are folded into the stroke's point count so the terminal matches `node tail-prod.ts`.
 */
function groupStrokeCommits(events: LogRow[]): CommitBlock[] {
  const inFlight = new Map<string, { color: string; width: number; points: number }>();
  const blocks: CommitBlock[] = [];

  const pushStroke = (ev: LogRow, stroke: StrokeEntry) => {
    const prev = blocks[blocks.length - 1];
    if (prev && prev.batchId === ev.batchId && !prev.cleared) {
      prev.strokes.push(stroke);
      if (prev.ms === undefined && ev.rttMs !== undefined) prev.ms = ev.rttMs;
    } else {
      blocks.push({ batchId: ev.batchId, txid: ev.txid ?? '-', ms: ev.rttMs, strokes: [stroke] });
    }
  };

  for (const ev of events) {
    const key = ev.client ?? 'peer';
    if (ev.type === 'canvas_cleared') {
      inFlight.clear();
      blocks.push({ batchId: ev.batchId, txid: ev.txid ?? '-', ms: ev.rttMs, cleared: true, strokes: [] });
    } else if (ev.type === 'clicked') {
      pushStroke(ev, {
        color: String(ev.data.color ?? 'purple'),
        width: Number(ev.data.width ?? 8),
        points: 1,
      });
    } else if (ev.type === 'drag_started') {
      inFlight.set(key, {
        color: String(ev.data.color ?? 'purple'),
        width: Number(ev.data.width ?? 8),
        points: 1,
      });
    } else if (ev.type === 'drag_moved') {
      const s = inFlight.get(key);
      if (s) s.points++;
    } else if (ev.type === 'drag_ended') {
      const s = inFlight.get(key);
      inFlight.delete(key);
      pushStroke(ev, {
        color: s?.color ?? 'purple',
        width: s?.width ?? 8,
        points: (s?.points ?? 1) + 1,
      });
    }
  }
  return blocks;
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
  const blocks = groupStrokeCommits(events);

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
  }, [blocks.length, tab]);

  const [activeHex] = swatchStops(color, isDark);

  const terminalOutput = (() => {
    const lines: string[] = [];
    if (status.state === 'live') {
      lines.push(`Connected to Postgres ${status.pg ?? '19.0'} (draw.kybersql.com · GCE us-west2)`);
      lines.push('Waiting for strokes…');
    } else if (status.state === 'offline') {
      lines.push('Reconnecting…');
    } else {
      lines.push('Connecting to draw.kybersql.com (GCE us-west2)…');
    }
    for (const block of blocks) {
      lines.push('');
      if (block.cleared) {
        lines.push(`xid ${block.txid} · cleared`);
        continue;
      }
      const count = block.strokes.length === 1 ? '1 row' : `${block.strokes.length} rows`;
      const timing = block.ms !== undefined ? ` · ${block.ms}ms` : '';
      lines.push(`xid ${block.txid}${timing} (${count})`);
      for (const s of block.strokes) {
        const what = s.points === 1 ? 'dot' : `${s.points} points`;
        lines.push(`  stroke  ${s.color.padEnd(7)} ${s.width}px · ${what}`);
      }
    }
    return lines.join('\n');
  })();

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
                <span className="kd-term-prompt">$</span> node tail-prod.ts{'\n'}
                {terminalOutput}
              </pre>
            </div>
          )}

          {tab === 'watch' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Kw>import</Kw> postgres <Kw>from</Kw> <Str>&quot;kybersql&quot;</Str>;{'\n'}
                {'\n'}
                <Kw>interface</Kw> <Ty>Stroke</Ty> {'{'}{'\n'}
                {'  '}id: <Ty>number</Ty>;{'\n'}
                {'  '}color: <Ty>string</Ty>;{'\n'}
                {'  '}width: <Ty>number</Ty>;{'\n'}
                {'  '}points: [<Ty>number</Ty>, <Ty>number</Ty>][];{'\n'}
                {'  '}at: <Ty>Date</Ty>;{'\n'}
                {'}'}{'\n'}
                {'\n'}
                <Kw>const</Kw> sql = <Fn>postgres</Fn>(process.env.DATABASE_URL!);{'\n'}
                {'\n'}
                <Kw>const</Kw> t0 = Date.<Fn>now</Fn>();{'\n'}
                <Kw>const</Kw> [{'{'} version, now {'}'}] = <Kw>await</Kw> <Fn>sql</Fn>&lt;{'{'} version: <Ty>string</Ty>; now: <Ty>Date</Ty> {'}'}[]&gt;<Str>`</Str>{'\n'}
                <Str>  select split_part(current_setting(&apos;server_version&apos;), &apos; &apos;, 1) as version,</Str>{'\n'}
                <Str>         clock_timestamp() as now</Str>{'\n'}
                <Str>`</Str>;{'\n'}
                <Kw>const</Kw> skew = (t0 + Date.<Fn>now</Fn>()) / 2 - now.<Fn>getTime</Fn>();{'\n'}
                <Kw>const</Kw> host = <Kw>new</Kw> <Ty>URL</Ty>(process.env.DATABASE_URL!).hostname;{'\n'}
                {'\n'}
                <Kw>const</Kw> strokes = <Kw>await</Kw> <Fn>sql</Fn>&lt;<Ty>Stroke</Ty>[]&gt;<Str>`</Str>{'\n'}
                <Str>  select id, color, width, points, at from strokes order by id</Str>{'\n'}
                <Str>`</Str>.<Fn>watch</Fn>({'{'} key: (s) =&gt; s.id {'}'});{'\n'}
                {'\n'}
                console.<Fn>log</Fn>(<Str>`Connected to Postgres ${'{'}version{'}'} (${'{'}host{'}'} · GCE us-west2)`</Str>);{'\n'}
                console.<Fn>log</Fn>(<Str>&quot;Waiting for strokes…&quot;</Str>);{'\n'}
                {'\n'}
                <Kw>for await</Kw> (<Kw>const</Kw> batch <Kw>of</Kw> strokes.<Fn>batches</Fn>()) {'{'}{'\n'}
                {'  '}<Kw>const</Kw> added = batch.events.<Fn>filter</Fn>((e) =&gt; e.kind === <Str>&quot;added&quot;</Str>);{'\n'}
                {'  '}<Kw>const</Kw> cleared = batch.events.<Fn>filter</Fn>((e) =&gt; e.kind === <Str>&quot;removed&quot;</Str> &amp;&amp; Date.<Fn>now</Fn>() - skew - e.row.at.<Fn>getTime</Fn>() &lt; 60_000);{'\n'}
                {'  '}<Kw>if</Kw> (added.length === 0 &amp;&amp; cleared.length === 0) <Kw>continue</Kw>;{'\n'}
                {'  '}<Kw>const</Kw> xid = batch.txids[0] ?? <Str>&quot;-&quot;</Str>;{'\n'}
                {'  '}<Kw>if</Kw> (cleared.length &gt; 0) console.<Fn>log</Fn>(<Str>`\nxid ${'{'}xid{'}'} · cleared ${'{'}cleared.length === 1 ? &quot;1 stroke&quot; : `${'{'}cleared.length{'}'} strokes`{'}'}`</Str>);{'\n'}
                {'  '}<Kw>if</Kw> (added.length === 0) <Kw>continue</Kw>;{'\n'}
                {'  '}<Kw>const</Kw> ms = Math.<Fn>max</Fn>(1, Math.<Fn>round</Fn>(Date.<Fn>now</Fn>() - skew - added[0]!.row.at.<Fn>getTime</Fn>()));{'\n'}
                {'  '}console.<Fn>log</Fn>(<Str>`\nxid ${'{'}xid{'}'} · ${'{'}ms{'}'}ms (${'{'}added.length === 1 ? &quot;1 row&quot; : `${'{'}added.length{'}'} rows`{'}'})`</Str>);{'\n'}
                {'  '}<Kw>for</Kw> (<Kw>const</Kw> {'{'} row {'}'} <Kw>of</Kw> added) {'{'}{'\n'}
                {'    '}<Kw>const</Kw> what = row.points.length === 1 ? <Str>&quot;dot&quot;</Str> : <Str>`${'{'}row.points.length{'}'} points`</Str>;{'\n'}
                {'    '}console.<Fn>log</Fn>(<Str>`  stroke ${'{'}String(row.id).padEnd(6){'}'} ${'{'}row.color{'}'} ${'{'}row.width{'}'}px · ${'{'}what{'}'}`</Str>);{'\n'}
                {'  '}{'}'}{'\n'}
                {'}'}
              </pre>
            </div>
          )}

          {tab === 'query' && (
            <div className="kd-draw-code">
              <pre className="kh-code">
                <Cm>-- finished strokes (one row per stroke) and live cursors</Cm>{'\n'}
                <Kw>create table</Kw> strokes ({'\n'}
                {'  '}id     <Ty>bigint</Ty> <Kw>generated always as identity primary key</Kw>,{'\n'}
                {'  '}client <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}no     <Ty>bigint</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}color  <Ty>text</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}width  <Ty>int</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}points <Ty>jsonb</Ty> <Kw>not null</Kw>,{'\n'}
                {'  '}at     <Ty>timestamptz</Ty> <Kw>not null default</Kw> clock_timestamp(){'\n'}
                );{'\n'}
                {'\n'}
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
                <Cm>-- live query watched by tail-prod.ts</Cm>{'\n'}
                <Kw>select</Kw> id, color, width, points, at{'\n'}
                <Kw>from</Kw> strokes{'\n'}
                <Kw>order by</Kw> id;
              </pre>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

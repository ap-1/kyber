import { useState, type MouseEvent, type ReactNode } from 'react';
import './how-it-works-charts.css';
import { useTapNote } from './tap-note';
import { wordmark } from './wordmark';

interface CurvePoint {
  x: number;
  base: number;
  kyber: number;
  xLabel: string;
  baseLabel: string;
  kyberLabel: string;
  ratioLabel: string;
}

interface TufteBenchProps {
  title: string;
  sql: ReactNode;
  kpi: string;
  comparison: string;
  xMax: number;
  xTicks: { value: number; label: string }[];
  xAxisTitle: string;
  yMax: number;
  yTicks: { value: number; label: string }[];
  points: CurvePoint[];
  baseName: string;
  kyberName: string;
  baseEndLabel: string;
  kyberEndLabel: string;
  ariaLabel: string;
}

/** Minimalist Hero-KPI + interactive real multi-point Tufte curve benchmark card. */
function TufteBenchCard({
  title,
  sql,
  kpi,
  comparison,
  xMax,
  xTicks,
  xAxisTitle,
  yMax,
  yTicks,
  points,
  baseName,
  kyberName,
  baseEndLabel,
  kyberEndLabel,
  ariaLabel,
}: TufteBenchProps) {
  const [activeIdx, setActiveIdx] = useState<number | null>(null);

  // Exact 1:1 coordinate space matching the right column inside /whitepaper's 664px article width.
  const vw = 416;
  const x0 = 60;
  const x1 = 278;
  const yTop = 20;
  const yBot = 130;
  const xOf = (v: number) => x0 + (v / xMax) * (x1 - x0);
  const yOf = (v: number) => yBot - (v / yMax) * (yBot - yTop);

  const basePts = points.map((p) => `${xOf(p.x).toFixed(1)},${yOf(p.base).toFixed(1)}`).join(' ');
  const kyberPts = points.map((p) => `${xOf(p.x).toFixed(1)},${yOf(p.kyber).toFixed(1)}`).join(' ');
  const last = points[points.length - 1]!;
  const baseEndY = yOf(last.base);
  const kyberEndY = yOf(last.kyber);

  function snapToEvent(e: MouseEvent<SVGSVGElement>) {
    const rect = e.currentTarget.getBoundingClientRect();
    if (rect.width <= 0) return;
    const svgX = ((e.clientX - rect.left) / rect.width) * vw;
    // Ignore hover far out in the right label margin unless near the plot
    if (svgX < x0 - 16 || svgX > x1 + 28) {
      setActiveIdx(null);
      return;
    }
    let best = 0;
    let bestDist = Infinity;
    for (let i = 0; i < points.length; i++) {
      const dist = Math.abs(xOf(points[i]!.x) - svgX);
      if (dist < bestDist) {
        bestDist = dist;
        best = i;
      }
    }
    setActiveIdx(best);
  }

  const active = activeIdx !== null ? points[activeIdx]! : null;
  const activeX = active ? xOf(active.x) : 0;
  const activeLeftPct = active ? (activeX / vw) * 100 : 0;
  const placeLeft = activeIdx !== null && activeIdx >= Math.ceil(points.length / 2);

  return (
    <figure className="kh-card not-prose">
      <figcaption className="kh-card-title">{title}</figcaption>
      <pre className="kh-sql">
        <code>{sql}</code>
      </pre>
      <div className="kh-stage">
        <div className="kh-kpi">
          <div className="kh-kpi-num">{kpi}</div>
          <p className="kh-kpi-desc">{comparison}</p>
        </div>
        <div className="kh-plot-wrap">
          <svg
            className="kh-plot"
            viewBox="0 0 416 172"
            role="img"
            tabIndex={0}
            aria-label={ariaLabel}
            onMouseMove={snapToEvent}
            onMouseLeave={() => setActiveIdx(null)}
            onBlur={() => setActiveIdx(null)}
            onKeyDown={(e) => {
              if (e.key === 'ArrowRight') {
                e.preventDefault();
                setActiveIdx((i) => (i === null ? 0 : Math.min(points.length - 1, i + 1)));
              } else if (e.key === 'ArrowLeft') {
                e.preventDefault();
                setActiveIdx((i) => (i === null ? points.length - 1 : Math.max(0, i - 1)));
              } else if (e.key === 'Escape') {
                setActiveIdx(null);
              }
            }}
          >
            {/* Horizontal gridlines + baseline axis */}
            {yTicks.map((t) => {
              const y = yOf(t.value);
              return (
                <g key={t.value}>
                  <line x1={x0} y1={y} x2={x1} y2={y} className={t.value === 0 ? 'kh-ax-line' : 'kh-ax-grid'} />
                  <text x={x0 - 8} y={y + 3.5} textAnchor="end" className="kh-ax-tick">
                    {t.label}
                  </text>
                </g>
              );
            })}

            {/* Pure numeric X ticks centered on exact coordinates */}
            {xTicks.map((t) => (
              <text key={t.value} x={xOf(t.value)} y={yBot + 18} textAnchor="middle" className="kh-ax-tick">
                {t.label}
              </text>
            ))}
            <text x={(x0 + x1) / 2} y={yBot + 36} textAnchor="middle" className="kh-ax-title">
              {xAxisTitle}
            </text>

            {/* Vertical hover crosshair */}
            {active ? (
              <line x1={activeX} y1={yTop - 4} x2={activeX} y2={yBot} className="kh-crosshair" />
            ) : null}

            {/* Baseline curve (dashed neutral) */}
            <polyline points={basePts} className="kh-line-base" />
            {points.map((p, i) => (
              <circle
                key={`b-${p.x}`}
                cx={xOf(p.x)}
                cy={yOf(p.base)}
                r={activeIdx === i ? 4.25 : 2.75}
                className={activeIdx === i ? 'kh-dot-base kh-dot-active' : 'kh-dot-base'}
              />
            ))}

            {/* Kyber curve (solid accent, drawn above axis & baseline) */}
            <polyline points={kyberPts} className="kh-line-kyber" />
            {points.map((p, i) => (
              <g key={`k-${p.x}`}>
                {activeIdx === i ? (
                  <circle cx={xOf(p.x)} cy={yOf(p.kyber)} r="7.5" className="kh-dot-halo" />
                ) : null}
                <circle
                  cx={xOf(p.x)}
                  cy={yOf(p.kyber)}
                  r={activeIdx === i ? 4.25 : 2.75}
                  className="kh-dot-kyber"
                />
              </g>
            ))}

            {/* Direct endpoint labels — one line, one uniform typographic style */}
            <text x={x1 + 10} y={baseEndY + 4} className="kh-series-lbl">
              {baseEndLabel}
            </text>
            <text x={x1 + 10} y={kyberEndY + 4} className="kh-series-lbl kh-series-lbl-kyber">
              {kyberEndLabel}
            </text>
          </svg>

          {active ? (
            <div
              className={`kh-tip ${placeLeft ? 'kh-tip-left' : 'kh-tip-right'}`}
              style={{ left: `${activeLeftPct.toFixed(1)}%` }}
              role="status"
              aria-live="polite"
            >
              <div className="kh-tip-head">
                <span>{active.xLabel}</span>
                <span className="kh-tip-ratio">{active.ratioLabel}</span>
              </div>
              <div className="kh-tip-row">
                <span className="kh-tip-name kh-tip-name-kyber">{kyberName}</span>
                <strong className="kh-tip-val kh-tip-val-kyber">{active.kyberLabel}</strong>
              </div>
              <div className="kh-tip-row">
                <span className="kh-tip-name">{baseName}</span>
                <span className="kh-tip-val">{active.baseLabel}</span>
              </div>
            </div>
          ) : null}
        </div>
      </div>
    </figure>
  );
}

export function ArchitectureDiagram() {
  return (
    <figure className="kh-fig not-prose">
      <figcaption className="kh-fig-head">
        <span className="kh-fig-title">Inside Postgres: the live-query loop</span>
        <span className="kh-fig-unit">per active database</span>
      </figcaption>
      <div className="kh-svg-wrap">
        <svg
          className="kh-svg kh-svg-wide"
          viewBox="0 0 660 296"
          role="img"
          aria-label="Architecture diagram showing an app server connected over an ordinary Postgres connection via kyber.subscribe() and kyber.next() to a Postgres server containing native Postgres WAL and the nested kyber extension with shared memory and a per-database background worker"
        >
          <defs>
            <marker id="kh-arr" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow" />
            </marker>
            <marker id="kh-arr-a" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow-accent" />
            </marker>
          </defs>

          {/* Outer boundary: Postgres server */}
          <rect x="208" y="8" width="444" height="280" rx="11" className="kh-svg-server" />
          <text x="224" y="28" className="kh-svg-server-label">
            Postgres server
          </text>

          {/* Inner boundary: kyber extension nested inside Postgres */}
          <rect x="220" y="38" width="420" height="170" rx="9" className="kh-svg-ext" />
          <svg
            x="234"
            y="45.5"
            width="60.7"
            height="13.5"
            viewBox={wordmark.viewBox}
            fill="currentColor"
            className="kh-svg-wordmark"
            aria-label="Kyber"
          >
            <path className="kyber-mark-light" d={wordmark.mark} />
            <path className="kyber-mark-dark" d={wordmark.markDark} />
            <path transform={wordmark.wordTransform} d={wordmark.word} />
          </svg>

          {/* App Server (outside Postgres) */}
          <rect x="6" y="96" width="120" height="74" rx="8" className="kh-svg-box" />
          <text x="66" y="125" textAnchor="middle" className="kh-svg-title">
            App server
          </text>
          <text x="66" y="142" textAnchor="middle" className="kh-svg-sub">
            kybersql driver
          </text>
          <text x="66" y="157" textAnchor="middle" className="kh-svg-sub">
            ordinary PG conn
          </text>

          {/* Client PG backend + Shared Memory Queue (inside kyber extension) */}
          <rect x="232" y="96" width="128" height="74" rx="8" className="kh-svg-box" />
          <text x="296" y="125" textAnchor="middle" className="kh-svg-title">
            PG backend + DSM
          </text>
          <text x="296" y="142" textAnchor="middle" className="kh-svg-sub">
            requests &amp; row edits
          </text>
          <text x="296" y="157" textAnchor="middle" className="kh-svg-sub">
            zero WAL written
          </text>

          {/* Background Worker (inside kyber extension) */}
          <rect x="396" y="66" width="232" height="130" rx="8" className="kh-svg-box-accent" />
          <text x="512" y="86" textAnchor="middle" className="kh-svg-title">
            Per-DB background worker
          </text>

          {/* Inner modules */}
          <rect x="410" y="96" width="96" height="42" rx="6" className="kh-svg-box" />
          <text x="458" y="114" textAnchor="middle" className="kh-svg-title">
            Observer
          </text>
          <text x="458" y="129" textAnchor="middle" className="kh-svg-sub">
            index ranges
          </text>

          <rect x="516" y="96" width="98" height="42" rx="6" className="kh-svg-box" />
          <text x="565" y="114" textAnchor="middle" className="kh-svg-title">
            Rerun &amp; delta
          </text>
          <text x="565" y="129" textAnchor="middle" className="kh-svg-sub">
            probes &amp; diffs
          </text>

          <rect x="410" y="146" width="204" height="40" rx="6" className="kh-svg-box" />
          <text x="512" y="164" textAnchor="middle" className="kh-svg-title">
            WAL matcher
          </text>
          <text x="512" y="178" textAnchor="middle" className="kh-svg-sub">
            hash + range tree + keys
          </text>

          {/* Postgres WAL (inside Postgres server, outside kyber extension) */}
          <rect x="396" y="236" width="232" height="40" rx="8" className="kh-svg-box" />
          <text x="512" y="255" textAnchor="middle" className="kh-svg-title">
            Postgres WAL
          </text>
          <text x="512" y="269" textAnchor="middle" className="kh-svg-sub">
            temporary logical replication slot
          </text>

          {/* Arrows */}
          <line x1="126" y1="122" x2="228" y2="122" className="kh-svg-edge" markerEnd="url(#kh-arr)" />
          <text x="167" y="114" textAnchor="middle" className="kh-svg-edge-label">
            subscribe()
          </text>

          <line x1="232" y1="146" x2="130" y2="146" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a)" />
          <text x="167" y="161" textAnchor="middle" className="kh-svg-edge-label">
            next() edits
          </text>

          <line x1="360" y1="133" x2="392" y2="133" className="kh-svg-edge-accent" markerStart="url(#kh-arr-a)" markerEnd="url(#kh-arr-a)" />

          <line x1="512" y1="236" x2="512" y2="200" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a)" />
          <text x="571" y="224" textAnchor="middle" className="kh-svg-edge-label">
            decoded commits
          </text>
        </svg>
        {/* The same diagram stacked top to bottom, for a figure too narrow to read the wide one. */}
        <svg
          className="kh-svg kh-svg-tall"
          viewBox="0 0 300 522"
          role="img"
          aria-label="Architecture diagram showing an app server connected over an ordinary Postgres connection via kyber.subscribe() and kyber.next() to a Postgres server containing native Postgres WAL and the nested kyber extension with shared memory and a per-database background worker"
        >
          <defs>
            <marker id="kh-arr-t" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow" />
            </marker>
            <marker id="kh-arr-a-t" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow-accent" />
            </marker>
          </defs>

          <rect x="4" y="108" width="292" height="408" rx="11" className="kh-svg-server" />
          <text x="16" y="127" className="kh-svg-server-label">
            Postgres server
          </text>

          <rect x="12" y="136" width="276" height="288" rx="9" className="kh-svg-ext" />
          <svg
            x="24"
            y="144"
            width="60.7"
            height="13.5"
            viewBox={wordmark.viewBox}
            fill="currentColor"
            className="kh-svg-wordmark"
            aria-label="Kyber"
          >
            <path className="kyber-mark-light" d={wordmark.mark} />
            <path className="kyber-mark-dark" d={wordmark.markDark} />
            <path transform={wordmark.wordTransform} d={wordmark.word} />
          </svg>

          <rect x="60" y="6" width="180" height="72" rx="8" className="kh-svg-box" />
          <text x="150" y="33" textAnchor="middle" className="kh-svg-title">
            App server
          </text>
          <text x="150" y="50" textAnchor="middle" className="kh-svg-sub">
            kybersql driver
          </text>
          <text x="150" y="65" textAnchor="middle" className="kh-svg-sub">
            ordinary PG conn
          </text>

          <rect x="60" y="166" width="180" height="74" rx="8" className="kh-svg-box" />
          <text x="150" y="195" textAnchor="middle" className="kh-svg-title">
            PG backend + DSM
          </text>
          <text x="150" y="212" textAnchor="middle" className="kh-svg-sub">
            requests &amp; row edits
          </text>
          <text x="150" y="227" textAnchor="middle" className="kh-svg-sub">
            zero WAL written
          </text>

          <rect x="22" y="276" width="256" height="136" rx="8" className="kh-svg-box-accent" />
          <text x="150" y="296" textAnchor="middle" className="kh-svg-title">
            Per-DB background worker
          </text>

          <rect x="32" y="306" width="114" height="44" rx="6" className="kh-svg-box" />
          <text x="89" y="324" textAnchor="middle" className="kh-svg-title">
            Observer
          </text>
          <text x="89" y="339" textAnchor="middle" className="kh-svg-sub">
            index ranges
          </text>

          <rect x="154" y="306" width="114" height="44" rx="6" className="kh-svg-box" />
          <text x="211" y="324" textAnchor="middle" className="kh-svg-title">
            Rerun &amp; delta
          </text>
          <text x="211" y="339" textAnchor="middle" className="kh-svg-sub">
            probes &amp; diffs
          </text>

          <rect x="32" y="358" width="236" height="42" rx="6" className="kh-svg-box" />
          <text x="150" y="376" textAnchor="middle" className="kh-svg-title">
            WAL matcher
          </text>
          <text x="150" y="390" textAnchor="middle" className="kh-svg-sub">
            hash + range tree + keys
          </text>

          <rect x="22" y="462" width="256" height="42" rx="8" className="kh-svg-box" />
          <text x="150" y="481" textAnchor="middle" className="kh-svg-title">
            Postgres WAL
          </text>
          <text x="150" y="495" textAnchor="middle" className="kh-svg-sub">
            temporary logical replication slot
          </text>

          <line x1="132" y1="78" x2="132" y2="162" className="kh-svg-edge" markerEnd="url(#kh-arr-t)" />
          <text x="124" y="97" textAnchor="end" className="kh-svg-edge-label">
            subscribe()
          </text>

          <line x1="168" y1="166" x2="168" y2="82" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a-t)" />
          <text x="176" y="97" className="kh-svg-edge-label">
            next() edits
          </text>

          <line x1="150" y1="244" x2="150" y2="272" className="kh-svg-edge-accent" markerStart="url(#kh-arr-a-t)" markerEnd="url(#kh-arr-a-t)" />

          <line x1="150" y1="462" x2="150" y2="416" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a-t)" />
          <text x="160" y="446" className="kh-svg-edge-label">
            decoded commits
          </text>
        </svg>
      </div>
    </figure>
  );
}

export function MatcherScaleChart() {
  return (
    <TufteBenchCard
      title="Read-set matching CPU per unrelated commit (hash index vs. linear scan)"
      sql={
        <>
          <span className="kh-kw">SELECT</span> id, title <span className="kh-kw">FROM</span> items{' '}
          <span className="kh-kw">WHERE</span> owner = <span className="kh-param">$1</span>{' '}
          <span className="kh-kw">ORDER BY</span> id;
        </>
      }
      kpi="168×"
      comparison="less matching CPU per commit than scanning all 10,000 read sets linearly"
      xMax={10000}
      xTicks={[
        { value: 0, label: '0' },
        { value: 5000, label: '5,000' },
        { value: 10000, label: '10,000' },
      ]}
      xAxisTitle="Active live queries"
      yMax={2.2}
      yTicks={[
        { value: 0, label: '0 ms' },
        { value: 1.0, label: '1.0 ms' },
        { value: 2.0, label: '2.0 ms' },
      ]}
      points={[
        { x: 500, base: 0.057, kyber: 0.012, xLabel: '500 queries', baseLabel: '0.057 ms', kyberLabel: '0.012 ms', ratioLabel: '4.8×' },
        { x: 2000, base: 0.187, kyber: 0.01, xLabel: '2,000 queries', baseLabel: '0.187 ms', kyberLabel: '0.010 ms', ratioLabel: '19×' },
        { x: 4000, base: 0.638, kyber: 0.009, xLabel: '4,000 queries', baseLabel: '0.638 ms', kyberLabel: '0.009 ms', ratioLabel: '71×' },
        { x: 6000, base: 1.166, kyber: 0.011, xLabel: '6,000 queries', baseLabel: '1.17 ms', kyberLabel: '0.011 ms', ratioLabel: '106×' },
        { x: 8000, base: 1.519, kyber: 0.009, xLabel: '8,000 queries', baseLabel: '1.52 ms', kyberLabel: '0.009 ms', ratioLabel: '169×' },
        { x: 10000, base: 2.016, kyber: 0.012, xLabel: '10,000 queries', baseLabel: '2.02 ms', kyberLabel: '0.012 ms', ratioLabel: '168×' },
      ]}
      baseName="Linear scan"
      kyberName="Kyber hash"
      baseEndLabel="Linear scan (2.02 ms)"
      kyberEndLabel="Kyber (0.012 ms)"
      ariaLabel="Read-set matching CPU per unrelated commit measured across 500 to 10,000 active live queries on Postgres 18.7: linear scanning rises from 0.057 ms to 2.02 ms while Kyber hash-indexed matching stays flat near 0.012 ms"
    />
  );
}

export function DeltaPathDiagram() {
  return (
    <figure className="kh-fig not-prose">
      <figcaption className="kh-fig-head">
        <span className="kh-fig-title">The delta path: single-row updates via Postgres&apos;s own executor</span>
        <span className="kh-fig-unit">1 probe per changed key</span>
      </figcaption>
      <div className="kh-svg-wrap">
        <svg
          className="kh-svg kh-svg-wide"
          viewBox="0 0 660 94"
          role="img"
          aria-label="Pipeline diagram: commit updates todos.id = 42, inject WHERE id = 42 into cached query, execute through Postgres executor with RLS and joins, merge row via Postgres sort operators"
        >
          <defs>
            <marker id="kh-arr-d" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow-accent" />
            </marker>
          </defs>

          <rect x="6" y="14" width="136" height="66" rx="8" className="kh-svg-box" />
          <text x="74" y="42" textAnchor="middle" className="kh-svg-title">
            1. Commit
          </text>
          <text x="74" y="60" textAnchor="middle" className="kh-svg-sub">
            todos.id = 42
          </text>

          <rect x="166" y="14" width="146" height="66" rx="8" className="kh-svg-box-accent" />
          <text x="239" y="42" textAnchor="middle" className="kh-svg-title">
            2. Keyed probe
          </text>
          <text x="239" y="60" textAnchor="middle" className="kh-svg-sub">
            + WHERE id = 42
          </text>

          <rect x="336" y="14" width="154" height="66" rx="8" className="kh-svg-box-accent" />
          <text x="413" y="42" textAnchor="middle" className="kh-svg-title">
            3. Postgres executor
          </text>
          <text x="413" y="60" textAnchor="middle" className="kh-svg-sub">
            RLS, joins, TOAST
          </text>

          <rect x="514" y="14" width="140" height="66" rx="8" className="kh-svg-box" />
          <text x="584" y="42" textAnchor="middle" className="kh-svg-title">
            4. Merge &amp; emit
          </text>
          <text x="584" y="60" textAnchor="middle" className="kh-svg-sub">
            PG sort operators
          </text>

          <line x1="142" y1="47" x2="162" y2="47" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d)" />
          <line x1="312" y1="47" x2="332" y2="47" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d)" />
          <line x1="490" y1="47" x2="510" y2="47" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d)" />
        </svg>
        {/* The same four steps stacked top to bottom, for a figure too narrow to read the wide one. */}
        <svg
          className="kh-svg kh-svg-tall"
          viewBox="0 0 300 300"
          role="img"
          aria-label="Pipeline diagram: commit updates todos.id = 42, inject WHERE id = 42 into cached query, execute through Postgres executor with RLS and joins, merge row via Postgres sort operators"
        >
          <defs>
            <marker id="kh-arr-d-t" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow-accent" />
            </marker>
          </defs>

          <rect x="50" y="6" width="200" height="54" rx="8" className="kh-svg-box" />
          <text x="150" y="29" textAnchor="middle" className="kh-svg-title">
            1. Commit
          </text>
          <text x="150" y="46" textAnchor="middle" className="kh-svg-sub">
            todos.id = 42
          </text>

          <rect x="50" y="84" width="200" height="54" rx="8" className="kh-svg-box-accent" />
          <text x="150" y="107" textAnchor="middle" className="kh-svg-title">
            2. Keyed probe
          </text>
          <text x="150" y="124" textAnchor="middle" className="kh-svg-sub">
            + WHERE id = 42
          </text>

          <rect x="50" y="162" width="200" height="54" rx="8" className="kh-svg-box-accent" />
          <text x="150" y="185" textAnchor="middle" className="kh-svg-title">
            3. Postgres executor
          </text>
          <text x="150" y="202" textAnchor="middle" className="kh-svg-sub">
            RLS, joins, TOAST
          </text>

          <rect x="50" y="240" width="200" height="54" rx="8" className="kh-svg-box" />
          <text x="150" y="263" textAnchor="middle" className="kh-svg-title">
            4. Merge &amp; emit
          </text>
          <text x="150" y="280" textAnchor="middle" className="kh-svg-sub">
            PG sort operators
          </text>

          <line x1="150" y1="60" x2="150" y2="80" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d-t)" />
          <line x1="150" y1="138" x2="150" y2="158" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d-t)" />
          <line x1="150" y1="216" x2="150" y2="236" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-d-t)" />
        </svg>
      </div>
    </figure>
  );
}

export function DeltaBenchChart() {
  return (
    <TufteBenchCard
      title="Worker CPU when 1 row changes in an N-row query"
      sql={
        <>
          <span className="kh-kw">SELECT</span> id, title <span className="kh-kw">FROM</span> items{' '}
          <span className="kh-kw">WHERE</span> owner = <span className="kh-param">$1</span>{' '}
          <span className="kh-kw">ORDER BY</span> id;
        </>
      }
      kpi="10.7×"
      comparison="less worker CPU than rerunning all 1,000 rows"
      xMax={1000}
      xTicks={[
        { value: 0, label: '0' },
        { value: 500, label: '500' },
        { value: 1000, label: '1,000' },
      ]}
      xAxisTitle="Rows in result set"
      yMax={680}
      yTicks={[
        { value: 0, label: '0 µs' },
        { value: 300, label: '300 µs' },
        { value: 600, label: '600 µs' },
      ]}
      points={[
        { x: 50, base: 108.3, kyber: 66.8, xLabel: '50 rows', baseLabel: '108 µs', kyberLabel: '67 µs', ratioLabel: '1.6×' },
        { x: 200, base: 204.8, kyber: 52.0, xLabel: '200 rows', baseLabel: '205 µs', kyberLabel: '52 µs', ratioLabel: '3.9×' },
        { x: 400, base: 274.1, kyber: 67.0, xLabel: '400 rows', baseLabel: '274 µs', kyberLabel: '67 µs', ratioLabel: '4.1×' },
        { x: 600, base: 410.7, kyber: 62.3, xLabel: '600 rows', baseLabel: '411 µs', kyberLabel: '62 µs', ratioLabel: '6.6×' },
        { x: 800, base: 539.3, kyber: 39.4, xLabel: '800 rows', baseLabel: '539 µs', kyberLabel: '39 µs', ratioLabel: '13.7×' },
        { x: 1000, base: 631.2, kyber: 59.0, xLabel: '1,000 rows', baseLabel: '631 µs', kyberLabel: '59 µs', ratioLabel: '10.7×' },
      ]}
      baseName="Full rerun"
      kyberName="Kyber probe"
      baseEndLabel="Full rerun (631 µs)"
      kyberEndLabel="Kyber probe (59 µs)"
      ariaLabel="Worker CPU per single-row update measured across 50 to 1,000 rows per query on Postgres 18.7 with a composite (owner, id) index: full reruns rise from 108 microseconds to 631 microseconds while Kyber keyed probes stay flat near 59 microseconds"
    />
  );
}

export function NetworkBytesChart() {
  return (
    <TufteBenchCard
      title="Wire bytes when 1 row changes in an N-row query"
      sql={
        <>
          <span className="kh-kw">SELECT</span> id, title <span className="kh-kw">FROM</span> items{' '}
          <span className="kh-kw">WHERE</span> owner = <span className="kh-param">$1</span>{' '}
          <span className="kh-kw">ORDER BY</span> id;
        </>
      }
      kpi="186×"
      comparison="less network traffic than refetching all 1,000 rows"
      xMax={1000}
      xTicks={[
        { value: 0, label: '0' },
        { value: 500, label: '500' },
        { value: 1000, label: '1,000' },
      ]}
      xAxisTitle="Rows in result set"
      yMax={80}
      yTicks={[
        { value: 0, label: '0 KB' },
        { value: 40, label: '40 KB' },
        { value: 80, label: '80 KB' },
      ]}
      points={[
        { x: 50, base: 3.79, kyber: 0.4, xLabel: '50 rows', baseLabel: '3.8 KB', kyberLabel: '0.40 KB', ratioLabel: '9.4×' },
        { x: 200, base: 15.03, kyber: 0.4, xLabel: '200 rows', baseLabel: '15.0 KB', kyberLabel: '0.40 KB', ratioLabel: '37×' },
        { x: 400, base: 30.07, kyber: 0.4, xLabel: '400 rows', baseLabel: '30.1 KB', kyberLabel: '0.40 KB', ratioLabel: '75×' },
        { x: 600, base: 45.1, kyber: 0.4, xLabel: '600 rows', baseLabel: '45.1 KB', kyberLabel: '0.40 KB', ratioLabel: '112×' },
        { x: 800, base: 60.14, kyber: 0.4, xLabel: '800 rows', baseLabel: '60.1 KB', kyberLabel: '0.40 KB', ratioLabel: '149×' },
        { x: 1000, base: 75.18, kyber: 0.4, xLabel: '1,000 rows', baseLabel: '75.2 KB', kyberLabel: '0.40 KB', ratioLabel: '186×' },
      ]}
      baseName="Full refetch"
      kyberName="Kyber diff"
      baseEndLabel="Full refetch (75 KB)"
      kyberEndLabel="Kyber (0.40 KB)"
      ariaLabel="Server-to-client TCP wire bytes received per matching single-row update across 50 to 1,000 rows per query on Postgres 18.7: refetching the full result rises linearly from 3.8 KB to 75.2 KB while Kyber row diffs stay flat at 0.40 KB"
    />
  );
}

/** Inline superscript footnote reference (`<Fn n={1} />`). Word joiner prevents orphaning onto a new line. */
export function Fn({ n, secondary = false }: { n: number; secondary?: boolean }) {
  return (
    <>
      {'\u2060'}
      <sup className="wp-fn-ref">
        <a id={secondary ? undefined : `fnref-${n}`} href={`#fn-${n}`} aria-label={`Footnote ${n}`}>
          {n}
        </a>
      </sup>
    </>
  );
}

/** Academic footnotes block at the end of the whitepaper. */
export function Footnotes({ children }: { children: ReactNode }) {
  return (
    <section className="wp-footnotes" aria-label="Notes">
      <p className="wp-fn-heading">Notes</p>
      <ol className="wp-fn-list">{children}</ol>
    </section>
  );
}

/** One numbered footnote with a return link back to its callout site. */
export function Footnote({ n, children }: { n: number; children: ReactNode }) {
  return (
    <li id={`fn-${n}`}>
      {children}
      {'\u00A0'}
      <a className="wp-fn-back" href={`#fnref-${n}`} aria-label={`Back to reference ${n}`}>
        ↩
      </a>
    </li>
  );
}

type RwState = 'yes' | 'partial' | 'no' | 'na';
interface RwCell {
  s: RwState;
  note?: string;
}
interface RwRow {
  name: ReactNode;
  plainName: string;
  self?: boolean;
  cells: [RwCell, RwCell, RwCell, RwCell, RwCell];
}

const RW_COLS = ['In PG', 'Any SQL', 'Row diffs', 'PG RLS', 'Browser'] as const;

const RW_ROWS: RwRow[] = [
  {
    name: 'Oracle CQN / SQL Server QN',
    plainName: 'Oracle CQN / SQL Server QN',
    cells: [
      { s: 'na', note: 'In-database inside Oracle or SQL Server, not Postgres' },
      { s: 'no', note: 'Restricted query subsets (indexed-view rules in SQL Server)' },
      { s: 'no', note: 'Invalidation signal only; the application refetches' },
      { s: 'na', note: 'Oracle VPD or SQL Server RLS, not Postgres' },
      { s: 'no', note: 'Server-side refetch' },
    ],
  },
  {
    name: 'Postgres LISTEN / NOTIFY',
    plainName: 'Postgres LISTEN / NOTIFY',
    cells: [
      { s: 'yes', note: 'Built into Postgres' },
      { s: 'yes', note: 'Application chooses which SQL to rerun on each signal' },
      { s: 'no', note: 'Commit-locked signal only (8 KB payload cap)' },
      { s: 'yes', note: 'Evaluated when the application refetches' },
      { s: 'no', note: 'Server-side listener' },
    ],
  },
  {
    name: <code>pg_ivm</code>,
    plainName: 'pg_ivm',
    cells: [
      { s: 'yes', note: 'Postgres C extension' },
      { s: 'no', note: 'Restricted SELECT subset for static materialized views' },
      { s: 'no', note: 'Updates a materialized table synchronously via triggers; no client push' },
      { s: 'no', note: 'Not supported on IVM views' },
      { s: 'na', note: 'In-database materialized view queried via SQL, not a client transport' },
    ],
  },
  {
    name: 'Materialize / Feldera',
    plainName: 'Materialize / Feldera',
    cells: [
      { s: 'no', note: 'Separate stateful streaming cluster' },
      { s: 'yes', note: 'Streaming SQL with full algebraic IVM (Z-sets)' },
      { s: 'yes', note: 'Streams incremental Z-set diffs via SUBSCRIBE' },
      { s: 'no', note: 'No native Postgres RLS evaluation' },
      { s: 'no', note: 'Server-side streams' },
    ],
  },
  {
    name: 'ReadySet / Noria',
    plainName: 'ReadySet / Noria',
    cells: [
      { s: 'no', note: 'External read-cache proxy' },
      { s: 'partial', note: 'Cached SQL subset over partially stateful WAL dataflow' },
      { s: 'no', note: 'Accelerates cached reads rather than pushing live diffs' },
      { s: 'partial', note: 'Limited Postgres RLS support' },
      { s: 'na', note: 'Server-side SQL read-cache proxy, not a browser client' },
    ],
  },
  {
    name: 'Convex',
    plainName: 'Convex',
    cells: [
      { s: 'na', note: 'Own database and TypeScript runtime, not Postgres' },
      { s: 'no', note: 'TypeScript query functions with runtime index-range read sets' },
      { s: 'yes', note: 'Pushes reactive query updates over WebSocket' },
      { s: 'na', note: 'Own database; authorization lives in TypeScript functions' },
      { s: 'yes', note: 'Browser WebSocket client with optimistic updates' },
    ],
  },
  {
    name: 'Supabase Postgres Changes',
    plainName: 'Supabase Postgres Changes',
    cells: [
      { s: 'no', note: 'External Elixir Realtime cluster' },
      { s: 'no', note: 'Single-table column filters' },
      { s: 'partial', note: 'Streams single-table row changes rather than query diffs' },
      { s: 'yes', note: 'Evaluates RLS per subscriber per event on one thread' },
      { s: 'yes', note: 'Browser WebSocket client' },
    ],
  },
  {
    name: 'Electric',
    plainName: 'Electric',
    cells: [
      { s: 'no', note: 'External Elixir service serving CDN-cacheable HTTP shape logs' },
      { s: 'no', note: 'Single-table Shapes (WHERE + subqueries); joins run client-side (e.g. TanStack DB)' },
      { s: 'partial', note: 'Streams incremental shape row changes rather than arbitrary query diffs' },
      { s: 'no', note: 'Access control lives in an auth proxy in front of shape endpoints' },
      { s: 'yes', note: 'HTTP shape sync into browser stores (often paired with TanStack DB for local queries and optimistic UI)' },
    ],
  },
  {
    name: 'Rocicorp Zero',
    plainName: 'Rocicorp Zero',
    cells: [
      { s: 'no', note: 'External zero-cache service with a SQLite replica beside Postgres' },
      { s: 'no', note: 'Queries are written in ZQL (TypeScript query builder), not SQL' },
      { s: 'yes', note: 'Streams incremental ZQL query diffs from zero-cache over WebSocket' },
      { s: 'no', note: 'Access control lives in backend query and mutator endpoints' },
      { s: 'yes', note: 'Built-in client store with local ZQL queries and optimistic mutators' },
    ],
  },
  {
    name: 'Hasura Live Queries',
    plainName: 'Hasura Live Queries',
    cells: [
      { s: 'no', note: 'External GraphQL server' },
      { s: 'no', note: 'GraphQL subscriptions (cohort-batched 1 s poll default)' },
      { s: 'yes', note: 'Pushes subscription updates over WebSocket' },
      { s: 'no', note: 'Uses Hasura permission rules' },
      { s: 'yes', note: 'Browser GraphQL WebSocket client' },
    ],
  },
  {
    name: 'Neon Realtime',
    plainName: 'Neon Realtime',
    cells: [
      { s: 'no', note: 'Managed live-query service on Neon' },
      { s: 'yes', note: 'Deterministic read-only SQL' },
      { s: 'yes', note: 'Streams live query diffs' },
      { s: 'no', note: 'Server-sealed capability tokens; Postgres RLS unsupported' },
      { s: 'yes', note: 'Browser client with optimistic UI' },
    ],
  },
  {
    name: <strong>Kyber</strong>,
    plainName: 'Kyber',
    self: true,
    cells: [
      { s: 'yes', note: 'Standard C extension inside Postgres 14–19' },
      { s: 'yes', note: 'Any deterministic SELECT (joins, aggregates, CTEs, windows)' },
      { s: 'yes', note: 'Runtime read sets + checked probes; row-level diffs over SQL' },
      { s: 'yes', note: 'Per-subscriber role, session settings, and RLS inside Postgres' },
      { s: 'no', note: 'Server-side by design (SQL / kybersql); backend fans out to clients' },
    ],
  },
];

function RwGlyph({ state }: { state: RwState }) {
  if (state === 'yes') {
    return (
      <svg className="kh-rw-ico" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="2.1" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <path d="M3.25 8.5 6.5 11.75 12.75 4.5" />
      </svg>
    );
  }
  if (state === 'partial') {
    return (
      <svg className="kh-rw-ico" viewBox="0 0 16 16" fill="none" aria-hidden="true">
        <circle cx="8" cy="8" r="5.25" stroke="currentColor" strokeWidth="1.5" />
        <path d="M8 2.75A5.25 5.25 0 0 0 8 13.25Z" fill="currentColor" />
      </svg>
    );
  }
  if (state === 'no') {
    return (
      <svg className="kh-rw-ico" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <path d="M4.25 4.25 11.75 11.75M11.75 4.25 4.25 11.75" />
      </svg>
    );
  }
  return (
    <svg className="kh-rw-ico" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" aria-hidden="true">
      <path d="M4.5 8h7" />
    </svg>
  );
}

const RW_STATE_LABEL: Record<RwState, string> = {
  yes: 'Supported',
  partial: 'Partial',
  no: 'Not supported',
  na: 'Does not apply',
};

/** Editorial trade-off matrix for the Related work section using ✓ / ◐ / × / — marks. */
export function RelatedWorkTable() {
  const [openNote, toggleNote] = useTapNote('.kh-rw-mark');
  return (
    <figure className="kh-rw not-prose">
      <div className="kh-rw-scroll">
        <table className="kh-rw-tbl">
          <thead>
            <tr>
              <th scope="col" className="kh-rw-sys-col">
                System
              </th>
              {RW_COLS.map((col) => (
                <th key={col} scope="col" className="kh-rw-col">
                  {col}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {RW_ROWS.map((row, ri) => (
              <tr key={row.plainName} className={row.self ? 'kh-rw-self' : undefined}>
                <th scope="row" className="kh-rw-sys">
                  {row.name}
                </th>
                {row.cells.map((cell, ci) => {
                  const col = RW_COLS[ci]!;
                  const alignRight = ci >= RW_COLS.length - 2;
                  const openBelow = ri === 0;
                  return (
                    <td key={col} className="kh-rw-cell">
                      <button
                        type="button"
                        className={`kh-rw-mark is-${cell.s}`}
                        data-open={(cell.note && openNote === `${row.plainName}:${col}`) || undefined}
                        onClick={() => cell.note && toggleNote(`${row.plainName}:${col}`)}
                        aria-label={`${row.plainName}, ${col}: ${RW_STATE_LABEL[cell.s]}${cell.note ? `. ${cell.note}` : ''}`}
                      >
                        <RwGlyph state={cell.s} />
                        {cell.note ? (
                          <span className={`kh-rw-tip${alignRight ? ' is-right' : ''}${openBelow ? ' is-below' : ''}`} role="tooltip">
                            {cell.note}
                          </span>
                        ) : null}
                      </button>
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <figcaption className="kh-rw-legend">
        <span className="kh-rw-leg-item">
          <span className="kh-rw-mark is-yes" aria-hidden="true">
            <RwGlyph state="yes" />
          </span>
          <span>Supported</span>
        </span>
        <span className="kh-rw-leg-item">
          <span className="kh-rw-mark is-partial" aria-hidden="true">
            <RwGlyph state="partial" />
          </span>
          <span>Partial</span>
        </span>
        <span className="kh-rw-leg-item">
          <span className="kh-rw-mark is-no" aria-hidden="true">
            <RwGlyph state="no" />
          </span>
          <span>Not supported</span>
        </span>
        <span className="kh-rw-leg-item">
          <span className="kh-rw-mark is-na" aria-hidden="true">
            <RwGlyph state="na" />
          </span>
          <span>Does not apply</span>
        </span>
        <span className="kh-rw-leg-hint">
          <span className="kh-hover-only">Hover</span>
          <span className="kh-touch-only">Tap</span> any mark
        </span>
      </figcaption>
    </figure>
  );
}

import type { ReactNode } from 'react';
import './how-it-works-charts.css';

interface BarRow {
  label: ReactNode;
  base: number;
  baseText: string;
  kyber: number;
  kyberText: string;
  badge?: string;
  badgeMuted?: boolean;
}

function PairedBarChart({
  title,
  unit,
  baseLabel,
  kyberLabel,
  rows,
}: {
  title: string;
  unit: string;
  baseLabel: string;
  kyberLabel: string;
  rows: BarRow[];
}) {
  const max = Math.max(...rows.flatMap((r) => [r.base, r.kyber]));

  return (
    <figure className="kh-fig not-prose">
      <figcaption className="kh-fig-head">
        <span className="kh-fig-title">{title}</span>
        <span className="kh-fig-unit">{unit}</span>
      </figcaption>
      <div className="kh-fig-body">
        <div className="kh-fig-legend" aria-hidden="true">
          <span className="kh-fig-legend-item">
            <span className="kh-fig-swatch kh-fig-swatch-base" />
            <span>{baseLabel}</span>
          </span>
          <span className="kh-fig-legend-item">
            <span className="kh-fig-swatch kh-fig-swatch-kyber" />
            <span>{kyberLabel}</span>
          </span>
        </div>
        <div className="kh-bars">
          {rows.map((row, idx) => (
            <div className="kh-bar-group" key={idx}>
              <div className="kh-bar-top">
                <span className="kh-bar-label">{row.label}</span>
                {row.badge ? (
                  <span className={row.badgeMuted ? 'kh-bar-badge kh-bar-badge-muted' : 'kh-bar-badge'}>
                    {row.badge}
                  </span>
                ) : null}
              </div>
              <div className="kh-bar-rows">
                <div className="kh-bar-row">
                  <div className="kh-bar-track">
                    <div className="kh-bar-fill kh-bar-fill-base" style={{ width: `${Math.max((row.base / max) * 100, 1.2)}%` }} />
                  </div>
                  <span className="kh-bar-val">{row.baseText}</span>
                </div>
                <div className="kh-bar-row">
                  <div className="kh-bar-track">
                    <div className="kh-bar-fill kh-bar-fill-kyber" style={{ width: `${Math.max((row.kyber / max) * 100, 1.2)}%` }} />
                  </div>
                  <span className="kh-bar-val kh-bar-val-kyber">{row.kyberText}</span>
                </div>
              </div>
            </div>
          ))}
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
        <span className="kh-fig-unit">1 worker + 1 temp logical slot per database</span>
      </figcaption>
      <div className="kh-svg-wrap">
        <svg
          className="kh-svg"
          viewBox="0 0 660 272"
          role="img"
          aria-label="Architecture diagram showing app server connected via ordinary Postgres connection to shared memory queue and in-Postgres background worker containing the observer, WAL matcher, and single-row delta path"
        >
          <defs>
            <marker id="kh-arr" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow" />
            </marker>
            <marker id="kh-arr-a" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 9 5 L 0 8.5 z" className="kh-svg-arrow-accent" />
            </marker>
          </defs>

          {/* Postgres server boundary */}
          <rect x="214" y="10" width="436" height="252" rx="10" className="kh-svg-group" />
          <text x="228" y="30" className="kh-svg-group-label">
            INSIDE POSTGRES (kyber extension)
          </text>

          {/* App Server */}
          <rect x="8" y="88" width="136" height="74" rx="8" className="kh-svg-box" />
          <text x="76" y="117" textAnchor="middle" className="kh-svg-title">
            App server
          </text>
          <text x="76" y="134" textAnchor="middle" className="kh-svg-sub">
            kybersql driver
          </text>
          <text x="76" y="149" textAnchor="middle" className="kh-svg-sub">
            ordinary PG conn
          </text>

          {/* Shared Memory Queue */}
          <rect x="228" y="88" width="134" height="74" rx="8" className="kh-svg-box" />
          <text x="295" y="117" textAnchor="middle" className="kh-svg-title">
            Shared memory
          </text>
          <text x="295" y="134" textAnchor="middle" className="kh-svg-sub">
            requests &amp; row edits
          </text>
          <text x="295" y="149" textAnchor="middle" className="kh-svg-sub">
            zero WAL written
          </text>

          {/* Background Worker */}
          <rect x="406" y="44" width="228" height="140" rx="8" className="kh-svg-box-accent" />
          <text x="520" y="66" textAnchor="middle" className="kh-svg-title">
            Per-DB background worker
          </text>

          {/* Inner modules */}
          <rect x="420" y="78" width="94" height="44" rx="6" className="kh-svg-box" />
          <text x="467" y="97" textAnchor="middle" className="kh-svg-title">
            Observer
          </text>
          <text x="467" y="112" textAnchor="middle" className="kh-svg-sub">
            index ranges
          </text>

          <rect x="526" y="78" width="94" height="44" rx="6" className="kh-svg-box" />
          <text x="573" y="97" textAnchor="middle" className="kh-svg-title">
            Delta path
          </text>
          <text x="573" y="112" textAnchor="middle" className="kh-svg-sub">
            1-row lookups
          </text>

          <rect x="420" y="132" width="200" height="40" rx="6" className="kh-svg-box" />
          <text x="520" y="150" textAnchor="middle" className="kh-svg-title">
            In-process WAL matcher
          </text>
          <text x="520" y="164" textAnchor="middle" className="kh-svg-sub">
            hash-indexed ranges + keys
          </text>

          {/* Postgres WAL */}
          <rect x="406" y="210" width="228" height="40" rx="8" className="kh-svg-box" />
          <text x="520" y="229" textAnchor="middle" className="kh-svg-title">
            Postgres WAL
          </text>
          <text x="520" y="243" textAnchor="middle" className="kh-svg-sub">
            temporary logical replication slot
          </text>

          {/* Arrows */}
          <line x1="144" y1="114" x2="224" y2="114" className="kh-svg-edge" markerEnd="url(#kh-arr)" />
          <text x="179" y="106" textAnchor="middle" className="kh-svg-edge-label">
            subscribe()
          </text>

          <line x1="228" y1="138" x2="148" y2="138" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a)" />
          <text x="179" y="153" textAnchor="middle" className="kh-svg-edge-label">
            row edits
          </text>

          <line x1="362" y1="125" x2="402" y2="125" className="kh-svg-edge-accent" markerStart="url(#kh-arr-a)" markerEnd="url(#kh-arr-a)" />

          <line x1="520" y1="210" x2="520" y2="188" className="kh-svg-edge-accent" markerEnd="url(#kh-arr-a)" />
          <text x="576" y="201" textAnchor="middle" className="kh-svg-edge-label">
            decoded commits
          </text>
        </svg>
      </div>
    </figure>
  );
}

export function MatcherScaleChart() {
  return (
    <PairedBarChart
      title="Worker CPU per unrelated write across 10,000 live queries"
      unit="ms (lower is better)"
      baseLabel="Before text & compound indexing"
      kyberLabel="With equality hash index"
      rows={[
        { label: <code>owner = $1 (int4)</code>, base: 0.041, baseText: '0.04 ms', kyber: 0.041, kyberText: '0.04 ms', badge: '1× (already indexed)', badgeMuted: true },
        { label: <code>owner = $1 (text)</code>, base: 3.45, baseText: '3.5 ms', kyber: 0.045, kyberText: '0.045 ms', badge: '77× faster' },
        { label: <code>owner = $1 (varchar)</code>, base: 3.1, baseText: '3.1 ms', kyber: 0.046, kyberText: '0.046 ms', badge: '67× faster' },
        { label: <code>tenant = 1 AND owner = $1 (int4)</code>, base: 5.25, baseText: '5.3 ms', kyber: 0.045, kyberText: '0.045 ms', badge: '117× faster' },
        { label: <code>tenant = 1 AND owner = $1 (text)</code>, base: 6.25, baseText: '6.3 ms', kyber: 0.045, kyberText: '0.045 ms', badge: '139× faster' },
      ]}
    />
  );
}

export function DeltaPathDiagram() {
  return (
    <figure className="kh-fig not-prose">
      <figcaption className="kh-fig-head">
        <span className="kh-fig-title">The delta path: single-row updates via Postgres&apos;s own executor</span>
        <span className="kh-fig-unit">no custom SQL evaluator</span>
      </figcaption>
      <div className="kh-svg-wrap">
        <svg
          className="kh-svg"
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
      </div>
    </figure>
  );
}

export function DeltaBenchChart() {
  return (
    <PairedBarChart
      title="Worker CPU per write: Full reruns vs. Delta path"
      unit="µs (lower is better)"
      baseLabel="Full reruns (with family batching)"
      kyberLabel="Single-row delta path"
      rows={[
        { label: '10-row list', base: 68, baseText: '68 µs', kyber: 45, kyberText: '45 µs', badge: '1.5× faster' },
        { label: <code>LIMIT 10</code>, base: 96, baseText: '96 µs', kyber: 50, kyberText: '50 µs', badge: '1.9× faster' },
        { label: '10-row join (driving table write)', base: 69, baseText: '69 µs', kyber: 55, kyberText: '55 µs', badge: '1.3× faster' },
        { label: '10-row per-user list under RLS', base: 66, baseText: '66 µs', kyber: 50, kyberText: '50 µs', badge: '1.3× faster' },
        { label: '1,000-row list', base: 1054, baseText: '1,054 µs', kyber: 73, kyberText: '73 µs', badge: '14.4× faster' },
      ]}
    />
  );
}

export function NetworkBytesChart() {
  return (
    <PairedBarChart
      title="Network bytes sent to client across 1,002 updates (12 matching)"
      unit="KB (lower is better)"
      baseLabel="Table-level logical decoding (pgoutput)"
      kyberLabel="Kyber (matched row edits only)"
      rows={[
        { label: '40-byte rows', base: 252.1, baseText: '252 KB', kyber: 2.56, kyberText: '2.6 KB', badge: '98× smaller' },
        { label: '1,000-byte rows', base: 1212.1, baseText: '1,212 KB', kyber: 12.16, kyberText: '12.2 KB', badge: '100× smaller' },
      ]}
    />
  );
}

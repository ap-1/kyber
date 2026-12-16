/*
 * Homepage benchmark beat: one card per measurement, Kyber's lead over one competitor as a large figure at
 * its top right, and ranked bars across the card, Kyber purple and every other system gray. Numbers are from benchmarks/README.md
 * (self-hosted systems each on a dedicated VM, the benchmark client on another).
 */

type Row = {
  name: string;
  detail?: string;
  /** Shown in a popover from an info icon after the detail. */
  info?: string;
  value: number;
  label: string;
  kyber?: boolean;
  /** Off the chart's scale: drawn full width, fading out at its end. */
  overflow?: boolean;
};

type Band = {
  id: string;
  kpi: string;
  kpiSub: string;
  title: string;
  sub: string;
  max: number;
  rows: Row[];
};

const BANDS: readonly Band[] = [
  {
    id: 'sustained',
    kpi: '5.2×',
    kpiSub: 'more updates per second than Neon Realtime',
    title: 'Sustained live-query updates',
    sub: 'Top-10 leaderboard results delivered under 8 concurrent writers at 1,920 writes per second.',
    max: 1687.4,
    rows: [
      { name: 'Kyber', value: 1687.4, label: '1,687/s', kyber: true },
      { name: 'Neon Realtime', value: 325.6, label: '326/s' },
      { name: 'Convex Cloud', value: 66.2, label: '66/s' },
      { name: 'Supabase', detail: 'self-hosted', info: 'Supabase Realtime, Postgres Changes', value: 59.8, label: '60/s' },
      { name: 'Convex', detail: 'self-hosted', value: 48.4, label: '48/s' },
    ],
  },
  {
    id: 'latency',
    kpi: '13.1×',
    kpiSub: 'faster than self-hosted Convex',
    title: 'Write-to-update latency',
    sub: 'Time from an author rename until all three affected chat rooms update.',
    max: 100,
    rows: [
      { name: 'Kyber', value: 2.01, label: '2.01 ms', kyber: true },
      { name: 'Neon Realtime', value: 11.36, label: '11.36 ms' },
      { name: 'Convex', detail: 'self-hosted', value: 26.39, label: '26.39 ms' },
      { name: 'Convex Cloud', value: 87.08, label: '87.08 ms' },
      { name: 'Supabase', detail: 'self-hosted', info: 'Supabase Realtime, Postgres Changes', value: 491.74, label: '491.74 ms', overflow: true },
    ],
  },
  {
    id: 'bytes',
    kpi: '2.6×',
    kpiSub: 'fewer bytes per update than Supabase',
    title: 'Network traffic per update',
    sub: 'Inbound bytes for one demotion in a 1,000-row leaderboard.',
    max: 10000,
    rows: [
      { name: 'Kyber', value: 195.9, label: '196 B', kyber: true },
      { name: 'Supabase', detail: 'self-hosted', info: 'Supabase Realtime, Postgres Changes', value: 510.5, label: '511 B' },
      { name: 'Convex', detail: 'self-hosted', value: 8128.7, label: '8.1 KB' },
      { name: 'Convex Cloud', value: 8128.3, label: '8.1 KB' },
      { name: 'Neon Realtime', value: 116822.2, label: '116.8 KB', overflow: true },
    ],
  },
];

function InfoIcon() {
  return (
    <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true">
      <circle cx="8" cy="8" r="6.25" />
      <path d="M8 7.25v3.5" strokeLinecap="round" />
      <circle cx="8" cy="5" r="0.75" fill="currentColor" stroke="none" />
    </svg>
  );
}

function Bar({ row, max }: { row: Row; max: number }) {
  const width = row.overflow ? 100 : Math.max(0.8, (row.value / max) * 100);
  return (
    <svg className="kh-bench-bar" viewBox="0 0 100 10" preserveAspectRatio="none" style={{ width: `${width}%` }} aria-hidden="true">
      <rect width="100" height="10" />
    </svg>
  );
}

export function BenchmarkLedger() {
  return (
    <div className="kh-bench">
      {BANDS.map((band) => (
        <div key={band.id} className="kh-bench-band">
          <figure className="kh-bench-chart">
            <div className="kh-bench-head">
              <figcaption>
                <span className="kh-bench-title">{band.title}</span>
                <span className="kh-bench-sub">{band.sub}</span>
              </figcaption>
              <div className="kh-bench-figure">
                <div className="kh-bench-kpi">{band.kpi}</div>
                <div className="kh-bench-kpi-sub">{band.kpiSub}</div>
              </div>
            </div>
            <div className="kh-bench-rows" role="table" aria-label={band.title}>
              {band.rows.map((row) => (
                <div key={row.name + (row.detail ?? '')} className="kh-bench-row" data-kyber={row.kyber || undefined} data-overflow={row.overflow || undefined} role="row">
                  <span className="kh-bench-name" role="rowheader">
                    {row.name}
                    {row.detail && (
                      <span className="kh-bench-detail">
                        {row.detail}
                        {row.info && (
                          <span className="kh-bench-info" tabIndex={0} role="button" aria-label={row.info}>
                            <InfoIcon />
                            <span className="kh-bench-pop" role="tooltip">
                              {row.info}
                            </span>
                          </span>
                        )}
                      </span>
                    )}
                  </span>
                  <span className="kh-bench-track" role="cell">
                    <Bar row={row} max={band.max} />
                    <span className="kh-bench-val">{row.label}</span>
                  </span>
                </div>
              ))}
            </div>
          </figure>
        </div>
      ))}
      <a className="kh-bench-link" href="https://kybersql.com/benchmarks">
        Full benchmarks, methodology, and raw data <span aria-hidden="true">→</span>
      </a>
    </div>
  );
}

/*
 * Homepage benchmark beat: one band per measurement, a large Kyber figure in the left gutter and ranked
 * bars on the right, Kyber purple and every other system gray. Numbers are from benchmarks/README.md
 * (Kyber from the self-hosted run on the VM it shares with self-hosted Convex and Supabase).
 */

type Row = {
  name: string;
  detail?: string;
  /** Shown in a popover from an info icon after the detail. */
  info?: string;
  value: number;
  label: string;
  kyber?: boolean;
  /** Off the chart's scale: drawn full width with a break. */
  broken?: boolean;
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
    kpi: '927/s',
    kpiSub: 'live query updates per second',
    title: 'Sustained live query updates per second',
    sub: 'Top-10 query kept current on the server, 8 writers at 1,920 writes/sec',
    max: 926.8,
    rows: [
      { name: 'Kyber', value: 926.8, label: '927/s', kyber: true },
      { name: 'Neon Realtime', value: 325.6, label: '326/s' },
      { name: 'Supabase', detail: 'self-hosted', info: 'Supabase Realtime, Postgres Changes', value: 137.7, label: '138/s' },
      { name: 'Convex Cloud', value: 66.2, label: '66/s' },
      { name: 'Convex', detail: 'self-hosted', value: 47.0, label: '47/s' },
    ],
  },
  {
    id: 'latency',
    kpi: '2.1 ms',
    kpiSub: 'median write to updated query',
    title: 'Median latency from write to updated live query result (ms)',
    sub: 'Lower is better. One author rename across 1,000 watched chat rooms',
    max: 100,
    rows: [
      { name: 'Kyber', value: 2.06, label: '2.06 ms', kyber: true },
      { name: 'Neon Realtime', value: 11.36, label: '11.36 ms' },
      { name: 'Convex', detail: 'self-hosted', value: 28.65, label: '28.65 ms' },
      { name: 'Convex Cloud', value: 87.08, label: '87.08 ms' },
      { name: 'Supabase', detail: 'self-hosted', info: 'Supabase Realtime, Postgres Changes', value: 491.82, label: '491.82 ms', broken: true },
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
  const width = row.broken ? 100 : Math.max(0.8, (row.value / max) * 100);
  return (
    <svg className="kh-bench-bar" viewBox="0 0 100 10" preserveAspectRatio="none" style={{ width: `${width}%` }} aria-hidden="true">
      {row.broken ? (
        <>
          <rect width="86" height="10" />
          <rect x="89" width="11" height="10" />
        </>
      ) : (
        <rect width="100" height="10" />
      )}
    </svg>
  );
}

export function BenchmarkLedger() {
  return (
    <div className="kh-bench">
      {BANDS.map((band) => (
        <div key={band.id} className="kh-bench-band">
          <div className="kh-bench-gutter">
            <div className="kh-bench-kpi">{band.kpi}</div>
            <div className="kh-bench-kpi-sub">{band.kpiSub}</div>
          </div>
          <figure className="kh-bench-chart">
            <figcaption>
              <span className="kh-bench-title">{band.title}</span>
              <span className="kh-bench-sub">{band.sub}</span>
            </figcaption>
            <div className="kh-bench-rows" role="table" aria-label={band.title}>
              {band.rows.map((row) => (
                <div key={row.name + (row.detail ?? '')} className="kh-bench-row" data-kyber={row.kyber || undefined} role="row">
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

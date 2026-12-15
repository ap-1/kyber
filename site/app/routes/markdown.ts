// Page-as-Markdown route (`/index.md`, `/whitepaper.md`), extending docs-kit's
// default markdown route so whitepaper custom MDX components (footnotes, diagrams,
// benchmark cards) render as clean CommonMark instead of raw JSX or dangling colons.
import site from '@/docs.config';
import { markdownOf } from 'docs-kit/page.server';

const WHITEPAPER_BLOCKS: Record<string, string> = {
  '<ArchitectureDiagram />': [
    '> **Architecture loop:** App server (`kybersql` / ordinary PG connection) -> client Postgres backend (`kyber.subscribe()` / `kyber.next()`) <-> dynamic shared memory <-> per-database background worker (Observer, Rerun & delta, WAL matcher) <- Postgres WAL (temporary logical replication slot).',
  ].join('\n'),
  '<DeltaPathDiagram />': [
    '> **Delta-path pipeline:** 1. Commit (`todos.id = 42`) -> 2. Keyed probe (`+ WHERE id = 42`) -> 3. Postgres executor (RLS, joins, TOAST) -> 4. Merge & emit (PG sort operators).',
  ].join('\n'),
  '<MatcherScaleChart />': [
    '| Active live queries | Linear scan (ms/commit) | Kyber hash index (ms/commit) | Speedup |',
    '| --- | --- | --- | --- |',
    '| 500 | 0.057 ms | 0.012 ms | 4.8x |',
    '| 2,000 | 0.187 ms | 0.010 ms | 19x |',
    '| 4,000 | 0.638 ms | 0.009 ms | 71x |',
    '| 6,000 | 1.166 ms | 0.011 ms | 106x |',
    '| 8,000 | 1.519 ms | 0.009 ms | 169x |',
    '| 10,000 | 2.016 ms | 0.012 ms | 168x |',
  ].join('\n'),
  '<DeltaBenchChart />': [
    '| Rows in result set | Full rerun (us/write) | Kyber probe (us/write) | Speedup |',
    '| --- | --- | --- | --- |',
    '| 50 | 108 us | 67 us | 1.6x |',
    '| 200 | 205 us | 52 us | 3.9x |',
    '| 400 | 274 us | 67 us | 4.1x |',
    '| 600 | 411 us | 62 us | 6.6x |',
    '| 800 | 539 us | 39 us | 13.7x |',
    '| 1,000 | 631 us | 59 us | 10.7x |',
  ].join('\n'),
  '<NetworkBytesChart />': [
    '| Rows in result set | Full refetch (KB/update) | Kyber row diff (KB/update) | Reduction |',
    '| --- | --- | --- | --- |',
    '| 50 | 3.8 KB | 0.40 KB | 9.4x |',
    '| 200 | 15.0 KB | 0.40 KB | 37x |',
    '| 400 | 30.1 KB | 0.40 KB | 75x |',
    '| 600 | 45.1 KB | 0.40 KB | 112x |',
    '| 800 | 60.1 KB | 0.40 KB | 149x |',
    '| 1,000 | 75.2 KB | 0.40 KB | 186x |',
  ].join('\n'),
  '<RelatedWorkTable />': [
    '| System | In PG | Any SQL | Row diffs | PG RLS | Managed PG | Browser |',
    '| --- | --- | --- | --- | --- | --- | --- |',
    '| Oracle CQN / SQL Server QN | Partial (in Oracle/SQL Server) | No | No | No | No | No |',
    '| Postgres LISTEN / NOTIFY | Yes | Yes (manual refetch) | No | Yes (on refetch) | Yes | No |',
    '| `pg_ivm` | Yes | No | No | No | No | No |',
    '| Materialize / Feldera (DBSP) | No | Yes (streaming SQL) | Yes | No | Yes | No |',
    '| ReadySet / Noria | No | Partial | No | Partial | Yes | No |',
    '| Convex | No | No (TypeScript) | Yes | No | No | Yes |',
    '| Supabase Postgres Changes | No | No (column filters) | Partial | Yes | Yes | Yes |',
    '| Electric / Zero | No | No (Shapes / ZQL) | Yes | No | Yes | Yes (offline/optimistic) |',
    '| Hasura Live Queries | No | No (GraphQL) | Yes (1 s poll) | No | Yes | Yes |',
    '| Neon Realtime | No | Yes | Yes | No | Partial (Neon only) | Yes |',
    '| **Kyber** | Yes | Yes | Yes | Yes | Partial (requires custom extension) | No (server-side) |',
  ].join('\n'),
};

function transformWhitepaperSource(source: string): string {
  let out = source;
  for (const [tag, md] of Object.entries(WHITEPAPER_BLOCKS)) {
    out = out.replaceAll(tag, md);
  }
  out = out
    .replace(/<Fn\s+n=\{(\d+)\}[^>]*\/>/g, '[^$1]')
    .replace(/<Footnotes>\s*/g, '## Notes\n\n')
    .replace(/\s*<\/Footnotes>/g, '')
    .replace(/<Footnote\s+n=\{(\d+)\}>\s*([\s\S]*?)\s*<\/Footnote>/g, (_, n: string, body: string) => {
      const cleaned = body
        .replace(/<code>([^<]*)<\/code>/g, '`$1`')
        .replaceAll('&apos;', "'")
        .replace(/\s+/g, ' ')
        .trim();
      return `[^${n}]: ${cleaned}\n`;
    });
  return out;
}

function fixCalloutLists(markdown: string): string {
  return markdown.replace(/^(> \*\*[^*\n]+\.\*\*) (1\. )/gm, '$1\n>\n> $2');
}

export async function loader({ request }: { request: Request }) {
  const base = new URL(site.url).pathname.replace(/\/$/, '');
  const pathname = new URL(request.url).pathname;
  const name = (base && pathname.startsWith(`${base}/`) ? pathname.slice(base.length) : pathname).replace(/^\/|\.md(?:\.data)?$/g, '');
  const slug = name === 'index' ? '' : name;
  const raw = await markdownOf(slug, slug === 'whitepaper' ? transformWhitepaperSource : undefined);
  const body = slug === 'whitepaper' ? fixCalloutLists(raw) : raw;
  return new Response(body, { headers: { 'Content-Type': 'text/markdown; charset=utf-8' } });
}

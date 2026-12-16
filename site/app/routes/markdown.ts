// Page-as-Markdown route (`/<slug>.md`), extending docs-kit's default markdown route so
// custom MDX components (LinkCards, whitepaper footnotes, diagrams, benchmark cards) render
// as clean CommonMark instead of raw JSX.
import { markdownOf } from 'darjeeling/page.server';
import site from '@/docs.config';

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
    '| System | In PG | Any SQL | Row diffs | PG RLS | Browser |',
    '| --- | --- | --- | --- | --- | --- |',
    '| Oracle CQN / SQL Server QN | N/A | No | No | N/A | No |',
    '| Postgres LISTEN / NOTIFY | Yes | Yes (manual refetch) | No | Yes (on refetch) | No |',
    '| `pg_ivm` | Yes | No | No | No | N/A |',
    '| Materialize / Feldera | No | Yes (streaming SQL) | Yes | No | No |',
    '| ReadySet / Noria | No | Partial | No | Partial | N/A |',
    '| Convex | N/A | No (TypeScript) | Yes | N/A | Yes |',
    '| Supabase Postgres Changes | No | No (column filters) | Partial | Yes | Yes |',
    '| Electric | No | No (HTTP Shapes) | Partial (shape row changes) | No | Yes (HTTP shapes; often paired with TanStack DB) |',
    '| Rocicorp Zero | No | No (ZQL) | Yes (ZQL diffs) | No | Yes (built-in client store & optimistic mutators) |',
    '| Hasura Live Queries | No | No (GraphQL) | Yes (1 s poll) | No | Yes |',
    '| Neon Realtime | No | Yes | Yes | No | Yes |',
    '| **Kyber** | Yes | Yes | Yes | Yes | No (server-side) |',
  ].join('\n'),
};

function transformLinkCards(source: string): string {
  return source
    .replace(/<LinkCards>\s*([\s\S]*?)\s*<\/LinkCards>/g, (_, inner: string) => {
      const items: string[] = [];
      for (const match of inner.matchAll(/<LinkCard\b([^>]*)\/>/g)) {
        const attrs = match[1] ?? '';
        const title = /title="([^"]+)"/.exec(attrs)?.[1];
        const href = /href="([^"]+)"/.exec(attrs)?.[1];
        const description = /description="([^"]+)"/.exec(attrs)?.[1];
        if (title && href) {
          items.push(description ? `- **[${title}](${href}):** ${description}` : `- **[${title}](${href})**`);
        }
      }
      return items.join('\n');
    });
}

function transformCompareBlocks(source: string): string {
  const cleanCell = (s: string) => s.replace(/\s+/g, ' ').trim();
  const withTables = source.replace(
    /<Compare\b[\s\S]*?columns=\{\[([\s\S]*?)\]\}\s*>([\s\S]*?)<\/Compare>/g,
    (_, colsRaw: string, body: string) => {
      const cols = [...colsRaw.matchAll(/name:\s*['"]([^'"]+)['"]/g)].map((m) => m[1]!);
      if (cols.length === 0) return body;
      const lines = [
        `| Question | ${cols.join(' | ')} |`,
        `| --- | ${cols.map(() => '---').join(' | ')} |`,
      ];
      for (const row of body.matchAll(/<CompareRow\b[^>]*label="([^"]+)"[^>]*>([\s\S]*?)<\/CompareRow>/g)) {
        const label = row[1]!;
        const cells: string[] = [];
        for (const cell of row[2]!.matchAll(/<CompareCell\b([^>]*)>([\s\S]*?)<\/CompareCell>/g)) {
          const lead = /lead="([^"]+)"/.exec(cell[1] ?? '')?.[1];
          const text = cleanCell(cell[2] ?? '');
          cells.push(lead && text ? `**${lead}.** ${text}` : lead ? `**${lead}**` : text);
        }
        lines.push(`| ${label} | ${cells.join(' | ')} |`);
      }
      return lines.join('\n');
    },
  );
  return withTables.replace(/<CompareList>\s*([\s\S]*?)\s*<\/CompareList>/g, (_, body: string) => {
    const items: string[] = [];
    for (const entry of body.matchAll(/<CompareEntry\b([^>]*)>([\s\S]*?)<\/CompareEntry>/g)) {
      const attrs = entry[1] ?? '';
      const name = /name="([^"]+)"/.exec(attrs)?.[1] ?? '';
      const href = /href="([^"]+)"/.exec(attrs)?.[1];
      const meta = /meta="([^"]+)"/.exec(attrs)?.[1];
      const text = cleanCell(entry[2] ?? '');
      const title = href ? `[${name}](${href})` : name;
      items.push(meta ? `- **${title}** (${meta}): ${text}` : `- **${title}:** ${text}`);
    }
    return items.join('\n');
  });
}

export function transformDocSource(source: string, slug: string): string {
  let out = transformCompareBlocks(transformLinkCards(source));
  for (const [tag, md] of Object.entries(WHITEPAPER_BLOCKS)) {
    out = out.replaceAll(tag, md);
  }
  if (slug === 'whitepaper') {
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
  }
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
  const raw = await markdownOf(slug, (src) => transformDocSource(src, slug));
  const body = slug === 'whitepaper' ? fixCalloutLists(raw) : raw;
  return new Response(body, { headers: { 'Content-Type': 'text/markdown; charset=utf-8' } });
}

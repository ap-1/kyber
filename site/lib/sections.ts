// Rewrites a built HTML page's social preview meta tags for a `?section=<id>` request, matching
// Darjeeling's section-card convention while leaving the canonical link and document title intact.

export type SectionTags = Record<string, string>;
export type SectionIndex = Record<string, Record<string, SectionTags>>;

const escapes: Record<string, string> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&#39;',
};

export function sectionHtml(html: string, tags: SectionTags): string {
  const head = html.indexOf('</head>');
  if (head === -1) return html;
  const seen = new Set<string>();
  const meta = (key: string) => {
    seen.add(key);
    const value = tags[key]!.replace(/[&<>"']/g, (ch) => escapes[ch]!);
    return `<meta ${key.startsWith('og:') ? 'property' : 'name'}="${key}" content="${value}"/>`;
  };
  const rewritten = html
    .slice(0, head)
    .replace(/<meta (?:property|name)="([^"]+)" content="[^"]*"\/?>/g, (tag, key) =>
      Object.hasOwn(tags, key) ? meta(key) : tag,
    );
  const missing = Object.keys(tags)
    .filter((key) => !seen.has(key))
    .map(meta)
    .join('');
  return rewritten + missing + html.slice(head);
}

/** The blog's public address. */
export const blogUrl = '/blog';

/** A blog post as the index and post routes render it. */
export interface Post {
  /** URL slug under `/blog`, derived from the MDX filename. */
  slug: string;
  /** Filename inside `content/blog`. */
  path: string;
  title: string;
  description: string;
  /** ISO date string from frontmatter (`YYYY-MM-DD`). */
  date: string;
  /** Human-readable date (`December 16, 2026`). */
  shown: string;
  /** True when frontmatter sets `draft: true` (excluded from production builds). */
  draft?: boolean;
  /** Optional GitHub release link for release posts. */
  release?: { tag: string; url: string };
}
